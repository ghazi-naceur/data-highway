package gn.oss.data.highway

import cats.effect.std.{Dispatcher as EffectDispatcher, Supervisor}
import cats.effect.{Async, Resource, Sync}
import gn.oss.data.highway.algebras.*
import gn.oss.data.highway.configs.AppConfig
import gn.oss.data.highway.engine.Dispatcher
import gn.oss.data.highway.engine.converter.FileConverter
import gn.oss.data.highway.engine.extractors.{DBConnectorExtractor, ElasticExtractor, KafkaExtractor}
import gn.oss.data.highway.engine.ops.{ElasticAdminOps, KafkaAdminOps}
import gn.oss.data.highway.engine.sinks.{DBConnectorSink, ElasticSink, KafkaSink}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger

/** Builds the application from its configuration: the clients are acquired here and released on shutdown. */
object DataHighway {

  def resource[F[_]: Async](config: AppConfig): Resource[F, Dispatcher[F]] = {
    given Logger[F] = Slf4jLogger.getLogger[F]
    for {
      spark <- DataFrames.session[F](config.spark)
      fs <- hadoopFileSystem[F](config)
      elasticClient <- Elastic.client[F](config.elasticsearch)
      supervisor <- Supervisor[F](await = false) // background jobs are cancelled on shutdown
      effectDispatcher <- EffectDispatcher.sequential[F]
    } yield {
      val local = LocalFiles.make[F]
      val hdfs = HdfsFiles.make[F](fs, config.hadoop.uri)
      val frames = DataFrames.make[F](spark, config.postgres, config.cassandra)
      val elastic = Elastic.make[F](elasticClient)
      val kafka = KafkaClient.make[F](effectDispatcher)
      val workspace = Workspace.make[F](config.app, config.hadoop)
      engine(local, hdfs, frames, elastic, kafka, workspace, Jobs.make[F](supervisor))
    }
  }

  /** Wires the engine from its algebras. */
  def engine[F[_]: Async: Logger](
    local: LocalFiles[F],
    hdfs: HdfsFiles[F],
    frames: DataFrames[F],
    elastic: Elastic[F],
    kafka: KafkaClient[F],
    workspace: Workspace[F],
    jobs: Jobs[F]
  ): Dispatcher[F] = {
    val fileConverter = new FileConverter[F](local, hdfs, frames)
    val dbConnectorSink = new DBConnectorSink[F](local, hdfs, frames)
    val elasticSink = new ElasticSink[F](local, hdfs, frames, elastic)
    val kafkaAdminOps = new KafkaAdminOps[F](kafka)
    val kafkaSink = new KafkaSink[F](local, hdfs, frames, kafka, kafkaAdminOps, workspace, jobs)
    new Dispatcher[F](
      fileConverter,
      dbConnectorSink,
      elasticSink,
      kafkaSink,
      new DBConnectorExtractor[F](frames, workspace, elasticSink, kafkaSink),
      new ElasticExtractor[F](local, hdfs, elastic, workspace, fileConverter, dbConnectorSink, elasticSink, kafkaSink),
      new KafkaExtractor[F](local, hdfs, frames, kafka, kafkaAdminOps, workspace, jobs, fileConverter, dbConnectorSink, elasticSink),
      new ElasticAdminOps[F](elastic),
      kafkaAdminOps
    )
  }

  /** The Hadoop file system (`fs.defaultFS` is the configured HDFS). It doesn't connect until first used. */
  private def hadoopFileSystem[F[_]: Sync](config: AppConfig): Resource[F, FileSystem] =
    Resource.make(Sync[F].blocking {
      val conf = new Configuration()
      conf.set("fs.defaultFS", config.hadoop.uri)
      FileSystem.newInstance(conf)
    })(fs => Sync[F].blocking(fs.close()))
}
