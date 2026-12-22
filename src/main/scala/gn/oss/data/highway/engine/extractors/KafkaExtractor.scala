package gn.oss.data.highway.engine.extractors

import cats.effect.{Async, Resource}
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, HdfsFiles, Jobs, KafkaClient, LocalFiles, Workspace}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.engine.converter.FileConverter
import gn.oss.data.highway.engine.ops.KafkaAdminOps
import gn.oss.data.highway.engine.sinks.{DBConnectorSink, ElasticSink}
import gn.oss.data.highway.models.DataHighwayRuntimeException.{
  KafkaConsumerMissingModeError,
  KafkaConsumerSupportModeError,
  MustHaveSaveModeError,
  MustNotHaveSaveModeError
}
import gn.oss.data.highway.models.{
  Cassandra,
  Consistency,
  DataHighwaySuccessResponse,
  Elasticsearch,
  File,
  HDFS,
  JSON,
  Kafka,
  KafkaConsumer,
  Local,
  Output,
  Postgres,
  PureKafkaConsumer,
  PureKafkaStreamsConsumer,
  SparkKafkaPluginConsumer,
  Storage,
  TemporaryLocation
}
import org.apache.spark.sql.SaveMode
import org.typelevel.log4cats.Logger

import scala.concurrent.duration.*

/** Kafka to files, databases or Elasticsearch: once (Spark), or continuously in the background. */
class KafkaExtractor[F[_]: Async: Logger](
  local: LocalFiles[F],
  hdfs: HdfsFiles[F],
  frames: DataFrames[F],
  kafka: KafkaClient[F],
  kafkaAdmin: KafkaAdminOps[F],
  workspace: Workspace[F],
  jobs: Jobs[F],
  fileConverter: FileConverter[F],
  dbConnectorSink: DBConnectorSink[F],
  elasticSink: ElasticSink[F]
) {
  private val F = Async[F]

  /**
    * The topic's records are staged as JSON files in a temporary folder, which is then sent to the output.
    *  - Pure Kafka consumer: polls every 5 seconds, in the background.
    *  - Kafka Streams consumer: handles each record as it arrives, in the background.
    *  - Spark Kafka plugin: reads the topic once, before returning.
    */
  def consumeFromTopic(
    input: Kafka,
    output: Output,
    storage: Option[Storage],
    consistency: Option[Consistency]
  ): F[DataHighwaySuccessResponse] = {
    // Only file outputs are staged on HDFS.
    val fileSystem = output match {
      case _: File => storage.getOrElse(Local)
      case _       => Local
    }
    input.kafkaMode match {
      case None                           => F.raiseError(KafkaConsumerMissingModeError)
      case Some(mode: KafkaConsumer) =>
        // Checked before anything starts: a background consumer would otherwise fail on every run, unseen.
        F.fromEither(checkOutput(output, consistency)) >>
          kafkaAdmin.requireTopic(input.topic, mode.brokers) >>
          workspace.temporary("kafka-extractor", storage).flatMap { temporary =>
            Routes.respond(input, output)(consume(input.topic, mode, output, temporary, fileSystem, consistency))
          }
      case Some(_) => F.raiseError(KafkaConsumerSupportModeError)
    }
  }

  private def consume(
    topic: String,
    mode: KafkaConsumer,
    output: Output,
    temporary: TemporaryLocation,
    storage: Storage,
    consistency: Option[Consistency]
  ): F[Unit] =
    mode match {
      case PureKafkaConsumer(brokers, group, offset) =>
        // The polled records are committed once staged: a run that fails before reads them again.
        val run = kafka.poll(brokers, topic, group, offset)(_.traverse_(stage(temporary, storage, "simple-consumer", _))) >>
          dispatch(temporary, output, storage, consistency)
        val everyFiveSeconds =
          (run.handleErrorWith(error => Logger[F].error(error)(s"kafka-consumer-$topic: run failed, retrying in 5 seconds")) >>
            F.sleep(5.seconds)).foreverM[Unit]
        jobs.start(s"kafka-consumer-$topic", Resource.unit[F])(_ => everyFiveSeconds)
      case PureKafkaStreamsConsumer(brokers, streamAppId, offset) =>
        // A record that can't be staged stops the app, uncommitted, so it is read again rather than lost. A staged
        // record that can't be sent stays staged, and goes with the next record.
        val onValue = (value: String) =>
          retried(stage(temporary, storage, "kafka-streams", value)) >>
            dispatch(temporary, output, storage, consistency).handleErrorWith(error =>
              Logger[F].error(error)(s"kafka-streams-$streamAppId: not sent yet, will be sent with the next record")
            )
        jobs.start(s"kafka-streams-consumer-$streamAppId", kafka.consume(streamAppId, brokers, topic, offset)(onValue))(
          stopped => stopped // the job ends, and logs why, if the app stops by itself
        )
      case SparkKafkaPluginConsumer(brokers, offset) =>
        frames.readTopic(brokers, topic, offset).flatMap(_.traverse_ { line =>
          // `{"value":"<escaped record>"}` back to the record itself.
          stage(temporary, storage, "spark-kafka-plugin", line.substring(10, line.length - 2).replace("\\", ""))
        }) >> dispatch(temporary, output, storage, consistency)
    }

  /** Writes one record as a JSON file in the temporary folder. */
  private def stage(temporary: TemporaryLocation, storage: Storage, prefix: String, record: String): F[Unit] =
    (F.delay(java.util.UUID.randomUUID()), F.realTime).flatMapN { (uuid, now) =>
      val fileName = s"$prefix-$uuid-${now.toMillis}.${JSON.extension}"
      val written = storage match {
        case Local => local.createFile(temporary.path, fileName, record)
        case HDFS  => hdfs.save(s"${temporary.path}/$fileName", record)
      }
      written >> Logger[F].info(
        s"Successfully sinking '${JSON.extension}' data in the output folder pattern '${temporary.path}/$prefix-*****${JSON.extension}'"
      )
    }

  /** Sends the staged files to the output. */
  /** Whether the output and the save mode go together: files and databases need one, Elasticsearch takes none. */
  private def checkOutput(output: Output, consistency: Option[Consistency]): Either[Throwable, Unit] =
    (consistency, output) match {
      case (Some(_), _: File | _: Cassandra | _: Postgres) | (None, _: Elasticsearch) => Right(())
      case (Some(_), _)                                                              => Left(MustNotHaveSaveModeError)
      case (None, _)                                                                 => Left(MustHaveSaveModeError)
    }

  /** Runs `step` up to 3 times, 1 then 2 seconds apart, before giving up with its last error. */
  private def retried[A](step: F[A], attemptsLeft: Int = 2, delay: FiniteDuration = 1.second): F[A] =
    step.handleErrorWith { error =>
      if (attemptsLeft <= 0) F.raiseError(error)
      else Logger[F].warn(s"${error.getMessage}: retrying in $delay") >> F.sleep(delay) >> retried(step, attemptsLeft - 1, delay * 2)
    }

  private def dispatch(
    temporary: TemporaryLocation,
    output: Output,
    storage: Storage,
    consistency: Option[Consistency]
  ): F[Unit] =
    (consistency, output) match {
      case (Some(consist), file: File) => convert(temporary, file, storage, consist.toSaveMode).void
      case (Some(consist), database @ (_: Cassandra | _: Postgres)) =>
        dbConnectorSink.insertRows(File(JSON, temporary.path), database, temporary.basePath, consist.toSaveMode).void
      case (None, elasticsearch: Elasticsearch) =>
        elasticSink.insertDocuments(File(JSON, temporary.path), elasticsearch, temporary.basePath, storage)
      case _ => F.fromEither(checkOutput(output, consistency)) // refused, as the route was checked before
    }

  private def convert(temporary: TemporaryLocation, output: File, storage: Storage, saveMode: SaveMode): F[DataHighwaySuccessResponse] = {
    val parent = new java.io.File(temporary.path).getParent
    val stagedFolder = storage match {
      case Local => parent
      case HDFS  => HdfsFiles.withoutUriPrefix(parent)
    }
    fileConverter.handleChannel(File(JSON, stagedFolder), output, Some(storage), Some(Consistency.toConsistency(saveMode)))
  }
}
