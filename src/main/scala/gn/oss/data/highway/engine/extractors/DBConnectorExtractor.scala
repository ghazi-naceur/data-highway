package gn.oss.data.highway.engine.extractors

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, Workspace}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.engine.sinks.{ElasticSink, KafkaSink}
import gn.oss.data.highway.models.DataHighwayRuntimeException.{MustHaveSaveModeError, MustNotHaveSaveModeError}
import gn.oss.data.highway.models.{
  Cassandra,
  CassandraDB,
  Consistency,
  DBConnector,
  DataHighwaySuccessResponse,
  DataType,
  Elasticsearch,
  File,
  JSON,
  Kafka,
  Local,
  Output,
  Postgres,
  PostgresDB
}
import org.apache.spark.sql.SaveMode.Append
import org.typelevel.log4cats.Logger

/** Cassandra or Postgres to files, another table, Elasticsearch or Kafka. */
class DBConnectorExtractor[F[_]: MonadThrow: Logger](
  frames: DataFrames[F],
  workspace: Workspace[F],
  elasticSink: ElasticSink[F],
  kafkaSink: KafkaSink[F]
) {

  def extractRows(input: DBConnector, output: Output, consistency: Option[Consistency]): F[DataHighwaySuccessResponse] =
    Routes.respond(input, output) {
      consistency match {
        case Some(consist) => withSaveMode(input, output, consist)
        case None          => withoutSaveMode(input, output)
      }
    }

  /** Elasticsearch or Kafka: the table goes through a temporary JSON folder. */
  private def withoutSaveMode(input: DBConnector, output: Output): F[Unit] = {
    val module = input match {
      case _: Cassandra => "cassandra-extractor"
      case _: Postgres  => "postgres-extractor"
    }
    output match {
      case elasticsearch: Elasticsearch =>
        workspace.temporary(module, Some(Local)).flatMap { temporary =>
          tableAsJsonFiles(input, temporary.path) >>
            elasticSink.insertDocuments(File(JSON, temporary.path), elasticsearch, temporary.basePath, Local)
        }
      case kafka: Kafka =>
        workspace.temporary(module, Some(Local)).flatMap { temporary =>
          tableAsJsonFiles(input, temporary.path) >>
            kafkaSink.handleKafkaChannel(File(JSON, temporary.path), kafka, Some(Local)).void
        }
      // Files and databases take a save mode, and none was given.
      case _ => MonadThrow[F].raiseError(MustHaveSaveModeError)
    }
  }

  private def tableAsJsonFiles(input: DBConnector, path: String): F[Unit] =
    frames.load(table(input), "").flatMap(frames.save(_, JSON, path, Append))

  /** Files, Cassandra or Postgres: copied directly. */
  private def withSaveMode(input: DBConnector, output: Output, consistency: Consistency): F[Unit] = {
    val target: F[(DataType, String)] = output match {
      case File(dataType, path)    => MonadThrow[F].pure((dataType, path))
      case database: DBConnector   => MonadThrow[F].pure((table(database), ""))
      // Elasticsearch and Kafka take no save mode, and one was given.
      case _                       => MonadThrow[F].raiseError(MustNotHaveSaveModeError)
    }
    target.flatMap { (dataType, path) =>
      frames.load(table(input), "").flatMap(frames.save(_, dataType, path, consistency.toSaveMode))
    }
  }

  private def table(database: DBConnector): DataType =
    database match {
      case Cassandra(keyspace, table) => CassandraDB(keyspace, table)
      case Postgres(database, table)  => PostgresDB(database, table)
    }
}
