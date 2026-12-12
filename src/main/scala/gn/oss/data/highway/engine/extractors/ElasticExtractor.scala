package gn.oss.data.highway.engine.extractors

import cats.effect.Sync
import cats.effect.syntax.all.*
import cats.syntax.all.*
import com.sksamuel.elastic4s.requests.searches.SearchHit
import gn.oss.data.highway.algebras.{Elastic, HdfsFiles, LocalFiles, Workspace}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.engine.converter.FileConverter
import gn.oss.data.highway.engine.sinks.{DBConnectorSink, ElasticSink, KafkaSink}
import gn.oss.data.highway.models.DataHighwayRuntimeException.{
  MustHaveFileSystemError,
  MustHaveSaveModeError,
  MustHaveSearchQueryError,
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
  Local,
  Output,
  Postgres,
  Storage
}
import io.circe.syntax.*
import org.typelevel.log4cats.Logger

/** Elasticsearch to files, databases, another index or Kafka: the documents a search query selects. */
class ElasticExtractor[F[_]: Sync: Logger](
  local: LocalFiles[F],
  hdfs: HdfsFiles[F],
  elastic: Elastic[F],
  workspace: Workspace[F],
  fileConverter: FileConverter[F],
  dbConnectorSink: DBConnectorSink[F],
  elasticSink: ElasticSink[F],
  kafkaSink: KafkaSink[F]
) {

  /**
    * Saves the matching documents as JSON files in a temporary folder, then sends that folder to the output.
    * The temporary folder is removed afterwards, whatever the outcome.
    */
  def saveDocuments(
    input: Elasticsearch,
    output: Output,
    storage: Option[Storage],
    consistency: Option[Consistency]
  ): F[DataHighwaySuccessResponse] =
    workspace.temporary("elasticsearch-extractor", storage).flatMap { temporary =>
      val routed = consistency match {
        case Some(_) => withSaveMode(input, output, storage, consistency, temporary.path)
        case None    => withoutSaveMode(input, output, temporary.path)
      }
      val cleanup = storage match {
        case Some(Local) => local.delete(temporary.basePath).attempt.void
        case Some(HDFS)  => hdfs.delete(temporary.basePath).attempt.void
        case None        => Sync[F].unit
      }
      Routes.respond(input, output)(routed.guarantee(cleanup))
    }

  private def withoutSaveMode(input: Elasticsearch, output: Output, temporaryPath: String): F[DataHighwaySuccessResponse] =
    output match {
      case elasticsearch: Elasticsearch =>
        persistDocs(input, Some(Local), temporaryPath) >>
          elasticSink.handleElasticsearchChannel(File(JSON, temporaryPath), elasticsearch, Some(Local))
      case kafka: Kafka =>
        persistDocs(input, Some(Local), temporaryPath) >>
          kafkaSink.handleKafkaChannel(File(JSON, temporaryPath), kafka, Some(Local))
      // Files and databases take a save mode, and none was given.
      case _ => Sync[F].raiseError(MustHaveSaveModeError)
    }

  private def withSaveMode(
    input: Elasticsearch,
    output: Output,
    storage: Option[Storage],
    consistency: Option[Consistency],
    temporaryPath: String
  ): F[DataHighwaySuccessResponse] =
    output match {
      case file: File =>
        persistDocs(input, storage, temporaryPath) >>
          fileConverter.handleChannel(File(JSON, temporaryPath), file, storage, consistency)
      case database @ (_: Cassandra | _: Postgres) =>
        persistDocs(input, Some(Local), temporaryPath) >>
          dbConnectorSink.handleDBConnectorChannel(File(JSON, temporaryPath), database, Some(Local), consistency)
      // Elasticsearch and Kafka take no save mode, and one was given.
      case _ => Sync[F].raiseError(MustNotHaveSaveModeError)
    }

  /** Every document matching a query. */
  def searchHits(index: String, query: gn.oss.data.highway.models.SearchQuery): F[List[SearchHit]] =
    elastic.search(index, query)

  /** Saves each matching document as a JSON file under `temporaryPath/<index>/`. */
  private def persistDocs(input: Elasticsearch, storage: Option[Storage], temporaryPath: String): F[Unit] =
    (storage, input.searchQuery) match {
      case (None, _)                  => Sync[F].raiseError(MustHaveFileSystemError)
      case (Some(_), None)            => Sync[F].raiseError(MustHaveSearchQueryError)
      case (Some(filesystem), Some(query)) =>
        searchHits(input.index, query).flatMap(_.traverse_(saveSearchHit(_, temporaryPath, filesystem)))
    }

  private def saveSearchHit(hit: SearchHit, out: String, storage: Storage): F[Unit] =
    (Sync[F].delay(java.util.UUID.randomUUID()), Sync[F].realTime).flatMapN { (uuid, now) =>
      val fileName = s"es-${hit.id}-$uuid-${now.toMillis}.${JSON.extension}"
      val document = hit.sourceAsMap.view.mapValues(_.toString).toMap.asJson.noSpaces
      storage match {
        case HDFS  => hdfs.save(s"$out/${hit.index}/$fileName", document)
        case Local => local.createFile(s"$out/${hit.index}", fileName, document)
      }
    }
}
