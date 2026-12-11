package gn.oss.data.highway.engine.sinks

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, Elastic, HdfsFiles, LocalFiles}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.models
import gn.oss.data.highway.models.DataHighwayRuntimeException.MustHaveFileSystemError
import gn.oss.data.highway.models.{DataHighwaySuccessResponse, DataType, Elasticsearch, HDFS, Local, Storage, XLSX}
import org.apache.spark.sql.DataFrame
import org.typelevel.log4cats.Logger

import java.io.File

/** Files to Elasticsearch. */
class ElasticSink[F[_]: MonadThrow: Logger](
  local: LocalFiles[F],
  hdfs: HdfsFiles[F],
  frames: DataFrames[F],
  elastic: Elastic[F]
) {

  /** Indexes every dataset under the input path, moves each to `processed`, then empties the input folder. */
  def handleElasticsearchChannel(
    input: models.File,
    output: Elasticsearch,
    storage: Option[Storage]
  ): F[DataHighwaySuccessResponse] = {
    val basePath = new File(input.path).getParent
    storage match {
      case Some(HDFS) =>
        Routes.respond(input, output) {
          hdfs.listFolders(input.path).flatMap(_.traverse_(send(input.dataType, _, output, basePath, HDFS))) >>
            hdfs.cleanup(input.path)
        }
      case Some(Local) =>
        Routes.respond(input, output)(insertDocuments(input, output, basePath, Local) >> local.cleanup(input.path))
      case None => MonadThrow[F].raiseError(MustHaveFileSystemError)
    }
  }

  /** Indexes every non-empty folder under a local path and moves each to `basePath/processed`. */
  def insertDocuments(input: models.File, output: Elasticsearch, basePath: String, storage: Storage): F[Unit] =
    local
      .listNonEmptyFoldersRecursively(input.path)
      .flatMap(local.filterNonEmptyFolders)
      .flatMap(_.traverse_(send(input.dataType, _, output, basePath, storage)))

  private def send(dataType: DataType, input: String, output: Elasticsearch, basePath: String, storage: Storage): F[Unit] = {
    val indexing = if (output.bulkEnabled) indexWithBulk(dataType, input, output.index, basePath, storage)
    else indexOneByOne(dataType, input, output.index, basePath, storage)
    indexing >> Logger[F].info(s"Successfully indexing data from '$input' into the '$output' index.")
  }

  private def indexOneByOne(dataType: DataType, input: String, index: String, basePath: String, storage: Storage): F[Unit] = {
    val indexed = dataType match {
      case XLSX => xlsxFiles(input, storage).flatMap(_.traverse_(file => frames.load(dataType, file).flatMap(indexEach(_, index))))
      case _    => frames.load(dataType, input).flatMap(indexEach(_, index))
    }
    indexed >> moveToProcessed(input, basePath, storage)
  }

  private def indexWithBulk(dataType: DataType, input: String, index: String, basePath: String, storage: Storage): F[Unit] =
    dataType match {
      // XLSX: each file is moved once indexed.
      case XLSX =>
        xlsxFiles(input, storage).flatMap(_.traverse_ { file =>
          frames.load(dataType, file).flatMap(indexAll(_, index)) >> (storage match {
            case HDFS  => hdfs.movePathContent(file, basePath).void
            case Local => local.movePathContent(file, s"$basePath/processed/${new File(file).getParentFile.getName}").void
          })
        })
      case _ => frames.load(dataType, input).flatMap(indexAll(_, index)) >> moveToProcessed(input, basePath, storage)
    }

  private def xlsxFiles(input: String, storage: Storage): F[List[String]] =
    storage match {
      case HDFS  => hdfs.listFilesRecursively(input)
      case Local => local.listFilesRecursively(new File(input), XLSX.extension).map(_.map(_.getAbsolutePath))
    }

  private def moveToProcessed(input: String, basePath: String, storage: Storage): F[Unit] =
    storage match {
      case HDFS  => hdfs.movePathContent(input, basePath).void
      case Local => local.movePathContent(input, s"$basePath/processed").void
    }

  private def indexEach(dataframe: DataFrame, index: String): F[Unit] =
    frames.jsonLines(dataframe).flatMap(_.traverse_ { line =>
      elastic.index(index, line) >> Logger[F].info(s"Index: '$index' - Sent data: '$line'")
    })

  private def indexAll(dataframe: DataFrame, index: String): F[Unit] =
    frames.jsonLines(dataframe).flatMap(elastic.bulkIndex(index, _))
}
