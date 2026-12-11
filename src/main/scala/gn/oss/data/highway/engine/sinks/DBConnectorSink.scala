package gn.oss.data.highway.engine.sinks

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, HdfsFiles, LocalFiles}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.models
import gn.oss.data.highway.models.DataHighwayRuntimeException.MustHaveFileSystemAndSaveModeError
import gn.oss.data.highway.models.{
  Cassandra,
  CassandraDB,
  Consistency,
  DBConnector,
  DataHighwaySuccessResponse,
  DataType,
  HDFS,
  Local,
  Postgres,
  PostgresDB,
  Storage,
  XLSX
}
import org.apache.spark.sql.SaveMode
import org.typelevel.log4cats.Logger

import java.io.File

/** Files to Cassandra or Postgres. */
class DBConnectorSink[F[_]: MonadThrow: Logger](local: LocalFiles[F], hdfs: HdfsFiles[F], frames: DataFrames[F]) {

  /**
    * Inserts one dataset's rows into a table.
    *
    * @return The input path
    */
  def insert(inputDataType: DataType, inputPath: String, output: DBConnector, saveMode: SaveMode): F[String] = {
    val table = output match {
      case Cassandra(keyspace, table) => CassandraDB(keyspace, table)
      case Postgres(database, table)  => PostgresDB(database, table)
    }
    frames.load(inputDataType, inputPath).flatMap(frames.save(_, table, "", saveMode)).as(inputPath)
  }

  /** Inserts every dataset under the input path, moves each to `processed`, then empties the input folder. */
  def handleDBConnectorChannel(
    input: models.File,
    output: DBConnector,
    storage: Option[Storage],
    consistency: Option[Consistency]
  ): F[DataHighwaySuccessResponse] = {
    val basePath = new File(input.path).getParent
    (storage, consistency) match {
      case (Some(Local), Some(consist)) =>
        Routes.respond(input, output)(insertRows(input, output, basePath, consist.toSaveMode) >> local.cleanup(input.path))
      case (Some(HDFS), Some(consist)) =>
        Routes.respond(input, output)(hdfsFS(input, output, basePath, consist.toSaveMode))
      case _ => MonadThrow[F].raiseError(MustHaveFileSystemAndSaveModeError)
    }
  }

  private def hdfsFS(input: models.File, output: DBConnector, basePath: String, saveMode: SaveMode): F[Unit] =
    for {
      folders <- hdfs.listFolders(input.path)
      _ <- Logger[F].info(s"Folders to be processed : $folders")
      filtered <- hdfs.filterNonEmptyFolders(folders)
      _ <- filtered.traverse_ { subFolder =>
        val inserted = input.dataType match {
          case XLSX => hdfs.listFiles(subFolder).flatMap(_.traverse_(insert(input.dataType, _, output, saveMode)))
          case _    => insert(input.dataType, subFolder, output, saveMode).void
        }
        inserted >> hdfs.movePathContent(subFolder, basePath)
      }
      _ <- hdfs.cleanup(input.path)
    } yield ()

  /**
    * Inserts every dataset under a local folder and moves each to `basePath/processed`.
    *
    * @return The folders the datasets were moved to
    */
  def insertRows(input: models.File, output: DBConnector, basePath: String, saveMode: SaveMode): F[List[List[String]]] =
    for {
      folders <- local.listNonEmptyFoldersRecursively(input.path)
      _ <- Logger[F].info(s"Folders to be processed : $folders")
      filtered <- local.filterNonEmptyFolders(folders)
      moved <- input.dataType match {
        case XLSX =>
          local.listFiles(filtered).flatMap(_.traverse { file =>
            insert(input.dataType, file.toURI.getPath, output, saveMode).flatMap { inserted =>
              val parentFolder = new File(inserted).getParentFile.toURI.getPath.split("/").takeRight(1).mkString("/")
              local.movePathContent(inserted, s"$basePath/processed/$parentFolder")
            }
          })
        case _ =>
          filtered.traverse { subFolder =>
            insert(input.dataType, subFolder, output, saveMode)
              .flatMap(inserted => local.movePathContent(inserted, s"$basePath/processed"))
          }
      }
    } yield moved
}
