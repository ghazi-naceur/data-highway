package gn.oss.data.highway.engine.converter

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, HdfsFiles, LocalFiles}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.models
import gn.oss.data.highway.models.DataHighwayRuntimeException.MustHaveFileSystemAndSaveModeError
import gn.oss.data.highway.models.{Consistency, DataHighwaySuccessResponse, DataType, HDFS, Local, Storage, XLSX}
import org.apache.spark.sql.SaveMode
import org.typelevel.log4cats.Logger

import java.io.File

/** File to file conversion. */
class FileConverter[F[_]: MonadThrow: Logger](local: LocalFiles[F], hdfs: HdfsFiles[F], frames: DataFrames[F]) {

  /**
    * Converts one dataset to another format.
    *
    * @return The input path
    */
  def convert(
    inputDataType: DataType,
    inputPath: String,
    outputDataType: DataType,
    outputPath: String,
    saveMode: SaveMode
  ): F[String] =
    frames.load(inputDataType, inputPath).flatMap(frames.save(_, outputDataType, outputPath, saveMode)).as(inputPath)

  /**
    * Converts every dataset (sub-folder, or file for XLSX) under the input path, moves each converted input to the
    * `processed` folder next to the input folder, then empties the input folder.
    */
  def handleChannel(
    input: models.File,
    output: models.File,
    storage: Option[Storage],
    consistency: Option[Consistency]
  ): F[DataHighwaySuccessResponse] = {
    val basePath = new File(input.path).getParent
    (storage, consistency) match {
      case (Some(Local), Some(consist)) => Routes.respond(input, output)(localFS(input, output, basePath, consist.toSaveMode))
      case (Some(HDFS), Some(consist))  => Routes.respond(input, output)(hdfsFS(input, output, basePath, consist.toSaveMode))
      case _                            => MonadThrow[F].raiseError(MustHaveFileSystemAndSaveModeError)
    }
  }

  private def hdfsFS(input: models.File, output: models.File, basePath: String, saveMode: SaveMode): F[Unit] =
    for {
      folders <- hdfs.listFolders(input.path)
      _ <- Logger[F].info(s"Folders to be processed : $folders")
      filtered <- hdfs.filterNonEmptyFolders(folders)
      _ <- input.dataType match {
        case XLSX =>
          filtered.traverse_ { subFolder =>
            hdfs.listFiles(subFolder).flatMap(_.traverse_ { file =>
              val fullOutputPath = s"${output.path}/${LocalFiles.getFileNameAndParentFolderFromPath(file)}"
              convert(input.dataType, file, output.dataType, fullOutputPath, saveMode)
            }) >> hdfs.movePathContent(subFolder, basePath)
          }
        case _ =>
          filtered.traverse_ { subFolder =>
            val fullOutputPath = s"${output.path}/${subFolder.split("/").last}"
            convert(input.dataType, subFolder, output.dataType, fullOutputPath, saveMode) >>
              hdfs.movePathContent(subFolder, basePath)
          }
      }
      _ <- hdfs.cleanup(input.path)
    } yield ()

  private def localFS(input: models.File, output: models.File, basePath: String, saveMode: SaveMode): F[Unit] =
    for {
      folders <- local.listNonEmptyFoldersRecursively(input.path)
      _ <- Logger[F].info(s"Folders to be processed : $folders")
      filtered <- local.filterNonEmptyFolders(folders)
      _ <- input.dataType match {
        case XLSX =>
          local.listFiles(filtered).flatMap(_.traverse_ { file =>
            val path = file.toURI.getPath
            val fullOutputPath = s"${output.path}/${LocalFiles.getFileNameAndParentFolderFromPath(path)}"
            convert(input.dataType, path, output.dataType, fullOutputPath, saveMode).flatMap { converted =>
              val parentFolder = new File(converted).getParentFile.toURI.getPath.split("/").takeRight(1).mkString("/")
              local.movePathContent(converted, s"$basePath/processed/$parentFolder")
            }
          })
        case _ =>
          filtered.traverse_ { subFolder =>
            val fullOutputPath = s"${output.path}/${LocalFiles.reversePathSeparator(subFolder).split("/").last}"
            convert(input.dataType, subFolder, output.dataType, fullOutputPath, saveMode)
              .flatMap(converted => local.movePathContent(converted, s"$basePath/processed"))
          }
      }
      _ <- local.cleanup(input.path)
    } yield ()
}
