package gn.oss.data.highway.algebras

import cats.effect.Sync
import cats.syntax.all.*
import gn.oss.data.highway.models.XLSX
import org.apache.commons.io.FileUtils

import java.io.{File, FileNotFoundException, FileWriter}
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.annotation.tailrec
import scala.io.Source
import scala.util.Using

/** The local file system. */
trait LocalFiles[F[_]] {

  /** The files under `path`, recursively, whose extension is `extension`. */
  def listFilesRecursively(path: File, extension: String): F[List[File]]

  /** The entries directly inside each folder. */
  def listFiles(folders: List[String]): F[List[File]]

  /** `path` and its sub-folders, recursively, keeping those that contain at least one file. */
  def listNonEmptyFoldersRecursively(path: String): F[List[String]]

  /** The folders that contain at least one file. */
  def filterNonEmptyFolders(folders: List[String]): F[List[String]]

  /** Writes `content` to `path/fileName`, creating `path` if needed. */
  def createFile(path: String, fileName: String, content: String): F[Unit]

  /**
    * Moves a file or a folder into `processedFolder`, replacing what is already there under the same name.
    *
    * @return The folder the content was moved to
    */
  def movePathContent(src: String, processedFolder: String): F[List[String]]

  /** Empties a folder, keeping the folder itself. Does nothing if it doesn't exist. */
  def cleanup(path: String): F[Unit]

  /** The lines of a text file. */
  def getLines(path: String): F[List[String]]

  /** Deletes a file or a folder with its content. */
  def delete(path: String): F[Unit]

  /** Creates a folder and its missing parents. */
  def mkdir(path: String): F[Unit]
}

object LocalFiles {

  def apply[F[_]](using files: LocalFiles[F]): LocalFiles[F] = files

  def make[F[_]: Sync]: LocalFiles[F] = new LocalFiles[F] {
    private val F = Sync[F]

    def listFilesRecursively(path: File, extension: String): F[List[File]] =
      F.blocking(filesRecursively(path, extension))

    private def filesRecursively(path: File, extension: String): List[File] = {
      val entries = path.listFiles.toList
      entries.filter(file => file.isFile && filterByExtension(file.getPath, extension)) ++
        entries.filter(_.isDirectory).flatMap(filesRecursively(_, extension))
    }

    def listFiles(folders: List[String]): F[List[File]] =
      F.blocking(folders.flatMap(folder => new File(folder).listFiles.toList))

    def listNonEmptyFoldersRecursively(path: String): F[List[String]] = {
      @tailrec
      def folders(pending: List[File], found: List[File]): List[File] =
        pending match {
          case head :: tail =>
            val entries = head.listFiles.toList
            val directories = entries.filter(_.isDirectory)
            folders(tail ++ directories, if (entries.size == directories.size) found else head :: found)
          case Nil => found
        }
      F.blocking {
        val root = new File(path)
        if (!root.isDirectory) throw new FileNotFoundException(s"The input folder '$path' doesn't exist or isn't a folder.")
        folders(List(root), Nil).map(_.getPath).reverse
      }
    }

    def filterNonEmptyFolders(folders: List[String]): F[List[String]] =
      F.blocking(folders.filter(path => new File(path).listFiles.exists(_.isFile)))

    def createFile(path: String, fileName: String, content: String): F[Unit] =
      F.blocking {
        new File(path).mkdirs()
        Using.resource(new FileWriter(new File(s"$path/$fileName"), StandardCharsets.UTF_8))(_.write(content))
      }

    def movePathContent(src: String, processedFolder: String): F[List[String]] =
      F.blocking {
        val source = new File(src)
        val target = new File(s"$processedFolder/${source.getName}")
        if (source.isFile) {
          Files.createDirectories(new File(processedFolder).toPath)
          if (target.exists()) FileUtils.forceDelete(target)
          FileUtils.moveFile(source, target)
        } else if (target.exists()) {
          FileUtils.deleteDirectory(target)
          FileUtils.moveDirectoryToDirectory(source, new File(processedFolder), false)
        } else
          FileUtils.moveDirectoryToDirectory(source, new File(processedFolder), true)
        List(processedFolder)
      }

    def cleanup(path: String): F[Unit] =
      F.blocking {
        val folder = new File(path)
        if (folder.exists()) folder.listFiles.foreach(FileUtils.forceDelete)
      }

    def getLines(path: String): F[List[String]] =
      F.blocking(Using.resource(Source.fromFile(path, "UTF-8"))(_.getLines().toList))

    def delete(path: String): F[Unit] = F.blocking(FileUtils.forceDelete(new File(path)))

    def mkdir(path: String): F[Unit] = F.blocking(new File(path).mkdirs()).void
  }

  /** Whether the file name's extension is `extension`. */
  def filterByExtension(file: String, extension: String): Boolean = {
    val fileName = file.split("/").last
    extension.equals(fileName.substring(fileName.lastIndexOf(".") + 1))
  }

  /** Windows separators to `/`. */
  def reversePathSeparator(path: String): String = path.replace("\\", "/")

  /** `parent/name` of a file, without the extension: `/a/b/c.xlsx` gives `b/c`. */
  def getFileNameAndParentFolderFromPath(path: String, extension: String = XLSX.extension): String =
    reversePathSeparator(path).split("/").takeRight(2).mkString("/").replace(s".$extension", "")
}
