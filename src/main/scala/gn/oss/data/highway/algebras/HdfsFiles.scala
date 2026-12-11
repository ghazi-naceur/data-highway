package gn.oss.data.highway.algebras

import cats.effect.Sync
import cats.syntax.all.*
import org.apache.hadoop.fs.{FileSystem, LocatedFileStatus, Path, RemoteIterator}

import java.io.{BufferedWriter, File, OutputStreamWriter}
import java.nio.charset.StandardCharsets
import scala.annotation.tailrec
import scala.util.Using

/** HDFS. Paths are full URIs (`hdfs://host:port/...`) or absolute paths on the configured file system. */
trait HdfsFiles[F[_]] {

  /** Writes `content` to `file`, replacing it. */
  def save(file: String, content: String): F[Unit]

  /** Creates a folder and its missing parents. */
  def mkdir(folder: String): F[Boolean]

  /** Renames `src` to `dest`. */
  def move(src: String, dest: String): F[Boolean]

  /** Empties a folder (deletes, then recreates it). */
  def cleanup(folder: String): F[Boolean]

  /** The URIs of the folders directly inside `path`. */
  def listFolders(path: String): F[List[String]]

  /** The URIs of the files under `path`, recursively. */
  def listFiles(path: String): F[List[String]]

  /** The files under `path`, recursively, as `hdfs://host:port/...` URIs, sorted. */
  def listFilesRecursively(path: String): F[List[String]]

  /** The folders that contain at least one file. */
  def filterNonEmptyFolders(folders: List[String]): F[List[String]]

  /**
    * Moves a file, or the files of a folder, into `basePath/zone`.
    *
    * @return The new locations
    */
  def movePathContent(src: String, basePath: String, zone: String = "processed"): F[List[String]]

  /** Deletes a file or a folder with its content. */
  def delete(path: String): F[Boolean]
}

object HdfsFiles {

  /**
    * @param fs The Hadoop file system
    * @param uri `hdfs://host:port`, the prefix of the URIs that `listFilesRecursively` returns
    */
  def make[F[_]: Sync](fs: FileSystem, uri: String): HdfsFiles[F] = new HdfsFiles[F] {
    private val F = Sync[F]

    def save(file: String, content: String): F[Unit] =
      F.blocking {
        Using.resource(new BufferedWriter(new OutputStreamWriter(fs.create(new Path(file), true), StandardCharsets.UTF_8)))(
          _.write(content)
        )
      }

    def mkdir(folder: String): F[Boolean] = F.blocking(fs.mkdirs(new Path(folder)))

    def move(src: String, dest: String): F[Boolean] = F.blocking(fs.rename(new Path(src), new Path(dest)))

    def cleanup(folder: String): F[Boolean] =
      F.blocking {
        fs.delete(new Path(folder), true)
        fs.mkdirs(new Path(folder))
      }

    def listFolders(path: String): F[List[String]] =
      F.blocking(fs.listStatus(new Path(path)).filter(_.isDirectory).map(_.getPath.toUri.toString).toList)

    def listFiles(path: String): F[List[String]] = {
      @tailrec
      def collect(iterator: RemoteIterator[LocatedFileStatus], found: List[String]): List[String] =
        if (iterator.hasNext) collect(iterator, iterator.next.getPath.toUri.toString :: found) else found
      F.blocking(collect(fs.listFiles(new Path(path), true), Nil))
    }

    def listFilesRecursively(path: String): F[List[String]] = {
      def collect(path: String): List[String] =
        fs.listStatus(new Path(path))
          .toList
          .flatMap { status =>
            if (status.isFile) List(uri + status.getPath.toUri.getPath)
            else collect(status.getPath.toUri.getPath)
          }
      F.blocking(collect(path).sorted)
    }

    def filterNonEmptyFolders(folders: List[String]): F[List[String]] =
      F.blocking(folders.filter(folder => fs.listFiles(new Path(folder), false).hasNext))

    def movePathContent(src: String, basePath: String, zone: String): F[List[String]] =
      F.blocking(fs.getFileStatus(new Path(src)).isFile).flatMap { isFile =>
        if (isFile) {
          val destination = s"$basePath/$zone/${src.split("/").takeRight(2).mkString("/")}"
          mkdir(withoutUriPrefix(destination.split("/").dropRight(1).mkString("/"))) >>
            move(src, withoutUriPrefix(destination)).as(List(destination))
        } else {
          val destination = s"$basePath/$zone/${new File(src).getName}"
          mkdir(withoutUriPrefix(destination)) >>
            listFiles(src).flatMap(_.traverse { file =>
              val name = file.split("/").last
              move(withoutUriPrefix(file), s"${withoutUriPrefix(destination)}/$name").as(s"$destination/$name")
            })
        }
      }

    def delete(path: String): F[Boolean] = F.blocking(fs.delete(new Path(path), true))
  }

  /** The path part of an `hdfs://host:port/...` URI. */
  def withoutUriPrefix(path: String): String = "/" + path.replace("//", "/").split("/").drop(2).mkString("/")
}
