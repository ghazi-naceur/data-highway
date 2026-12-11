package gn.oss.data.highway.algebras

import cats.effect.Sync
import cats.syntax.all.*
import gn.oss.data.highway.configs.{AppConfigs, HadoopConfigs}
import gn.oss.data.highway.models.{HDFS, Local, Storage, TemporaryLocation}

/** Where routes stage intermediate data. */
trait Workspace[F[_]] {

  /**
    * A new, unique folder under `tmp-work-dir/module/<timestamp>/`, on HDFS if `storage` is HDFS.
    *
    * @return The folder (`path`) and its parent (`basePath`)
    */
  def temporary(module: String, storage: Option[Storage]): F[TemporaryLocation]
}

object Workspace {

  def make[F[_]: Sync](app: AppConfigs, hadoop: HadoopConfigs): Workspace[F] = new Workspace[F] {

    def temporary(module: String, storage: Option[Storage]): F[TemporaryLocation] =
      (Sync[F].realTime, Sync[F].delay(java.util.UUID.randomUUID())).mapN { (now, uuid) =>
        val basePath = s"${app.tmpWorkDir}/$module/${now.toMillis}/"
        val local = TemporaryLocation(basePath + uuid.toString, basePath)
        storage match {
          case Some(HDFS)         => TemporaryLocation(hadoop.uri + local.path, hadoop.uri + local.basePath)
          case Some(Local) | None => local
        }
      }
  }
}
