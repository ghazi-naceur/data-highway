package gn.oss.data.highway.algebras

import cats.effect.std.Supervisor
import cats.effect.{Concurrent, Deferred, Resource}
import cats.syntax.all.*
import org.typelevel.log4cats.Logger

/** Long-running background work (streaming jobs), stopped when the application stops. */
trait Jobs[F[_]] {

  /**
    * Starts a job in the background: acquires `resource`, then runs `job` with it until the job ends or the
    * application stops, and finally releases the resource.
    *
    * Returns once the resource is acquired, so a job that can't start (a bad broker address, say) fails the
    * call instead of failing unseen in the background. Failures after that are logged.
    */
  def start[A](name: String, resource: Resource[F, A])(job: A => F[Unit]): F[Unit]
}

object Jobs {

  def make[F[_]: Concurrent: Logger](supervisor: Supervisor[F]): Jobs[F] = new Jobs[F] {

    def start[A](name: String, resource: Resource[F, A])(job: A => F[Unit]): F[Unit] =
      Deferred[F, Either[Throwable, Unit]].flatMap { started =>
        val run = resource.attempt.use {
          case Left(error) => started.complete(Left(error)).void
          case Right(acquired) =>
            started.complete(Right(())) >>
              Logger[F].info(s"Job '$name' started.") >>
              job(acquired).handleErrorWith(error => Logger[F].error(error)(s"Job '$name' failed."))
        }
        supervisor.supervise(run) >> started.get.rethrow
      }
  }
}
