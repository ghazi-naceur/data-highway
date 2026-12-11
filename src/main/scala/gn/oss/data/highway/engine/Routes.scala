package gn.oss.data.highway.engine

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.models.{
  DataHighwayError,
  DataHighwayErrorResponse,
  DataHighwaySuccess,
  DataHighwaySuccessResponse,
  Input,
  Output,
  Plug
}
import org.typelevel.log4cats.Logger

object Routes {

  /**
    * Runs a route's work and describes its outcome: the success response, or a `DataHighwayError` that keeps the
    * failure's message and cause. Domain errors (`DataHighwayErrorResponse`) are passed on as they are.
    */
  def respond[F[_]: MonadThrow: Logger, A](input: Input, output: Output)(work: F[A]): F[DataHighwaySuccessResponse] =
    work.attempt.flatMap {
      case Right(_) =>
        Logger[F]
          .info(s"Successful route. Input: '$input' | Output: '$output'")
          .as(DataHighwaySuccess(Plug.summary(input), Plug.summary(output)))
      case Left(domain: DataHighwayErrorResponse) => MonadThrow[F].raiseError(domain)
      case Left(error) =>
        Logger[F].error(error)(s"Route failed. Input: '$input' | Output: '$output'") >>
          MonadThrow[F].raiseError(DataHighwayError(error.getMessage, Option(error.getCause).fold("")(_.toString)))
    }

  /** Fails with `error` unless `condition` holds. */
  def require[F[_]: MonadThrow](condition: Boolean, error: => DataHighwayErrorResponse): F[Unit] =
    MonadThrow[F].raiseUnless(condition)(error)
}
