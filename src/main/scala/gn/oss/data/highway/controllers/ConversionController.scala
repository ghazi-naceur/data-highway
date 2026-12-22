package gn.oss.data.highway.controllers

import cats.effect.Concurrent
import cats.syntax.all.*
import gn.oss.data.highway.engine.Errors
import gn.oss.data.highway.models.JsonCodecs.*
import gn.oss.data.highway.models.{Channel, DataHighwayErrorResponse, DataHighwaySuccessResponse, JsonCodecs, Query, Route}
import io.circe.syntax.*
import io.circe.{Decoder, Json}
import org.http4s.*
import org.http4s.circe.*
import org.http4s.dsl.Http4sDsl
import org.http4s.implicits.*
import org.typelevel.log4cats.Logger

/**
  * The REST API: `GET /conversion`, `POST /conversion/route` and `POST /conversion/query`.
  *
  * @param dispatch Runs a route or an operation (the engine's `Dispatcher`)
  */
class ConversionController[F[_]: Concurrent: Logger](dispatch: Channel => F[DataHighwaySuccessResponse])
    extends Http4sDsl[F] {

  val httpRequests: HttpApp[F] = HttpRoutes
    .of[F] {
      case req @ GET -> Root / "conversion" =>
        Logger[F].info(s"GET Request received : $req") >> Ok("Data Highway REST API.")
      case req @ POST -> Root / "conversion" / "query" => handle[Query](req)
      case req @ POST -> Root / "conversion" / "route" => handle[Route](req)
    }
    .orNotFound

  /**
    * Decodes the request body (see [[JsonCodecs]] for the format) and runs it.
    *
    * @return 200 with the result; 400 when the body isn't valid JSON or isn't a valid request; when running it
    *         fails, the status of the error's kind (see [[gn.oss.data.highway.models.ErrorKind]]): 400, 404, 409, 422,
    *         500 or 503
    */
  private def handle[A <: Channel: Decoder](request: Request[F]): F[Response[F]] =
    Logger[F].info(s"POST Request received : $request") >>
      request.attemptAs[Json].value.flatMap {
        case Left(malformed) => BadRequest(errorJson("The request body is not valid JSON.", malformed.message))
        case Right(body) =>
          body.as[A] match {
            case Left(invalid) => BadRequest(errorJson("Invalid request.", JsonCodecs.describe(invalid)))
            case Right(channel) =>
              dispatch(channel).attempt.flatMap {
                case Right(success) => Ok(success.asJson)
                case Left(failure) =>
                  val error = Errors.from(failure)
                  val logged = failure match {
                    case _: DataHighwayErrorResponse => Logger[F].info(s"Request failed: ${error.getMessage}")
                    case unexpected                  => Logger[F].error(unexpected)("Unexpected failure")
                  }
                  logged.as(Response[F](Status.fromInt(error.kind.status).getOrElse(Status.InternalServerError)).withEntity(error.asJson))
              }
          }
      }
}
