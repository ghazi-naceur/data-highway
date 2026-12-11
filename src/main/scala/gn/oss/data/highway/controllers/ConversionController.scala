package gn.oss.data.highway.controllers

import cats.effect.Concurrent
import cats.syntax.all.*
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
    * @return 200 with the result, 400 when the body isn't valid JSON or isn't a valid request,
    *         500 when running it fails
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
                case Right(success)                         => Ok(success.asJson)
                case Left(error: DataHighwayErrorResponse) => InternalServerError(error.asJson)
                case Left(error) =>
                  Logger[F].error(error)("Unexpected failure") >>
                    InternalServerError(errorJson(Option(error.getMessage).getOrElse(error.toString)))
              }
          }
      }
}
