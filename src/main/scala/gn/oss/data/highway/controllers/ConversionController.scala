package gn.oss.data.highway.controllers

import cats.data.Kleisli
import cats.effect._
import com.typesafe.scalalogging.LazyLogging
import gn.oss.data.highway.engine.Dispatcher
import gn.oss.data.highway.models.{Channel, JsonCodecs, Query, Route}
import gn.oss.data.highway.models.JsonCodecs._
import io.circe.{Decoder, Json}
import io.circe.syntax._
import org.http4s._
import org.http4s.circe._
import org.http4s.dsl.io._
import org.http4s.implicits._

object ConversionController extends LazyLogging {

  val httpRequests: Kleisli[IO, Request[IO], Response[IO]] = HttpRoutes
    .of[IO] {
      case req @ GET -> Root / "conversion" =>
        logger.info("GET Request received : " + req.toString())
        Ok(s"Data Highway REST API.")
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
  private def handle[A <: Channel: Decoder](request: Request[IO]): IO[Response[IO]] = {
    logger.info("POST Request received : " + request.toString())
    request.attemptAs[Json].value.flatMap {
      case Left(malformed) =>
        BadRequest(errorJson("The request body is not valid JSON.", malformed.message))
      case Right(body) =>
        body.as[A] match {
          case Left(invalid) =>
            BadRequest(errorJson("Invalid request.", JsonCodecs.describe(invalid)))
          case Right(channel) =>
            // Spark work blocks: keep it off the compute pool, which also serves HTTP.
            IO.blocking(Dispatcher(channel)).flatMap {
              case Right(success) => Ok(success.asJson)
              case Left(error)    => InternalServerError(error.asJson)
            }
        }
    }
  }
}
