package gn.oss.data.highway.controllers

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import gn.oss.data.highway.models.{Channel, DataHighwayError, DataHighwaySuccess, DataHighwaySuccessResponse, ErrorKind}
import io.circe.Json
import io.circe.parser.parse
import org.http4s.{Method, Request, Status, Uri}
import org.http4s.implicits._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.noop.NoOpLogger

/** The HTTP layer, with a stub in place of the engine. */
class ConversionControllerSpec extends AnyFlatSpec with Matchers {

  private given Logger[IO] = NoOpLogger[IO]

  private val succeeds: Channel => IO[DataHighwaySuccessResponse] = _ => IO.pure(DataHighwaySuccess("in", "out"))

  private val validRoute =
    """{"input": {"file": {"path": "/in", "format": "json"}}, "output": {"file": {"path": "/out", "format": "csv"}},
      | "storage": "local", "save-mode": "overwrite"}""".stripMargin

  private def post(path: String, body: String, dispatch: Channel => IO[DataHighwaySuccessResponse] = succeeds): (Status, Json) = {
    val request = Request[IO](Method.POST, uri"http://localhost".withPath(Uri.Path.unsafeFromString(path))).withEntity(body)
    val response = new ConversionController[IO](dispatch).httpRequests.run(request).unsafeRunSync()
    (response.status, parse(response.as[String].unsafeRunSync()).toOption.get)
  }

  "POST /conversion/route" should "answer 400 with a JSON error when the body is not JSON" in {
    val (status, body) = post("/conversion/route", "{not json")
    status shouldBe Status.BadRequest
    body.hcursor.get[String]("error") shouldBe Right("The request body is not valid JSON.")
  }

  it should "answer 400 with the reason when the request is invalid" in {
    val (status, body) = post(
      "/conversion/route",
      """{"input": {"file": {"path": "/in", "format": "json"}}, "output": {"file": {"path": "/out", "format": "csv"}},
        | "storage": "local", "save-mode": "upsert"}""".stripMargin
    )
    status shouldBe Status.BadRequest
    body shouldBe Json.obj(
      "error" -> Json.fromString("Invalid request."),
      "cause" -> Json.fromString(
        "save-mode: unknown save mode 'upsert': expected one of 'append', 'error-if-exists', 'ignore', 'overwrite'"
      )
    )
  }

  it should "reject the former format with a pointer to what is wrong" in {
    val (status, body) = post("/conversion/route", """{"route": {"input": {"type": "file"}}}""")
    status shouldBe Status.BadRequest
    body.hcursor.get[String]("cause") shouldBe Right("unknown field 'route': expected input, output, storage, save-mode")
  }

  it should "answer 200 with the result of a valid route" in {
    post("/conversion/route", validRoute) shouldBe
      (Status.Ok, Json.obj("input" -> Json.fromString("in"), "output" -> Json.fromString("out")))
  }

  it should "answer 500 with the error when the route fails" in {
    val failing: Channel => IO[DataHighwaySuccessResponse] = _ => IO.raiseError(DataHighwayError("No luck.", "Some cause."))
    post("/conversion/route", validRoute, failing) shouldBe
      (Status.InternalServerError, Json.obj("error" -> Json.fromString("No luck."), "cause" -> Json.fromString("Some cause.")))
  }

  it should "answer 500 with a JSON error for an unexpected failure too" in {
    val crashing: Channel => IO[DataHighwaySuccessResponse] = _ => IO.raiseError(new IllegalStateException("boom"))
    post("/conversion/route", validRoute, crashing) shouldBe (Status.InternalServerError, Json.obj("error" -> Json.fromString("boom")))
  }

  for (
    (kind, status) <- List(
      ErrorKind.InvalidRequest -> Status.BadRequest,
      ErrorKind.NotFound -> Status.NotFound,
      ErrorKind.Conflict -> Status.Conflict,
      ErrorKind.Rejected -> Status.UnprocessableContent,
      ErrorKind.Failed -> Status.InternalServerError,
      ErrorKind.Unavailable -> Status.ServiceUnavailable
    )
  )
    it should s"answer ${status.code} with the error when the route fails with a $kind error" in {
      val failing: Channel => IO[DataHighwaySuccessResponse] = _ => IO.raiseError(DataHighwayError("No luck.", "Why.", kind))
      post("/conversion/route", validRoute, failing) shouldBe
        (status, Json.obj("error" -> Json.fromString("No luck."), "cause" -> Json.fromString("Why.")))
    }

  it should "answer with the status of the kind of a library's exception" in {
    val missing: Channel => IO[DataHighwaySuccessResponse] = _ => IO.raiseError(new java.io.FileNotFoundException("/in"))
    post("/conversion/route", validRoute, missing) shouldBe (Status.NotFound, Json.obj("error" -> Json.fromString("/in")))
  }

  "POST /conversion/query" should "answer 400 for an unknown operation" in {
    val (status, body) = post("/conversion/query", """{"topic-purge": {"topic": "t"}}""")
    status shouldBe Status.BadRequest
    body.hcursor.get[String]("cause").toOption.get should startWith("unknown operation 'topic-purge'")
  }
}
