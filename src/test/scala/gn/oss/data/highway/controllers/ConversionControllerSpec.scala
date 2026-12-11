package gn.oss.data.highway.controllers

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import io.circe.Json
import io.circe.parser.parse
import org.http4s.{Method, Request, Status, Uri}
import org.http4s.implicits._
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The request-validation paths: these never reach Spark. */
class ConversionControllerSpec extends AnyFlatSpec with Matchers {

  private def post(path: String, body: String): (Status, Json) = {
    val request = Request[IO](Method.POST, uri"http://localhost".withPath(Uri.Path.unsafeFromString(path))).withEntity(body)
    val response = ConversionController.httpRequests.run(request).unsafeRunSync()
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

  "POST /conversion/query" should "answer 400 for an unknown operation" in {
    val (status, body) = post("/conversion/query", """{"topic-purge": {"topic": "t"}}""")
    status shouldBe Status.BadRequest
    body.hcursor.get[String]("cause").toOption.get should startWith("unknown operation 'topic-purge'")
  }
}
