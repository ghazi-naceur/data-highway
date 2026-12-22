package gn.oss.data.highway.integration

import cats.effect.IO
import gn.oss.data.highway.controllers.ConversionController
import gn.oss.data.highway.models.{Append, PostgresDB}
import gn.oss.data.highway.utils.CassandraStore
import io.circe.Json
import io.circe.parser.parse
import org.apache.commons.io.FileUtils
import org.apache.spark.sql.SaveMode
import org.http4s.implicits.*
import org.http4s.{Method, Request, Status, Uri}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.nio.charset.StandardCharsets
import java.nio.file.Paths
import java.util.UUID

/**
  * What the REST API answers when a request fails: the status code and the JSON error, with the real engine and real
  * servers behind the controller.
  */
class ErrorStatusSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  private lazy val controller = new ConversionController[IO](channel => dispatcher(channel))

  /** Sends `body` to `POST /conversion/<path>`, giving the status, the error message and its cause. */
  private def post(path: String, body: String): (Status, String, String) = {
    val request = Request[IO](Method.POST, uri"http://localhost".withPath(Uri.Path.unsafeFromString(s"/conversion/$path")))
      .withEntity(body)
    val response = run(controller.httpRequests.run(request)).toOption.get
    val json = parse(run(response.as[String]).toOption.get).toOption.get.hcursor
    (response.status, json.get[String]("error").getOrElse(""), json.get[String]("cause").getOrElse(""))
  }

  private def route(input: String, output: String, extra: String = ""): (Status, String, String) =
    post("route", s"""{"input": $input, "output": $output$extra}""")

  private def statusOf(response: (Status, String, String)): Status = response._1

  private def unique(prefix: String) = s"$prefix-${UUID.randomUUID().toString.take(8)}"
  private def file(path: String, format: String = "json") = s"""{"file": {"path": "$path", "format": "$format"}}"""
  private def postgres(table: String, database: String = "postgres") =
    s"""{"postgres": {"database": "$database", "table": "$table"}}"""
  private def cassandra(table: String) = s"""{"cassandra": {"keyspace": "${Servers.keyspace}", "table": "$table"}}"""
  private def kafka(topic: String, mode: String = "") =
    s"""{"kafka": {"topic": "$topic"${if (mode.isEmpty) "" else s""", "mode": $mode"""}}}"""
  private def elasticsearch(index: String, bulk: Boolean = false, query: String = "") =
    s"""{"elasticsearch": {"index": "$index", "bulk-enabled": $bulk${if (query.isEmpty) "" else s""", "search-query": $query"""}}}"""
  private val local = """, "storage": "local""""
  private def localWith(saveMode: String) = s""", "storage": "local", "save-mode": "$saveMode""""
  private def saveMode(mode: String) = s""", "save-mode": "$mode""""

  /** A local input folder holding one dataset of the people. */
  private def peopleFolder(): String = {
    val root = localFolder()
    FileUtils.copyDirectory(Paths.get("src/test/resources/data/json/input/mock-data-1").toFile, Paths.get(root, "people").toFile)
    root
  }

  private lazy val peopleTable = {
    val table = "status_people"
    run(routeFrames.save(peopleFrame, PostgresDB("postgres", table), "", SaveMode.Append)) shouldBe Right(())
    table
  }

  private lazy val cassandraPeople = {
    val table = "status_people"
    createPeopleTable(table)
    CassandraStore.save(peopleFrame, Servers.cassandraConf, Servers.keyspace, table, SaveMode.Append)
    table
  }

  private lazy val topic = {
    val name = unique("status")
    createTopic(name)
    name
  }

  private val unreachableBrokers = "localhost:1"

  // 400: the request can't be run as it is --------------------------------------------------------------------------

  "A route" should "answer 400 when a file output has no save mode" in {
    val (status, error, _) = route(file(peopleFolder()), file(localFolder(), "csv"), local)
    status shouldBe Status.BadRequest
    error should include("'Consistency' properties must be set")
  }

  it should "answer 400 when a Kafka mirror has a save mode" in {
    val output = unique("status-mirror")
    createTopic(output)
    statusOf(
      route(kafka(topic, s"""{"pure-kafka-streams-producer": {"brokers": "${Servers.brokers}", "stream-app-id": "a", "offset": "earliest"}}"""), kafka(output), saveMode("append"))
    ) shouldBe Status.BadRequest
  }

  it should "answer 400 when a Kafka consumer sends to files without a save mode, before starting" in {
    val consumer = s"""{"pure-kafka-consumer": {"brokers": "${Servers.brokers}", "consumer-group": "g", "offset": "earliest"}}"""
    statusOf(route(kafka(topic, consumer), file(localFolder()), local)) shouldBe Status.BadRequest
  }

  it should "answer 400 when Elasticsearch refuses the index name, one document at a time or in bulk" in {
    for (bulk <- List(false, true)) {
      val (status, error, cause) = route(file(peopleFolder()), elasticsearch(s"Upper-Case-$bulk", bulk), local)
      status shouldBe Status.BadRequest
      s"$error $cause" should include("invalid_index_name_exception")
    }
  }

  it should "answer 400 when Cassandra is asked to overwrite a table" in {
    statusOf(route(file(peopleFolder()), cassandra(cassandraPeople), localWith("overwrite"))) shouldBe Status.BadRequest
  }

  // 404: something the request names doesn't exist ------------------------------------------------------------------

  it should "answer 404 when the input folder doesn't exist" in {
    statusOf(route(file(s"${localFolder()}/missing"), file(localFolder(), "csv"), localWith("append"))) shouldBe Status.NotFound
  }

  it should "answer 404 when the PostgreSQL table or database doesn't exist" in {
    statusOf(route(postgres("no_such_table"), file(localFolder()), localWith("append"))) shouldBe Status.NotFound
    statusOf(route(postgres(peopleTable, "no_such_db"), file(localFolder()), localWith("append"))) shouldBe Status.NotFound
  }

  it should "answer 404 when the Cassandra table doesn't exist" in {
    statusOf(route(cassandra("no_such_table"), file(localFolder()), localWith("append"))) shouldBe Status.NotFound
  }

  it should "answer 404 when the Elasticsearch index doesn't exist" in {
    statusOf(route(elasticsearch("no-such-index", query = "\"match-all\""), file(localFolder()), localWith("append"))) shouldBe
      Status.NotFound
  }

  it should "answer 404 when the Kafka topic doesn't exist, naming it" in {
    val consumer = s"""{"spark-kafka-plugin-consumer": {"brokers": "${Servers.brokers}", "offset": "earliest"}}"""
    val (status, _, cause) = route(kafka("no-such-topic", consumer), file(localFolder()), localWith("append"))
    status shouldBe Status.NotFound
    cause should include("'no-such-topic'")
  }

  // 409: the output exists and the save mode forbids writing over it ------------------------------------------------

  it should "answer 409 when a PostgreSQL table exists and the save mode is ErrorIfExists" in {
    statusOf(route(file(peopleFolder()), postgres(peopleTable), localWith("error-if-exists"))) shouldBe Status.Conflict
  }

  it should "answer 409 when a Cassandra table has rows and the save mode is ErrorIfExists" in {
    statusOf(route(file(peopleFolder()), cassandra(cassandraPeople), localWith("error-if-exists"))) shouldBe Status.Conflict
  }

  it should "answer 409 when an output folder exists and the save mode is ErrorIfExists" in {
    val output = localFolder()
    route(file(peopleFolder()), file(output, "csv"), localWith("append"))._1 shouldBe Status.Ok
    statusOf(route(file(peopleFolder()), file(output, "csv"), localWith("error-if-exists"))) shouldBe Status.Conflict
  }

  // 422: a server refused the data ----------------------------------------------------------------------------------

  it should "answer 422 when Kafka refuses a record that is too large" in {
    val root = localFolder()
    val big = Json.obj("id" -> Json.fromInt(1), "text" -> Json.fromString("x" * (2 * 1024 * 1024))).noSpaces
    FileUtils.writeStringToFile(Paths.get(root, "big", "big.json").toFile, big, StandardCharsets.UTF_8)
    val (status, error, _) =
      route(file(root), kafka(topic, s"""{"pure-kafka-producer": "${Servers.brokers}"}"""), local)
    status shouldBe Status.UnprocessableContent
    error should include("larger than 1048576")
  }

  // 503: a server can't be reached ----------------------------------------------------------------------------------

  it should "answer 503 when the Kafka brokers can't be reached" in {
    statusOf(route(file(peopleFolder()), kafka(topic, s"""{"pure-kafka-producer": "$unreachableBrokers"}"""), local)) shouldBe
      Status.ServiceUnavailable
  }

  // Operations -----------------------------------------------------------------------------------------------------

  "An operation" should "answer 409 when the index already exists, and 404 when deleting one that doesn't" in {
    val index = unique("status-index")
    post("query", s"""{"index-creation": {"index": "$index"}}""")._1 shouldBe Status.Ok
    statusOf(post("query", s"""{"index-creation": {"index": "$index"}}""")) shouldBe Status.Conflict
    statusOf(post("query", s"""{"index-deletion": "no-such-index"}""")) shouldBe Status.NotFound
  }

  it should "answer 400 when Elasticsearch can't parse the mapping" in {
    val index = unique("status-mapping")
    post("query", s"""{"index-creation": {"index": "$index"}}""")._1 shouldBe Status.Ok
    val mapping = """{"properties": {"id": {"type": "no-such-type"}}}"""
    statusOf(post("query", s"""{"index-mapping": {"index": "$index", "mapping": $mapping}}""")) shouldBe Status.BadRequest
  }

  it should "answer 409 when the topic already exists, and 404 when deleting one that doesn't" in {
    val create = s"""{"topic-creation": {"topic": "$topic", "brokers": "${Servers.brokers}", "partitions": 1, "replication-factor": 1}}"""
    statusOf(post("query", create)) shouldBe Status.Conflict
    statusOf(post("query", s"""{"topic-deletion": {"topic": "no-such-topic", "brokers": "${Servers.brokers}"}}""")) shouldBe
      Status.NotFound
  }

  it should "answer 400 when the replication factor is larger than the number of brokers" in {
    val create =
      s"""{"topic-creation": {"topic": "${unique("status-rf")}", "brokers": "${Servers.brokers}", "partitions": 1, "replication-factor": 3}}"""
    statusOf(post("query", create)) shouldBe Status.BadRequest
  }

  it should "answer 503 when the Kafka brokers can't be reached" in {
    statusOf(post("query", s"""{"topics-list": "$unreachableBrokers"}""")) shouldBe Status.ServiceUnavailable
  }
}
