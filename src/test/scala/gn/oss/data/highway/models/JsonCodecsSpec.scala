package gn.oss.data.highway.models

import scala.io.Source

import gn.oss.data.highway.models.JsonCodecs._
import io.circe.parser.parse
import io.circe.syntax._
import io.circe.{Decoder, Json}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class JsonCodecsSpec extends AnyFlatSpec with Matchers {

  private def decode[A: Decoder](json: String): Either[String, A] =
    parse(json).left.map(_.message).flatMap(_.as[A].left.map(JsonCodecs.describe))

  private def decoded[A: Decoder](json: String): A =
    decode[A](json).fold(error => fail(s"expected '$json' to decode, got: $error"), identity)

  private def error[A: Decoder](json: String): String =
    decode[A](json).fold(identity, value => fail(s"expected '$json' to be rejected, got: $value"))

  "A route" should "decode with string choices and single-key objects for choices with options" in {
    decoded[Route]("""{
      "input": {"file": {"path": "/in", "format": {"csv": {"separator": ";", "header": false}}}},
      "output": {"file": {"path": "/out", "format": {"parquet": {"compression": "gzip"}}}},
      "storage": "hdfs",
      "save-mode": "error-if-exists"
    }""") shouldBe Route(
      File(CSV(inferSchema = true, header = false, separator = ";"), "/in"),
      File(PARQUET(Some(Gzip)), "/out"),
      Some(HDFS),
      Some(ErrorIfExists)
    )
  }

  it should "leave storage and save-mode out when they are missing or null" in {
    decoded[Route]("""{"input": {"postgres": {"database": "db", "table": "t"}},
                      "output": {"cassandra": {"keyspace": "ks", "table": "t"}}, "storage": null}""") shouldBe
      Route(Postgres("db", "t"), Cassandra("ks", "t"), scala.None, scala.None)
  }

  "A file format" should "accept a bare string, or the same name holding options" in {
    decoded[DataType](""""json"""") shouldBe JSON
    decoded[DataType]("""{"avro": {}}""") shouldBe AVRO
    decoded[DataType](""""parquet"""") shouldBe PARQUET(scala.None)
    decoded[DataType]("""{"orc": {"compression": "zlib"}}""") shouldBe ORC(Some(Zlib))
    decoded[DataType]("""{"xml": {"root-tag": "persons", "row-tag": "person"}}""") shouldBe XML("persons", "person")
  }

  it should "give CSV options defaults" in {
    decoded[DataType](""""csv"""") shouldBe CSV(inferSchema = true, header = true, separator = ",")
    decoded[DataType]("""{"csv": {"separator": "|"}}""") shouldBe CSV(inferSchema = true, header = true, separator = "|")
  }

  it should "explain what is wrong, and where" in {
    error[Route]("""{"input": {"file": {"path": "/in", "format": "jsn"}}, "output": {"kafka": {"topic": "t"}}}""") shouldBe
      "input.file.format: unknown file format 'jsn': expected one of 'avro', 'csv', 'json', 'orc', 'parquet', 'xlsx', 'xml'"
    error[DataType](""""xml"""") shouldBe """'xml' needs options: write it as {"xml": ...}"""
    error[DataType]("""{"json": {"pretty": true}}""") shouldBe """'json' takes no options: write it as "json""""
    error[DataType]("""{"xml": {"root-tag": "persons"}}""") shouldBe "xml: missing field 'row-tag'"
    error[DataType]("""{"csv": {"seperator": ";"}}""") shouldBe
      "csv: unknown field 'seperator': expected infer-schema, header, separator"
    error[DataType]("""{"csv": {"header": "yes"}}""") shouldBe """csv.header: expected 'true' or 'false', got "yes""""
    error[DataType]("""{"csv": {}, "json": {}}""") should startWith("expected a single file format, got several keys")
    error[Consistency](""""replace"""") shouldBe
      "unknown save mode 'replace': expected one of 'append', 'error-if-exists', 'ignore', 'overwrite'"
    error[Route]("""{"input": {"file": {"path": "/in", "format": "json"}}}""") shouldBe "missing field 'output'"
    error[Route]("""{"route": {}}""") shouldBe "unknown field 'route': expected input, output, storage, save-mode"
  }

  it should "point inside lists" in {
    error[SearchQuery]("""{"bool-match-phrase": {"bool-filter": "must",
                         "fields": [{"field": "a", "value": "1"}, {"field": "b"}]}}""") shouldBe
      "bool-match-phrase.fields[1]: missing field 'value'"
  }

  "Kafka modes" should "decode with their options and offset" in {
    decoded[Input with Output]("""{"kafka": {"topic": "t", "mode": {"pure-kafka-consumer":
      {"brokers": "localhost:9092", "consumer-group": "g", "offset": "earliest"}}}}""") shouldBe
      Kafka("t", Some(PureKafkaConsumer("localhost:9092", "g", Earliest)))
    decoded[Input with Output]("""{"kafka": {"topic": "t"}}""") shouldBe Kafka("t", scala.None)
    error[KafkaMode](""""pure-kafka-producer"""") shouldBe
      """'pure-kafka-producer' needs options: write it as {"pure-kafka-producer": ...}"""
  }

  "A choice with a single option" should "take the option's value directly, or spelled out" in {
    decoded[KafkaMode]("""{"spark-kafka-plugin-producer": "localhost:9092"}""") shouldBe
      SparkKafkaPluginProducer("localhost:9092")
    decoded[KafkaMode]("""{"pure-kafka-producer": {"brokers": "localhost:9092"}}""") shouldBe
      PureKafkaProducer("localhost:9092")
    decoded[SearchQuery]("""{"multi-match": ["a", "b"]}""") shouldBe MultiMatchQuery(List("a", "b"))
    decoded[SearchQuery]("""{"query-string": "(a) OR (b)"}""") shouldBe QueryStringQuery("(a) OR (b)")
    decoded[SearchQuery]("""{"simple-string": "a | b"}""") shouldBe SimpleStringQuery("a | b")
    decoded[SearchQuery]("""{"exists": "email"}""") shouldBe ExistsQuery("email")
    decoded[SearchQuery]("""{"ids": ["1", "2"]}""") shouldBe IdsQuery(List("1", "2"))
    decoded[Query]("""{"topics-list": "localhost:9092"}""") shouldBe KafkaOps(TopicsList("localhost:9092"))
    decoded[Query]("""{"index-deletion": "persons"}""") shouldBe ElasticOps(IndexDeletion("persons"))
  }

  it should "explain a wrong value or a wrong option name" in {
    error[DataType]("""{"parquet": "gzip"}""") shouldBe "parquet: expected an object with the fields: compression"
    error[DataType]("""{"parquet": {"compression": "lzo"}}""") shouldBe
      "parquet.compression: unknown Parquet compression 'lzo': expected one of 'gzip', 'none', 'snappy'"
    error[SearchQuery]("""{"ids": "1"}""") shouldBe """ids: expected a list, got "1""""
    error[KafkaMode]("""{"pure-kafka-producer": {"broker": "b:9092"}}""") shouldBe
      "pure-kafka-producer: unknown field 'broker': expected brokers"
  }

  "Search queries" should "decode every kind" in {
    decoded[SearchQuery](""""match-all"""") shouldBe MatchAllQuery
    decoded[SearchQuery]("""{"terms": {"field": "f", "values": ["a", "b"]}}""") shouldBe
      TermsQuery(FieldValues("f", List("a", "b")))
    decoded[SearchQuery]("""{"prefix": {"field": "f", "value": "p"}}""") shouldBe PrefixQuery(Prefix("f", "p"))
    decoded[SearchQuery]("""{"range": {"field": "age", "range-type": "integer", "gte": 18}}""") shouldBe
      RangeQuery(RangeField(IntegerRange, "age", scala.None, Some("18")))
    decoded[SearchQuery]("""{"exists": {"field": "f"}}""") shouldBe ExistsQuery("f")
    decoded[SearchQuery]("""{"ids": {"values": ["1"]}}""") shouldBe IdsQuery(List("1"))
  }

  "Elasticsearch" should "default bulk-enabled to false" in {
    decoded[Input with Output]("""{"elasticsearch": {"index": "i", "search-query": "match-all"}}""") shouldBe
      Elasticsearch("i", bulkEnabled = false, Some(MatchAllQuery))
  }

  "Admin operations" should "decode, with a mapping given as an object or a string" in {
    decoded[Query]("""{"topic-creation": {"topic": "t", "brokers": "b:9092", "partitions": 3, "replication-factor": 1}}""") shouldBe
      KafkaOps(TopicCreation("t", "b:9092", 3, 1))
    decoded[Query]("""{"topics-list": {"brokers": "b:9092"}}""") shouldBe KafkaOps(TopicsList("b:9092"))
    decoded[Query]("""{"index-mapping": {"index": "i", "mapping": {"properties": {"a": {"type": "text"}}}}}""") shouldBe
      ElasticOps(IndexMapping("i", """{"properties":{"a":{"type":"text"}}}"""))
    decoded[Query]("""{"index-creation": {"index": "i", "mapping": "{\"properties\": {}}"}}""") shouldBe
      ElasticOps(IndexCreation("i", Some("""{"properties": {}}""")))
    decoded[Query]("""{"index-creation": {"index": "i"}}""") shouldBe ElasticOps(IndexCreation("i", scala.None))
  }

  "Responses" should "be plain JSON objects" in {
    (DataHighwaySuccess("in", "out"): DataHighwaySuccessResponse).asJson shouldBe
      Json.obj("input" -> Json.fromString("in"), "output" -> Json.fromString("out"))
    (DataHighwayKafkaTopicsListResponse(List("a"), "listed"): DataHighwaySuccessResponse).asJson shouldBe
      Json.obj("topics" -> Json.arr(Json.fromString("a")), "description" -> Json.fromString("listed"))
    (DataHighwayError("Failed", "why"): DataHighwayErrorResponse).asJson shouldBe
      Json.obj("error" -> Json.fromString("Failed"), "cause" -> Json.fromString("why"))
    (DataHighwayError("Failed", ""): DataHighwayErrorResponse).asJson shouldBe Json.obj("error" -> Json.fromString("Failed"))
  }

  // ------------------------------------------------ the documentation must stay valid

  "Every JSON example in README.md" should "be a valid request, input/output or search query" in {
    val lines = Source.fromFile("README.md").getLines().toVector
    val blocks = lines.indices.filter(i => lines(i).trim == "```json").map { start =>
      val end = lines.indexWhere(_.trim == "```", start + 1)
      val endpoint = lines.slice(math.max(0, start - 3), start).reverse.collectFirst {
        case l if l.contains("/conversion/route") => "route"
        case l if l.contains("/conversion/query") => "query"
      }
      (start + 1, endpoint, lines.slice(start + 1, end).mkString("\n"))
    }
    blocks.size should be > 60
    blocks.foreach {
      case (line, Some("route"), json) => withClue(s"README.md:$line ")(decoded[Route](json))
      case (line, Some(_), json)       => withClue(s"README.md:$line ")(decoded[Query](json))
      case (line, scala.None, json) =>
        val anyOf = List(decode[Route](json), decode[Input with Output](json), decode[SearchQuery](json))
        withClue(s"README.md:$line: ${anyOf.flatMap(_.left.toOption).mkString(" / ")}\n")(anyOf.exists(_.isRight) shouldBe true)
    }
  }

  "Every request in the Postman collection" should "be valid for its endpoint" in {
    val collection = parse(Source.fromFile("postman/data-highway.postman_collection.json").mkString).toOption.get
    def requests(json: Json): List[(String, String, String)] =
      json.asObject.toList.flatMap { obj =>
        val here = for {
          request <- obj("request").flatMap(_.asObject).toList
          url <- request("url").flatMap(_.hcursor.downField("raw").as[String].toOption).toList
          body <- request("body").flatMap(_.hcursor.downField("raw").as[String].toOption).toList
        } yield (obj("name").flatMap(_.asString).getOrElse("?"), url, body)
        here ++ obj.values.flatMap(v => v.asArray.toList.flatten.flatMap(requests) ++ requests(v))
      }
    val all = requests(collection).distinct
    all.size should be > 90
    all.foreach {
      case (name, url, body) if url.endsWith("/conversion/route") => withClue(s"$name ")(decoded[Route](body))
      case (name, url, body) if url.endsWith("/conversion/query") => withClue(s"$name ")(decoded[Query](body))
      case (name, url, _)                                          => fail(s"$name: unexpected url $url")
    }
  }
}
