package gn.oss.data.highway.integration

import java.io.File as LocalFile

import scala.jdk.CollectionConverters.*

import com.sksamuel.elastic4s.ElasticDsl.*
import com.sksamuel.elastic4s.requests.common.RefreshPolicy
import gn.oss.data.highway.models.*
import io.circe.Json
import io.circe.parser.parse
import org.apache.commons.io.FileUtils
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Every route that starts from an Elasticsearch index, run through the application's `Dispatcher` against real
  * servers in Docker ([[Servers]]): to files on the local file system or on HDFS, Cassandra, PostgreSQL, another
  * index and Kafka, with each save mode, with the search queries that pick the documents, and the routes that must
  * be refused.
  *
  * The source index holds the ten people of the test datasets, each with its id as document id. A route that
  * succeeds must deliver every selected document whole, and leave the source index as it was.
  */
class ElasticRoutesSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  private val source = "people-source"
  private val many = "people-many"
  private val withNull = "odd-null"
  private val withTypes = "odd-types"

  /** A document with numbers, a boolean, a nested object and an array. */
  private val typedDocument =
    """{"id":1.0,"name":"Ada","score":1.5,"active":true,"address":{"city":"Paris","zip":"75001"},"tags":["a","b"]}"""
  private val nullDocument = """{"id":1.0,"name":"Ada","nickname":null}"""

  private def indexDocuments(index: String, documents: List[(String, String)]): Unit =
    Servers.esClient
      .execute(bulk(documents.map((id, document) => indexInto(index).id(id).doc(document))).refresh(RefreshPolicy.Immediate))
      .await
      .result
      .errors shouldBe false

  override def beforeAll(): Unit = {
    super.beforeAll()
    val people = peopleFrame.toJSON.collect().toList
    indexDocuments(source, people.map(document => idOf(document) -> document))
    indexDocuments(many, (1 to 25).toList.map(n => n.toString -> s"""{"id":$n.0,"first_name":"Person$n"}"""))
    indexDocuments(withNull, List("1" -> nullDocument))
    indexDocuments(withTypes, List("1" -> typedDocument))
  }

  private def idOf(document: String): String = parse(document).flatMap(_.hcursor.get[Double]("id")).toOption.get.toInt.toString

  private def from(query: SearchQuery, index: String = source) = Elasticsearch(index, bulkEnabled = false, Some(query))
  private val everyone = from(MatchAllQuery)

  /** Runs the route from the source index; it must succeed and leave the source index as it was. */
  private def copyTo(output: Output, storage: Option[Storage], saveMode: Option[Consistency], input: Elasticsearch = everyone): Unit = {
    route(Route(input, output, storage, saveMode)) shouldBe a[Right[?, ?]]
    rowsOfJson(elasticDocuments(source)) shouldBe peopleRows
  }

  private def postgresTable(table: String) = run(routeFrames.load(PostgresDB("postgres", table), "")).toOption.get

  /** The people whose ids are given, as [[rows]]. */
  private def peopleWith(ids: Int*): List[List[String]] = peopleRows.filter(row => ids.contains(row.head.toDouble.toInt))

  /** The ids of the documents a query copies to JSON files. */
  private def selectedBy(query: SearchQuery, index: String = source): List[Double] = {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite), from(query, index))
    if (new LocalFile(output).exists) ids(readFiles("json", output)) else Nil
  }

  private def localFiles(folder: String, extension: String): List[LocalFile] =
    if (new LocalFile(folder).exists) FileUtils.listFiles(new LocalFile(folder), Array(extension), true).asScala.toList else Nil

  "An Elasticsearch index" should "start with the ten people" in {
    rowsOfJson(elasticDocuments(source)) shouldBe peopleRows
  }

  // Files ---------------------------------------------------------------------------------------------------------------

  it should "be copied to JSON files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite))
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "be copied to CSV files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(CSV(inferSchema = true, header = true, separator = ";"), output), Some(Local), Some(Overwrite))
    rows(spark.read.option("recursiveFileLookup", "true").option("header", "true").option("sep", ";").csv(output)) shouldBe peopleRows
  }

  it should "be copied to Parquet files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(PARQUET(Some(Snappy)), output), Some(Local), Some(Overwrite))
    rows(readFiles("parquet", output)) shouldBe peopleRows
  }

  it should "be copied to Avro files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(AVRO, output), Some(Local), Some(Overwrite))
    rows(readFiles("avro", output)) shouldBe peopleRows
  }

  it should "be copied to ORC files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(ORC(Some(Snappy)), output), Some(Local), Some(Overwrite))
    rows(readFiles("orc", output)) shouldBe peopleRows
  }

  it should "be copied to XML files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(XML("people", "person"), output), Some(Local), Some(Overwrite))
    rows(spark.read.option("recursiveFileLookup", "true").format("xml").option("rowTag", "person").load(output)) shouldBe peopleRows
  }

  it should "be copied to XLSX files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(XLSX, output), Some(Local), Some(Overwrite))
    val workbooks = localFiles(output, "xlsx")
    workbooks should not be empty
    rows(workbooks.map(file => run(routeFrames.load(XLSX, file.getPath)).toOption.get).reduce(_ unionByName _)) shouldBe peopleRows
  }

  it should "be copied to JSON files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(JSON, output), Some(HDFS), Some(Overwrite))
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "be copied to Parquet files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(PARQUET(Some(Snappy)), output), Some(HDFS), Some(Overwrite))
    rows(readFiles("parquet", output)) shouldBe peopleRows
  }

  it should "be added to existing files with Append" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite))
    copyTo(File(JSON, output), Some(Local), Some(Append))
    rows(readFiles("json", output)) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "not be copied over existing files with ErrorIfExists" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite))
    route(Route(everyone, File(JSON, output), Some(Local), Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "leave existing files as they are with Ignore" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite), from(IdsQuery(List("1", "2", "3"))))
    copyTo(File(JSON, output), Some(Local), Some(Ignore))
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
  }

  // Databases -----------------------------------------------------------------------------------------------------------

  it should "be copied to a Cassandra table" in {
    createPeopleTable("people_from_elastic")
    copyTo(Cassandra(Servers.keyspace, "people_from_elastic"), scala.None, Some(Append))
    rows(cassandraTable("people_from_elastic")) shouldBe peopleRows
  }

  it should "not be copied over a Cassandra table with Overwrite, which Cassandra can't do" in {
    createPeopleTable("people_elastic_kept")
    route(Route(everyone, Cassandra(Servers.keyspace, "people_elastic_kept"), scala.None, Some(Overwrite))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_elastic_kept")) shouldBe empty
  }

  it should "not be copied to a Cassandra table that doesn't exist" in {
    refused(Route(everyone, Cassandra(Servers.keyspace, "no_such_table"), scala.None, Some(Append)))
  }

  it should "be copied to a PostgreSQL table" in {
    copyTo(Postgres("postgres", "people_from_elastic"), scala.None, Some(Overwrite))
    rows(postgresTable("people_from_elastic")) shouldBe peopleRows
  }

  it should "be added to a PostgreSQL table with Append" in {
    copyTo(Postgres("postgres", "people_elastic_appended"), scala.None, Some(Overwrite))
    copyTo(Postgres("postgres", "people_elastic_appended"), scala.None, Some(Append))
    rows(postgresTable("people_elastic_appended")) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "not be copied to an existing PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres("postgres", "people_elastic_existing"), scala.None, Some(Overwrite))
    route(Route(everyone, Postgres("postgres", "people_elastic_existing"), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(postgresTable("people_elastic_existing")) shouldBe peopleRows
  }

  // Elasticsearch and Kafka: no save mode ------------------------------------------------------------------------------

  it should "be copied to another index, one document at a time" in {
    copyTo(Elasticsearch("people-from-elastic-one-by-one", bulkEnabled = false, scala.None), scala.None, scala.None)
    rowsOfJson(elasticDocuments("people-from-elastic-one-by-one")) shouldBe peopleRows
  }

  it should "be copied to another index, in bulk" in {
    copyTo(Elasticsearch("people-from-elastic-bulk", bulkEnabled = true, scala.None), scala.None, scala.None)
    rowsOfJson(elasticDocuments("people-from-elastic-bulk")) shouldBe peopleRows
  }

  it should "be published to Kafka with a Kafka producer" in {
    createTopic("people-from-elastic-producer")
    copyTo(Kafka("people-from-elastic-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)
    rowsOfJson(consume("people-from-elastic-producer", 10)) shouldBe peopleRows
  }

  it should "be published to Kafka with Spark's Kafka writer" in {
    createTopic("people-from-elastic-spark")
    copyTo(Kafka("people-from-elastic-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None, scala.None)
    rowsOfJson(consume("people-from-elastic-spark", 10)) shouldBe peopleRows
  }

  // Search queries: which documents are copied --------------------------------------------------------------------------

  it should "copy the documents a match query selects" in {
    selectedBy(MatchQuery(Field("gender", "Female"))) shouldBe List(2.0, 3.0, 6.0)
  }

  it should "copy the documents an ids query selects" in {
    selectedBy(IdsQuery(List("1", "3"))) shouldBe List(1.0, 3.0)
  }

  it should "copy the documents a range query selects" in {
    selectedBy(RangeQuery(RangeField(IntegerRange, "id", lte = Some("4"), gte = Some("2")))) shouldBe List(2.0, 3.0, 4.0)
  }

  it should "copy the documents a prefix query selects" in {
    selectedBy(PrefixQuery(Prefix("first_name", "pat"))) shouldBe List(3.0)
  }

  it should "copy the documents a query string selects" in {
    selectedBy(QueryStringQuery("gender:Female AND first_name:Marquita")) shouldBe List(6.0)
  }

  it should "copy the documents a must-not bool query leaves" in {
    selectedBy(BoolMatchPhraseQuery(MustNot, List(Field("gender", "Female")))) shouldBe List(1.0, 4.0, 5.0, 7.0, 8.0, 9.0, 10.0)
  }

  it should "copy the documents a multi-match query selects" in {
    selectedBy(MultiMatchQuery(List("Cass", "Tabbitha"))) shouldBe List(1.0, 2.0)
  }

  // Pending until fixed: a multi-match query runs one search per value and keeps every hit, so a document matching
  // two values is copied twice (ENHANCEMENTS_PLAN, P1-1).
  it should "copy a document matching several values of a multi-match query once" in {
    pendingUntilFixed {
      selectedBy(MultiMatchQuery(List("Cass", "Roux"))) shouldBe List(1.0)
    }
  }

  it should "copy every document of an index bigger than one search page" in {
    selectedBy(MatchAllQuery, many) shouldBe (1 to 25).map(_.toDouble).toList
  }

  // Pending until fixed: with no hits no temporary folder is written, and the route then fails on the missing
  // folder instead of writing nothing (ENHANCEMENTS_PLAN, P1-1).
  it should "succeed and write nothing when the query selects no document" in {
    pendingUntilFixed {
      val output = s"${localFolder()}/people"
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), from(TermQuery(Field("first_name", "nobody"))))
      localFiles(output, "json").flatMap(file => FileUtils.readLines(file, "UTF-8").asScala).filter(_.nonEmpty) shouldBe empty
    }
  }

  // Documents are copied as they are --------------------------------------------------------------------------------------

  /** The one document of an index, published to a new topic and read back. */
  private def throughKafka(index: String): Json = {
    val topic = s"$index-${java.util.UUID.randomUUID()}"
    createTopic(topic)
    route(Route(from(MatchAllQuery, index), Kafka(topic, Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
      a[Right[?, ?]]
    val messages = consume(topic, 1)
    messages should have size 1
    parse(messages.head).toOption.get
  }

  // Pending until fixed: ElasticExtractor writes each value with `toString`, so numbers and booleans become text, and
  // nested objects and arrays become Scala's `Map(...)` and `List(...)` (ENHANCEMENTS_PLAN, P1-2).
  it should "keep numbers, booleans, nested objects and arrays as they are" in {
    pendingUntilFixed {
      throughKafka(withTypes) shouldBe parse(typedDocument).toOption.get
    }
  }

  // Pending until fixed: `toString` on a null value throws, so a document with a null field fails the whole route
  // (ENHANCEMENTS_PLAN, P1-2).
  it should "keep null values" in {
    pendingUntilFixed {
      throughKafka(withNull) shouldBe parse(nullDocument).toOption.get
    }
  }

  // Temporary files -------------------------------------------------------------------------------------------------------

  private def temporaryRuns: Set[String] =
    Option(new LocalFile(s"${config.app.tmpWorkDir}/elasticsearch-extractor").listFiles).toList.flatten.map(_.getName).toSet

  it should "leave no temporary files behind after a route to files" in {
    val before = temporaryRuns
    copyTo(File(JSON, s"${localFolder()}/people"), Some(Local), Some(Overwrite))
    (temporaryRuns -- before) shouldBe empty
  }

  // Pending until fixed: the temporary folder is only deleted when the route names a storage, which routes to
  // Elasticsearch, Kafka and databases don't need (ENHANCEMENTS_PLAN, P1-3).
  it should "leave no temporary files behind after a route to Kafka" in {
    pendingUntilFixed {
      createTopic("people-from-elastic-temporary")
      val before = temporaryRuns
      copyTo(Kafka("people-from-elastic-temporary", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)
      (temporaryRuns -- before) shouldBe empty
    }
  }

  // Pending until fixed: with HDFS storage, the routes to Elasticsearch, Kafka and databases write their temporary
  // files locally at the `hdfs://` path (a folder named `hdfs:` in the working folder), then fail reading it back with
  // "Incomplete HDFS URI, no host" (ENHANCEMENTS_PLAN, P1-1).
  it should "be copied to another index with HDFS storage, leaving no local folder named after HDFS" in {
    pendingUntilFixed {
      val stray = new LocalFile("hdfs:")
      FileUtils.deleteQuietly(stray)
      try {
        copyTo(Elasticsearch("people-from-elastic-hdfs-storage", bulkEnabled = true, scala.None), Some(HDFS), scala.None)
        stray.exists shouldBe false
      } finally FileUtils.deleteQuietly(stray)
    }
  }

  // Routes that must be refused -------------------------------------------------------------------------------------------

  it should "not be copied to files without a storage" in {
    val output = s"${localFolder()}/people"
    refused(Route(everyone, File(JSON, output), scala.None, Some(Overwrite))) should include("'Storage' property must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied to files without a save mode, and say one is needed" in {
    val output = s"${localFolder()}/people"
    refused(Route(everyone, File(JSON, output), Some(Local), scala.None)) should include("must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied to a database without a save mode, and say one is needed" in {
    refused(Route(everyone, Postgres("postgres", "people_elastic_no_mode"), scala.None, scala.None)) should include("must be set")
  }

  it should "not be copied to another index with a save mode, and say none is allowed" in {
    refused(Route(everyone, Elasticsearch("people-elastic-save-mode", bulkEnabled = true, scala.None), scala.None, Some(Overwrite))) should
      include("must not be set")
    elasticDocuments("people-elastic-save-mode") shouldBe empty
  }

  it should "not be published to Kafka with a save mode, and say none is allowed" in {
    createTopic("people-elastic-save-mode")
    refused(Route(everyone, Kafka("people-elastic-save-mode", Some(PureKafkaProducer(Servers.brokers))), scala.None, Some(Append))) should
      include("must not be set")
    consume("people-elastic-save-mode", 1, seconds = 5) shouldBe empty
  }

  it should "not be published to a Kafka topic that doesn't exist" in {
    refused(Route(everyone, Kafka("no-such-topic-from-elastic", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None))
    topicExists("no-such-topic-from-elastic") shouldBe false
  }

  it should "not be published to Kafka without a producer mode" in {
    createTopic("people-elastic-no-mode")
    refused(Route(everyone, Kafka("people-elastic-no-mode", scala.None), scala.None, scala.None)) should include("needs a Kafka producer mode")
  }

  it should "not be published to Kafka with a consumer mode" in {
    createTopic("people-elastic-consumer-mode")
    refused(
      Route(everyone, Kafka("people-elastic-consumer-mode", Some(SparkKafkaPluginConsumer(Servers.brokers, Earliest))), scala.None, scala.None)
    ) should include("not supported")
    consume("people-elastic-consumer-mode", 1, seconds = 5) shouldBe empty
  }

  it should "not be copied to an index Elasticsearch rejects, one document at a time" in {
    refused(Route(everyone, Elasticsearch("Rejected-Uppercase", bulkEnabled = false, scala.None), scala.None, scala.None))
  }

  // Pending until fixed: a bulk request's per-document errors are not checked (ENHANCEMENTS_PLAN, P1-1).
  it should "not be copied to an index Elasticsearch rejects, in bulk" in {
    pendingUntilFixed {
      refused(Route(everyone, Elasticsearch("Rejected-Uppercase-Bulk", bulkEnabled = true, scala.None), scala.None, scala.None))
    }
  }

  it should "not be copied without a search query, and say one is needed" in {
    val output = s"${localFolder()}/people"
    refused(Route(Elasticsearch(source, bulkEnabled = false, scala.None), File(JSON, output), Some(Local), Some(Overwrite))) should
      include("'SearchQuery' property must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied with a query Elasticsearch can't parse" in {
    val output = s"${localFolder()}/people"
    refused(Route(from(QueryStringQuery("first_name:(")), File(JSON, output), Some(Local), Some(Overwrite)))
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied with a range bound that isn't a number" in {
    val output = s"${localFolder()}/people"
    refused(Route(from(RangeQuery(RangeField(IntegerRange, "id", lte = Some("abc"), gte = scala.None))), File(JSON, output), Some(Local), Some(Overwrite))) should
      include("abc")
    new LocalFile(output).exists shouldBe false
  }

  "An Elasticsearch index that doesn't exist" should "not be copied, and nothing should be written" in {
    val output = s"${localFolder()}/people"
    refused(Route(from(MatchAllQuery, "no-such-index"), File(JSON, output), Some(Local), Some(Overwrite)))
    new LocalFile(output).exists shouldBe false
  }
}
