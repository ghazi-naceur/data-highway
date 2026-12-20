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
  private val withGaps = "odd-gaps"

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
    indexDocuments(withGaps, List("1" -> """{"id":1.0,"email":"ada@x.org"}""", "2" -> """{"id":2.0}"""))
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

  /** The first three people: the rows a table or folder holds before a second route. */
  private val firstThree = from(IdsQuery(List("1", "2", "3")))

  private def localFiles(folder: String, extension: String): List[LocalFile] =
    if (new LocalFile(folder).exists) FileUtils.listFiles(new LocalFile(folder), Array(extension), true).asScala.toList else Nil

  /** What follows the part name in each file's name: the codec, if any, and the extension. */
  private def compressionSuffixes(folder: String, extension: String): Set[String] =
    localFiles(folder, extension).map(file => file.getName.dropWhile(_ != '.')).toSet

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

  it should "be copied to CSV files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(CSV(inferSchema = true, header = true, separator = ";"), output), Some(HDFS), Some(Overwrite))
    rows(spark.read.option("recursiveFileLookup", "true").option("header", "true").option("sep", ";").csv(output)) shouldBe peopleRows
  }

  it should "be copied to Avro files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(AVRO, output), Some(HDFS), Some(Overwrite))
    rows(readFiles("avro", output)) shouldBe peopleRows
  }

  it should "be copied to ORC files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(ORC(Some(Snappy)), output), Some(HDFS), Some(Overwrite))
    rows(readFiles("orc", output)) shouldBe peopleRows
  }

  it should "be copied to XML files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(XML("people", "person"), output), Some(HDFS), Some(Overwrite))
    rows(spark.read.option("recursiveFileLookup", "true").format("xml").option("rowTag", "person").load(output)) shouldBe peopleRows
  }

  it should "be copied to XLSX files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(XLSX, output), Some(HDFS), Some(Overwrite))
    val workbooks = hdfsChildren(s"$output/$source").map(name => s"$output/$source/$name")
    workbooks should not be empty
    rows(workbooks.map(file => run(routeFrames.load(XLSX, file)).toOption.get).reduce(_ unionByName _)) shouldBe peopleRows
  }

  for (
    (compression, suffix) <-
      List(Some(Gzip) -> ".gz.parquet", Some(Snappy) -> ".snappy.parquet", Some(None) -> ".parquet", scala.None -> ".parquet")
  )
    it should s"be copied to Parquet files with compression ${compression.fold("not set")(_.value)}" in {
      val output = s"${localFolder()}/people"
      copyTo(File(PARQUET(compression), output), Some(Local), Some(Overwrite))
      compressionSuffixes(output, "parquet") shouldBe Set(suffix)
      rows(readFiles("parquet", output)) shouldBe peopleRows
    }

  for (
    (compression, suffix) <-
      List(Some(Zlib) -> ".zlib.orc", Some(Snappy) -> ".snappy.orc", Some(Lzo) -> ".lzo.orc", Some(None) -> ".orc", scala.None -> ".orc")
  )
    it should s"be copied to ORC files with compression ${compression.fold("not set")(_.value)}" in {
      val output = s"${localFolder()}/people"
      copyTo(File(ORC(compression), output), Some(Local), Some(Overwrite))
      compressionSuffixes(output, "orc") shouldBe Set(suffix)
      rows(readFiles("orc", output)) shouldBe peopleRows
    }

  it should "replace existing files with Overwrite" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Local), Some(Overwrite))
    copyTo(File(JSON, output), Some(Local), Some(Overwrite), firstThree)
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
  }

  it should "follow each save mode on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(JSON, output), Some(HDFS), Some(Overwrite))
    copyTo(File(JSON, output), Some(HDFS), Some(Overwrite), firstThree)
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    copyTo(File(JSON, output), Some(HDFS), Some(Ignore))
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    route(Route(everyone, File(JSON, output), Some(HDFS), Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    copyTo(File(JSON, output), Some(HDFS), Some(Append), firstThree)
    rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3).flatMap(row => List(row, row))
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

  it should "be copied to an empty Cassandra table with ErrorIfExists" in {
    createPeopleTable("people_elastic_error_empty")
    copyTo(Cassandra(Servers.keyspace, "people_elastic_error_empty"), scala.None, Some(ErrorIfExists))
    rows(cassandraTable("people_elastic_error_empty")) shouldBe peopleRows
  }

  it should "not be copied to a Cassandra table that has rows, with ErrorIfExists" in {
    createPeopleTable("people_elastic_error_full")
    val table = Cassandra(Servers.keyspace, "people_elastic_error_full")
    copyTo(table, scala.None, Some(Append), firstThree)
    route(Route(everyone, table, scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_elastic_error_full")) shouldBe peopleWith(1, 2, 3)
  }

  it should "leave a Cassandra table that has rows as it is, with Ignore" in {
    createPeopleTable("people_elastic_ignore_full")
    val table = Cassandra(Servers.keyspace, "people_elastic_ignore_full")
    copyTo(table, scala.None, Some(Append), firstThree)
    copyTo(table, scala.None, Some(Ignore))
    rows(cassandraTable("people_elastic_ignore_full")) shouldBe peopleWith(1, 2, 3)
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

  it should "replace a PostgreSQL table's rows with Overwrite" in {
    copyTo(Postgres("postgres", "people_elastic_replaced"), scala.None, Some(Overwrite))
    copyTo(Postgres("postgres", "people_elastic_replaced"), scala.None, Some(Overwrite), firstThree)
    rows(postgresTable("people_elastic_replaced")) shouldBe peopleWith(1, 2, 3)
  }

  it should "leave an existing PostgreSQL table as it is, with Ignore" in {
    copyTo(Postgres("postgres", "people_elastic_ignored"), scala.None, Some(Overwrite), firstThree)
    copyTo(Postgres("postgres", "people_elastic_ignored"), scala.None, Some(Ignore))
    rows(postgresTable("people_elastic_ignored")) shouldBe peopleWith(1, 2, 3)
  }

  it should "be copied to a new PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres("postgres", "people_elastic_error_new"), scala.None, Some(ErrorIfExists))
    rows(postgresTable("people_elastic_error_new")) shouldBe peopleRows
  }

  it should "not be copied to a PostgreSQL database that doesn't exist" in {
    refused(Route(everyone, Postgres("no_such_database", "people"), scala.None, Some(Append))) should include("no_such_database")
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

  it should "be added to the documents another index already has" in {
    for ((bulk, index) <- List(false -> "people-from-elastic-added-one-by-one", true -> "people-from-elastic-added-bulk")) {
      copyTo(Elasticsearch(index, bulkEnabled = bulk, scala.None), scala.None, scala.None, firstThree)
      copyTo(Elasticsearch(index, bulkEnabled = bulk, scala.None), scala.None, scala.None, from(IdsQuery(List("4", "5"))))
      rowsOfJson(elasticDocuments(index)) shouldBe peopleWith(1, 2, 3, 4, 5)
    }
  }

  it should "send only the selected documents to a database, another index and Kafka" in {
    val females = from(MatchQuery(Field("gender", "Female")))
    copyTo(Postgres("postgres", "females_from_elastic"), scala.None, Some(Overwrite), females)
    rows(postgresTable("females_from_elastic")) shouldBe peopleWith(2, 3, 6)
    copyTo(Elasticsearch("females-from-elastic", bulkEnabled = true, scala.None), scala.None, scala.None, females)
    rowsOfJson(elasticDocuments("females-from-elastic")) shouldBe peopleWith(2, 3, 6)
    createTopic("females-from-elastic")
    copyTo(Kafka("females-from-elastic", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None, females)
    // Waits for one more than expected, so an extra message would show.
    rowsOfJson(consume("females-from-elastic", 4, seconds = 10)) shouldBe peopleWith(2, 3, 6)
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

  // The other kinds of query. Dynamic mapping gives each text field a `keyword` sub-field, which holds the exact value.
  for (
    (name, query, selected) <- List[(String, SearchQuery, List[Int])](
      ("term", TermQuery(Field("gender.keyword", "Female")), List(2, 3, 6)),
      ("terms", TermsQuery(FieldValues("first_name.keyword", List("Cass", "Dom"))), List(1, 8)),
      ("common terms", CommonTermsQuery(Field("last_name", "Roux")), List(1)),
      ("simple string", SimpleStringQuery("Cass | Dom"), List(1, 8)),
      ("more-like-this", MoreLikeThisQuery(LikeFields(List("gender"), List("Male"))), List(1, 4, 5, 7, 8, 9, 10)),
      ("wildcard", WildcardQuery(Field("email.keyword", "*@wired.com")), List(5)),
      ("regex", RegexQuery(Field("first_name.keyword", "[A-C].*")), List(1, 4, 7, 9)),
      ("fuzzy", FuzzyQuery(Field("first_name", "casz")), List(1)),
      ("must bool", BoolMatchPhraseQuery(Must, List(Field("gender", "Female"), Field("first_name", "Tabbitha"))), List(2)),
      ("should bool", BoolMatchPhraseQuery(Should, List(Field("first_name", "Cass"), Field("first_name", "Dom"))), List(1, 8)),
      ("float range", RangeQuery(RangeField(FloatRange, "id", lte = Some("2.5"), gte = Some("1.5"))), List(2))
    )
  )
    it should s"copy the documents a $name query selects" in {
      selectedBy(query) shouldBe selected.map(_.toDouble)
    }

  it should "copy the documents an exists query selects" in {
    selectedBy(ExistsQuery("email"), withGaps) shouldBe List(1.0)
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

  // Pending until fixed: the same failure on the missing folder, for the outputs that take no files (P1-1).
  for (
    (name, output, saveMode) <- List[(String, Output, Option[Consistency])](
      ("another index", Elasticsearch("nobody-from-elastic", bulkEnabled = true, scala.None), scala.None),
      ("PostgreSQL", Postgres("postgres", "nobody_from_elastic"), Some(Overwrite))
    )
  )
    it should s"succeed and send nothing to $name when the query selects no document" in {
      pendingUntilFixed {
        copyTo(output, scala.None, saveMode, from(TermQuery(Field("first_name", "nobody"))))
      }
    }

  it should "succeed and send nothing to Kafka when the query selects no document" in {
    createTopic("nobody-from-elastic")
    pendingUntilFixed {
      val output = Kafka("nobody-from-elastic", Some(PureKafkaProducer(Servers.brokers)))
      copyTo(output, scala.None, scala.None, from(TermQuery(Field("first_name", "nobody"))))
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

  // Pending until fixed: the same for another index and a database (ENHANCEMENTS_PLAN, P1-3).
  for (
    (name, output, saveMode) <- List[(String, Output, Option[Consistency])](
      ("another index", Elasticsearch("people-from-elastic-temporary", bulkEnabled = true, scala.None), scala.None),
      ("PostgreSQL", Postgres("postgres", "people_elastic_temporary"), Some(Overwrite))
    )
  )
    it should s"leave no temporary files behind after a route to $name" in {
      pendingUntilFixed {
        val before = temporaryRuns
        copyTo(output, scala.None, saveMode)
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

  // Pending until fixed: the same for Kafka and a database (ENHANCEMENTS_PLAN, P1-1).
  for ((name, saveMode) <- List[(String, Option[Consistency])]("Kafka" -> scala.None, "PostgreSQL" -> Some(Overwrite)))
    it should s"be copied to $name with HDFS storage, leaving no local folder named after HDFS" in {
      createTopic(s"people-elastic-hdfs-storage-$name")
      val output =
        if (name == "Kafka") Kafka(s"people-elastic-hdfs-storage-$name", Some(PureKafkaProducer(Servers.brokers)))
        else Postgres("postgres", "people_elastic_hdfs_storage")
      pendingUntilFixed {
        val stray = new LocalFile("hdfs:")
        FileUtils.deleteQuietly(stray)
        try {
          copyTo(output, Some(HDFS), saveMode)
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

  it should "not be copied to Cassandra without a save mode, and say one is needed" in {
    refused(Route(everyone, Cassandra(Servers.keyspace, "people_elastic_no_mode"), scala.None, scala.None)) should include("must be set")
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

  it should "not be published to Kafka with a streaming producer mode" in {
    createTopic("people-elastic-streaming-mode")
    for (
      mode <- List(
        PureKafkaStreamsProducer(Servers.brokers, "from-elastic", Earliest),
        SparkKafkaPluginStreamsProducer(Servers.brokers, Earliest)
      )
    ) refused(Route(everyone, Kafka("people-elastic-streaming-mode", Some(mode)), scala.None, scala.None)) should include("not supported")
    consume("people-elastic-streaming-mode", 1, seconds = 5) shouldBe empty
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

  it should "not be sent to a database, another index or Kafka without a search query" in {
    val noQuery = Elasticsearch(source, bulkEnabled = false, scala.None)
    createTopic("people-elastic-no-query")
    for (
      (output, saveMode) <- List[(Output, Option[Consistency])](
        Postgres("postgres", "people_elastic_no_query") -> Some(Overwrite),
        Cassandra(Servers.keyspace, "people_elastic_no_query") -> Some(Append),
        Elasticsearch("people-elastic-no-query", bulkEnabled = true, scala.None) -> scala.None,
        Kafka("people-elastic-no-query", Some(PureKafkaProducer(Servers.brokers))) -> scala.None
      )
    ) refused(Route(noQuery, output, scala.None, saveMode)) should include("'SearchQuery' property must be set")
    elasticDocuments("people-elastic-no-query") shouldBe empty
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
