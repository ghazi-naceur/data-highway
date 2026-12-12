package gn.oss.data.highway.integration

import java.io.File as LocalFile

import gn.oss.data.highway.models.*
import gn.oss.data.highway.utils.CassandraStore
import org.apache.spark.sql.SaveMode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Every route that starts from a Cassandra table, run through the application's `Dispatcher` against real servers
  * in Docker ([[Servers]]): to files on the local file system or on HDFS, another Cassandra table, PostgreSQL,
  * Elasticsearch and Kafka, with each save mode, and the routes that must be refused.
  *
  * The routes copy the same source table (the ten people of the test datasets). A route that succeeds must deliver
  * every row whole and leave the source table as it was.
  */
class CassandraRoutesSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  private val source = "people_source"
  private val emptySource = "people_empty"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createPeopleTable(source)
    CassandraStore.save(peopleFrame, Servers.cassandraConf, Servers.keyspace, source, SaveMode.Append)
    createPeopleTable(emptySource)
  }

  private val input = Cassandra(Servers.keyspace, source)

  /** Runs the route from the source table; it must succeed and leave the source table as it was. */
  private def copyTo(output: Output, saveMode: Option[Consistency]): Unit = {
    route(Route(input, output, scala.None, saveMode)) shouldBe a[Right[?, ?]]
    rows(cassandraTable(source)) shouldBe peopleRows
  }

  /** Runs a route that must be refused, and gives the error's message. */
  private def refused(route: Route): String =
    this.route(route) match {
      case Left(error)     => error.getMessage
      case Right(response) => fail(s"Expected the route to be refused, but it answered $response")
    }

  private def postgresTable(table: String) = run(routeFrames.load(PostgresDB("postgres", table), "")).toOption.get

  /** The first `n` people, in a new Cassandra table. */
  private def tableWithPeople(table: String, n: Int): Unit = {
    createPeopleTable(table)
    CassandraStore.save(peopleFrame.orderBy("id").limit(n), Servers.cassandraConf, Servers.keyspace, table, SaveMode.Append)
  }

  "A Cassandra table" should "start with the ten people" in {
    rows(cassandraTable(source)) shouldBe peopleRows
  }

  // Files: the output path says where, a local path or an hdfs:// URI (the route's storage isn't used) ---------------

  it should "be copied to JSON files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Overwrite))
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "be copied to CSV files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(CSV(inferSchema = true, header = true, separator = ";"), output), Some(Overwrite))
    rows(spark.read.option("header", "true").option("sep", ";").csv(output)) shouldBe peopleRows
  }

  it should "be copied to ORC files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(ORC(Some(Snappy)), output), Some(Overwrite))
    rows(readFiles("orc", output)) shouldBe peopleRows
  }

  it should "be copied to XML files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(XML("people", "person"), output), Some(Overwrite))
    rows(spark.read.format("xml").option("rowTag", "person").load(output)) shouldBe peopleRows
  }

  it should "be copied to an XLSX file on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(XLSX, output), Some(Overwrite))
    val workbooks = Option(new LocalFile(output).listFiles).toList.flatten.filter(_.getName.endsWith(".xlsx"))
    workbooks should have size 1
    rows(run(routeFrames.load(XLSX, workbooks.head.getPath)).toOption.get) shouldBe peopleRows
  }

  it should "be copied to Parquet files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(PARQUET(Some(Snappy)), output), Some(Overwrite))
    rows(readFiles("parquet", output)) shouldBe peopleRows
  }

  it should "be copied to Avro files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(AVRO, output), Some(Overwrite))
    rows(readFiles("avro", output)) shouldBe peopleRows
  }

  it should "be added to existing files with Append" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Overwrite))
    copyTo(File(JSON, output), Some(Append))
    rows(readFiles("json", output)) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "not be copied over existing files with ErrorIfExists" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Overwrite))
    route(Route(input, File(JSON, output), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "leave existing files as they are with Ignore" in {
    val output = s"${localFolder()}/people"
    tableWithPeople("people_first_three", 3)
    route(Route(Cassandra(Servers.keyspace, "people_first_three"), File(JSON, output), scala.None, Some(Overwrite))) shouldBe
      a[Right[?, ?]]
    copyTo(File(JSON, output), Some(Ignore)) // the ten people: not written, the folder exists
    rows(readFiles("json", output)) shouldBe peopleRows.take(3)
  }

  // Databases ---------------------------------------------------------------------------------------------------------

  it should "be copied to another Cassandra table" in {
    createPeopleTable("people_copy")
    copyTo(Cassandra(Servers.keyspace, "people_copy"), Some(Append))
    rows(cassandraTable("people_copy")) shouldBe peopleRows
  }

  it should "not be copied over another Cassandra table with Overwrite, which Cassandra can't do" in {
    createPeopleTable("people_kept")
    route(Route(input, Cassandra(Servers.keyspace, "people_kept"), scala.None, Some(Overwrite))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_kept")) shouldBe empty
  }

  it should "be copied to an empty Cassandra table with ErrorIfExists" in {
    createPeopleTable("people_error_empty")
    copyTo(Cassandra(Servers.keyspace, "people_error_empty"), Some(ErrorIfExists))
    rows(cassandraTable("people_error_empty")) shouldBe peopleRows
  }

  it should "not be copied to a Cassandra table that has rows, with ErrorIfExists" in {
    tableWithPeople("people_error_full", 3)
    route(Route(input, Cassandra(Servers.keyspace, "people_error_full"), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_error_full")) shouldBe peopleRows.take(3)
  }

  it should "leave a Cassandra table that has rows as it is, with Ignore" in {
    tableWithPeople("people_ignore_full", 3)
    copyTo(Cassandra(Servers.keyspace, "people_ignore_full"), Some(Ignore))
    rows(cassandraTable("people_ignore_full")) shouldBe peopleRows.take(3)
  }

  it should "be copied to a PostgreSQL table" in {
    copyTo(Postgres("postgres", "people_from_cassandra"), Some(Overwrite))
    rows(postgresTable("people_from_cassandra")) shouldBe peopleRows
  }

  it should "be added to a PostgreSQL table with Append" in {
    copyTo(Postgres("postgres", "people_appended"), Some(Overwrite))
    copyTo(Postgres("postgres", "people_appended"), Some(Append))
    rows(postgresTable("people_appended")) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "not be copied to an existing PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres("postgres", "people_existing"), Some(Overwrite))
    route(Route(input, Postgres("postgres", "people_existing"), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(postgresTable("people_existing")) shouldBe peopleRows
  }

  // Elasticsearch and Kafka: no save mode; the table goes through temporary JSON files -------------------------------

  it should "be indexed into Elasticsearch, one document at a time" in {
    copyTo(Elasticsearch("people-from-cassandra-one-by-one", bulkEnabled = false, scala.None), scala.None)
    rowsOfJson(elasticDocuments("people-from-cassandra-one-by-one")) shouldBe peopleRows
  }

  it should "be indexed into Elasticsearch, in bulk" in {
    copyTo(Elasticsearch("people-from-cassandra-bulk", bulkEnabled = true, scala.None), scala.None)
    rowsOfJson(elasticDocuments("people-from-cassandra-bulk")) shouldBe peopleRows
  }

  it should "be published to Kafka with a Kafka producer" in {
    createTopic("people-from-cassandra-producer")
    copyTo(Kafka("people-from-cassandra-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None)
    rowsOfJson(consume("people-from-cassandra-producer", 10)) shouldBe peopleRows
  }

  it should "be published to Kafka with Spark's Kafka writer" in {
    createTopic("people-from-cassandra-spark")
    copyTo(Kafka("people-from-cassandra-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None)
    rowsOfJson(consume("people-from-cassandra-spark", 10)) shouldBe peopleRows
  }

  // Pending until fixed: DBConnectorExtractor never deletes its temporary JSON copy of the table (ENHANCEMENTS_PLAN, P1-3).
  it should "leave no temporary files behind after a route to Elasticsearch or Kafka" in {
    pendingUntilFixed {
      val temporary = new LocalFile(s"${config.app.tmpWorkDir}/cassandra-extractor")
      def runs = Option(temporary.listFiles).toList.flatten.map(_.getName).toSet
      val before = runs
      copyTo(Elasticsearch("people-from-cassandra-temporary", bulkEnabled = true, scala.None), scala.None)
      (runs -- before) shouldBe empty
    }
  }

  // Routes that must be refused ---------------------------------------------------------------------------------------

  it should "not be copied to files without a save mode, and say one is needed" in {
    val output = s"${localFolder()}/people"
    refused(Route(input, File(JSON, output), scala.None, scala.None)) should include("must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied to a database without a save mode, and say one is needed" in {
    refused(Route(input, Postgres("postgres", "people_no_mode"), scala.None, scala.None)) should include("must be set")
  }

  it should "not be indexed into Elasticsearch with a save mode, and say none is allowed" in {
    val index = "people-with-a-save-mode"
    refused(Route(input, Elasticsearch(index, bulkEnabled = true, scala.None), scala.None, Some(Overwrite))) should
      include("must not be set")
    elasticDocuments(index) shouldBe empty
  }

  it should "not be published to Kafka with a save mode, and say none is allowed" in {
    createTopic("people-with-a-save-mode")
    refused(
      Route(input, Kafka("people-with-a-save-mode", Some(PureKafkaProducer(Servers.brokers))), scala.None, Some(Append))
    ) should include("must not be set")
    consume("people-with-a-save-mode", 1, seconds = 5) shouldBe empty
  }

  it should "not be published to a Kafka topic that doesn't exist" in {
    refused(Route(input, Kafka("no-such-topic", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None))
    topicExists("no-such-topic") shouldBe false
  }

  "A Cassandra table that doesn't exist" should "not be copied, and nothing should be written" in {
    val output = s"${localFolder()}/people"
    refused(Route(Cassandra(Servers.keyspace, "no_such_table"), File(JSON, output), scala.None, Some(Overwrite)))
    new LocalFile(output).exists shouldBe false
  }

  "A Cassandra keyspace that doesn't exist" should "not be copied from" in {
    refused(Route(Cassandra("no_such_keyspace", source), File(JSON, s"${localFolder()}/people"), scala.None, Some(Overwrite)))
  }

  // An empty table: each route succeeds and writes no rows -------------------------------------------------------------

  private val emptyInput = Cassandra(Servers.keyspace, emptySource)

  "An empty Cassandra table" should "be copied to files, as no rows" in {
    val output = s"${localFolder()}/people"
    route(Route(emptyInput, File(PARQUET(scala.None), output), scala.None, Some(Overwrite))) shouldBe a[Right[?, ?]]
    readFiles("parquet", output).count() shouldBe 0
  }

  it should "be copied to another Cassandra table, as no rows" in {
    createPeopleTable("people_from_empty")
    route(Route(emptyInput, Cassandra(Servers.keyspace, "people_from_empty"), scala.None, Some(Append))) shouldBe a[Right[?, ?]]
    rows(cassandraTable("people_from_empty")) shouldBe empty
  }

  it should "be copied to a PostgreSQL table, as no rows" in {
    route(Route(emptyInput, Postgres("postgres", "people_from_empty"), scala.None, Some(Overwrite))) shouldBe a[Right[?, ?]]
    rows(postgresTable("people_from_empty")) shouldBe empty
  }

  // Pending until fixed: DataFrames.jsonLines calls head() on the rows, which throws on an empty table (ENHANCEMENTS_PLAN, P1-2).
  it should "be indexed into Elasticsearch one document at a time, as no documents" in {
    pendingUntilFixed {
      val index = "people-from-empty-one-by-one"
      route(Route(emptyInput, Elasticsearch(index, bulkEnabled = false, scala.None), scala.None, scala.None)) shouldBe a[Right[?, ?]]
      elasticDocuments(index) shouldBe empty
    }
  }

  // Pending until fixed: DataFrames.jsonLines calls head() on the rows, which throws on an empty table (ENHANCEMENTS_PLAN, P1-2).
  it should "be indexed into Elasticsearch in bulk, as no documents" in {
    pendingUntilFixed {
      val index = "people-from-empty-bulk"
      route(Route(emptyInput, Elasticsearch(index, bulkEnabled = true, scala.None), scala.None, scala.None)) shouldBe a[Right[?, ?]]
      elasticDocuments(index) shouldBe empty
    }
  }

  // Pending until fixed: DataFrames.jsonLines calls head() on the rows, which throws on an empty table (ENHANCEMENTS_PLAN, P1-2).
  it should "be published to Kafka with a Kafka producer, as no messages" in {
    pendingUntilFixed {
      createTopic("people-from-empty-producer")
      route(Route(emptyInput, Kafka("people-from-empty-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
        a[Right[?, ?]]
      consume("people-from-empty-producer", 1, seconds = 5) shouldBe empty
    }
  }

  it should "be published to Kafka with Spark's Kafka writer, as no messages" in {
    createTopic("people-from-empty-spark")
    route(Route(emptyInput, Kafka("people-from-empty-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
      a[Right[?, ?]]
    consume("people-from-empty-spark", 1, seconds = 5) shouldBe empty
  }
}
