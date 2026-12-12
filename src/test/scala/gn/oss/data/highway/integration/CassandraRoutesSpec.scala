package gn.oss.data.highway.integration

import gn.oss.data.highway.models.*
import gn.oss.data.highway.utils.CassandraStore
import org.apache.spark.sql.SaveMode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Every route that starts from a Cassandra table, run through the application's `Dispatcher` against real servers
  * in Docker ([[Servers]]): to files on the local file system or on HDFS, another Cassandra table, PostgreSQL,
  * Elasticsearch and Kafka.
  *
  * Each test copies the same source table (the ten people of the test datasets), then checks that the rows arrived
  * and that the source table is unchanged.
  */
class CassandraRoutesSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  private val source = "people_source"

  override def beforeAll(): Unit = {
    super.beforeAll()
    createPeopleTable(source)
    CassandraStore.save(peopleFrame, Servers.cassandraConf, Servers.keyspace, source, SaveMode.Append)
  }

  private val input = Cassandra(Servers.keyspace, source)

  /** Runs the route from the source table; it must succeed and leave the source table as it was. */
  private def copyTo(output: Output, saveMode: Option[Consistency]): Unit = {
    route(Route(input, output, scala.None, saveMode)) shouldBe a[Right[?, ?]]
    ids(cassandraTable(source)) shouldBe allIds
  }

  "A Cassandra table" should "start with the ten people" in {
    ids(cassandraTable(source)) shouldBe allIds
  }

  // Files: the output path says where, a local path or an hdfs:// URI (the route's storage isn't used).

  it should "be copied to JSON files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(JSON, output), Some(Overwrite))
    ids(readFiles("json", output)) shouldBe allIds
  }

  it should "be copied to CSV files on the local file system" in {
    val output = s"${localFolder()}/people"
    copyTo(File(CSV(inferSchema = true, header = true, separator = ";"), output), Some(Overwrite))
    ids(spark.read.option("header", "true").option("sep", ";").csv(output)) shouldBe allIds
  }

  it should "be copied to Parquet files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(PARQUET(Some(Snappy)), output), Some(Overwrite))
    ids(readFiles("parquet", output)) shouldBe allIds
  }

  it should "be copied to Avro files on HDFS" in {
    val output = s"${hdfsFolder()}/people"
    copyTo(File(AVRO, output), Some(Overwrite))
    ids(readFiles("avro", output)) shouldBe allIds
  }

  // Databases

  it should "be copied to another Cassandra table" in {
    createPeopleTable("people_copy")
    copyTo(Cassandra(Servers.keyspace, "people_copy"), Some(Append))
    ids(cassandraTable("people_copy")) shouldBe allIds
  }

  it should "not be copied over another Cassandra table with Overwrite, which Cassandra can't do" in {
    createPeopleTable("people_kept")
    route(Route(input, Cassandra(Servers.keyspace, "people_kept"), scala.None, Some(Overwrite))) shouldBe a[Left[?, ?]]
    ids(cassandraTable("people_kept")) shouldBe empty
  }

  it should "be copied to a PostgreSQL table" in {
    copyTo(Postgres("postgres", "people_from_cassandra"), Some(Overwrite))
    ids(run(routeFrames.load(PostgresDB("postgres", "people_from_cassandra"), "")).toOption.get) shouldBe allIds
  }

  // Elasticsearch and Kafka: no save mode; the table goes through temporary JSON files.

  it should "be indexed into Elasticsearch, one document at a time" in {
    copyTo(Elasticsearch("people-from-cassandra-one-by-one", bulkEnabled = false, scala.None), scala.None)
    elasticIds("people-from-cassandra-one-by-one") shouldBe allIds
  }

  it should "be indexed into Elasticsearch, in bulk" in {
    copyTo(Elasticsearch("people-from-cassandra-bulk", bulkEnabled = true, scala.None), scala.None)
    elasticIds("people-from-cassandra-bulk") shouldBe allIds
  }

  it should "be published to Kafka with a Kafka producer" in {
    createTopic("people-from-cassandra-producer")
    copyTo(Kafka("people-from-cassandra-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None)
    idsOfJson(consume("people-from-cassandra-producer", 10)) shouldBe allIds
  }

  it should "be published to Kafka with Spark's Kafka writer" in {
    createTopic("people-from-cassandra-spark")
    copyTo(Kafka("people-from-cassandra-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None)
    idsOfJson(consume("people-from-cassandra-spark", 10)) shouldBe allIds
  }
}
