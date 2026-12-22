package gn.oss.data.highway.utils

import gn.oss.data.highway.models.{DataHighwayError, ErrorKind}
import java.sql.{Date, Timestamp}
import java.time.Duration

import gn.oss.data.highway.configs.CassandraConfigs
import gn.oss.data.highway.helper.TestHelper
import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

/** Runs against a real Cassandra in Docker. */
class CassandraStoreSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with TestHelper {

  private class CassandraContainer extends GenericContainer[CassandraContainer](DockerImageName.parse("cassandra:5.0"))

  private val cassandra = new CassandraContainer()
    .withExposedPorts(9042)
    .withEnv("MAX_HEAP_SIZE", "512M")
    .withEnv("HEAP_NEWSIZE", "128M")
    .waitingFor(Wait.forLogMessage(".*Starting listening for CQL clients.*", 1))
    .withStartupTimeout(Duration.ofMinutes(4))

  private lazy val conf =
    CassandraConfigs(cassandra.getHost, cassandra.getMappedPort(9042).toString, "datacenter1")

  override def beforeAll(): Unit = {
    cassandra.start()
    val session = CassandraStore.openSession(conf)
    try {
      session.execute(
        "CREATE KEYSPACE dh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"
      )
      session.execute(
        "CREATE TABLE dh.person (id int PRIMARY KEY, name text, score double, active boolean, " +
          "born date, seen timestamp, tags list<text>)"
      )
      session.execute("CREATE TABLE dh.empty_one (id int PRIMARY KEY, name text)")
    } finally session.close()
  }

  override def afterAll(): Unit = cassandra.stop()

  private def people = dataFrame(
    StructType(
      List(
        StructField("id", IntegerType),
        StructField("name", StringType),
        StructField("score", DoubleType),
        StructField("active", BooleanType),
        StructField("born", DateType),
        StructField("seen", TimestampType),
        StructField("tags", ArrayType(StringType))
      )
    ),
    List(1, "Ada \"the\" Countess", 9.5, true, Date.valueOf("1815-12-10"), Timestamp.valueOf("2026-12-10 10:15:30.123"), Seq("math")),
    List(2, "Alan\\Turing", 8.25, false, Date.valueOf("1912-06-23"), Timestamp.valueOf("2026-01-01 00:00:00"), Seq.empty[String])
  )

  "CassandraStore.save then load" should "round-trip typed rows, including quotes and backslashes" in {
    CassandraStore.save(people, conf, "dh", "person", SaveMode.Append)

    val loaded = CassandraStore.load(spark, conf, "dh", "person").orderBy("id").collect()

    loaded.map(_.getAs[Int]("id")) shouldBe Array(1, 2)
    loaded.map(_.getAs[String]("name")) shouldBe Array("Ada \"the\" Countess", "Alan\\Turing")
    loaded.map(_.getAs[Double]("score")) shouldBe Array(9.5, 8.25)
    loaded.map(_.getAs[Boolean]("active")) shouldBe Array(true, false)
    loaded.map(_.getAs[Date]("born")) shouldBe Array(Date.valueOf("1815-12-10"), Date.valueOf("1912-06-23"))
    loaded.map(_.getAs[Timestamp]("seen")) shouldBe
      Array(Timestamp.valueOf("2026-12-10 10:15:30.123"), Timestamp.valueOf("2026-01-01 00:00:00"))
    loaded.head.getAs[String]("tags") shouldBe "[\"math\"]" // collections are read back as JSON text
  }

  "CassandraStore.save" should "refuse Overwrite instead of truncating the table" in {
    val error = the[DataHighwayError] thrownBy CassandraStore.save(people, conf, "dh", "person", SaveMode.Overwrite)
    error.kind shouldBe ErrorKind.InvalidRequest
    CassandraStore.load(spark, conf, "dh", "person").count() shouldBe 2
  }

  it should "fail with ErrorIfExists on a table that has rows, and skip with Ignore" in {
    val error = the[DataHighwayError] thrownBy CassandraStore.save(people, conf, "dh", "person", SaveMode.ErrorIfExists)
    error.kind shouldBe ErrorKind.Conflict
    CassandraStore.save(people.limit(0), conf, "dh", "person", SaveMode.Ignore)
    CassandraStore.load(spark, conf, "dh", "person").count() shouldBe 2
  }

  it should "insert with ErrorIfExists when the table is empty" in {
    val one = dataFrame(StructType(List(StructField("id", IntegerType), StructField("name", StringType))), List(1, "x"))
    CassandraStore.save(one, conf, "dh", "empty_one", SaveMode.ErrorIfExists)
    CassandraStore.load(spark, conf, "dh", "empty_one").count() shouldBe 1
  }

  "CassandraStore.load" should "fail clearly for a missing table" in {
    val error = the[DataHighwayError] thrownBy CassandraStore.load(spark, conf, "dh", "nope")
    error.getMessage should include("dh.nope does not exist")
    error.kind shouldBe ErrorKind.NotFound
  }
}
