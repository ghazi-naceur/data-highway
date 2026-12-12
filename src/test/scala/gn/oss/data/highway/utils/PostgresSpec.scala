package gn.oss.data.highway.utils

import java.sql.{Date, DriverManager, Timestamp}
import java.time.Duration

import cats.effect.IO
import gn.oss.data.highway.algebras.DataFrames
import gn.oss.data.highway.configs.PostgresConfigs
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.PostgresDB
import org.apache.spark.sql.{DataFrame, Row, SaveMode}
import org.apache.spark.sql.types._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait

/**
  * Writes and reads Postgres tables through Spark's JDBC source and the PostgreSQL driver, against real servers
  * (Docker): the oldest and newest supported PostgreSQL majors, one after the other.
  */
class PostgresSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with TestHelper {

  private val versions = List("15", "19")
  private val password = "data-highway"

  private class Server(version: String) extends GenericContainer[Server](s"postgres:$version-alpine")

  private val started = scala.collection.mutable.ListBuffer.empty[Server]

  override def afterAll(): Unit = started.foreach(_.stop())

  private def start(version: String): Server = {
    val server = new Server(version)
      .withExposedPorts(5432)
      .withEnv("POSTGRES_PASSWORD", password)
      // the entrypoint starts the server twice (once to initialise the database), so wait for the second start
      .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2))
      .withStartupTimeout(Duration.ofMinutes(2))
    started += server
    server.start()
    server
  }

  private val people = StructType(
    List(
      StructField("id", IntegerType),
      StructField("name", StringType),
      StructField("score", DoubleType),
      StructField("active", BooleanType),
      StructField("born", DateType),
      StructField("seen", TimestampType)
    )
  )

  private val ada = Seq(1, "Ada", 9.5, true, Date.valueOf("1815-12-10"), Timestamp.valueOf("2026-12-12 10:00:00"))
  private val alan = Seq(2, "Alan \"Turing\", d'Arcy", 8.25, false, Date.valueOf("1912-06-23"), null)

  private def rows(frame: DataFrame): List[Row] = frame.orderBy("id").collect().toList

  for (version <- versions) {
    lazy val server = start(version)
    lazy val conf = PostgresConfigs(s"jdbc:postgresql://${server.getHost}", server.getMappedPort(5432).toString, "postgres", password)
    lazy val db = DataFrames.make[IO](spark, conf, config.cassandra)

    def sql(statement: String): Unit = {
      val connection = DriverManager.getConnection(s"${conf.host}:${conf.port}/postgres", conf.user, conf.password)
      try connection.createStatement().execute(statement)
      finally connection.close()
    }

    s"PostgreSQL $version" should "create a table and read back every column type" in {
      run(db.save(dataFrame(people, ada, alan), PostgresDB("postgres", "person"), "", SaveMode.Overwrite)) shouldBe Right(())
      val loaded = run(db.load(PostgresDB("postgres", "person"), "")).toOption.get
      loaded.schema.fieldNames.toList shouldBe people.fieldNames.toList
      rows(loaded) shouldBe List(Row.fromSeq(ada), Row.fromSeq(alan))
    }

    it should "append to an existing table" in {
      val table = PostgresDB("postgres", "person")
      run(db.save(dataFrame(people, ada), table, "", SaveMode.Overwrite)) shouldBe Right(())
      run(db.save(dataFrame(people, alan), table, "", SaveMode.Append)) shouldBe Right(())
      run(db.load(table, "")).map(_.count()) shouldBe Right(2)
    }

    it should "write to and read from a table in another schema" in {
      sql("CREATE SCHEMA IF NOT EXISTS staging")
      val table = PostgresDB("postgres", "staging.person")
      run(db.save(dataFrame(people, ada), table, "", SaveMode.Overwrite)) shouldBe Right(())
      run(db.load(table, "").map(rows)) shouldBe Right(List(Row.fromSeq(ada)))
    }

    it should "refuse to overwrite with ErrorIfExists" in {
      val table = PostgresDB("postgres", "person")
      run(db.save(dataFrame(people, ada), table, "", SaveMode.Overwrite)) shouldBe Right(())
      run(db.save(dataFrame(people, alan), table, "", SaveMode.ErrorIfExists)).isLeft shouldBe true
    }

    it should "fail to read a table that doesn't exist" in {
      run(db.load(PostgresDB("postgres", "missing"), "")).isLeft shouldBe true
    }
  }
}
