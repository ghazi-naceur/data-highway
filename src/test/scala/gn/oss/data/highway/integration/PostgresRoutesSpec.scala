package gn.oss.data.highway.integration

import java.io.File as LocalFile
import java.sql.DriverManager

import scala.jdk.CollectionConverters.*

import gn.oss.data.highway.models.*
import io.circe.Json
import io.circe.parser.parse
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Every route that starts from a PostgreSQL table, run through the application's `Dispatcher` against real servers
  * in Docker ([[Servers]]): to files on the local file system or on HDFS, Cassandra, another PostgreSQL table,
  * Elasticsearch and Kafka, with each save mode, and the routes that must be refused.
  *
  * The routes copy the same source table (the ten people of the test datasets). A route that succeeds must deliver
  * every row whole and leave the source table as it was.
  */
class PostgresRoutesSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  private val database = "postgres"
  private val otherDatabase = "other_db"
  private val source = "people_source"
  private val input = Postgres(database, source)
  private val emptyInput = Postgres(database, "people_empty")
  private val oddInput = Postgres(database, "odd_values")

  /** A row with the values hand-built JSON gets wrong: quotes, a backslash, a newline, a null, a date, a decimal. */
  private val oddValues = Json.obj(
    "id" -> Json.fromDoubleOrNull(1.0),
    "name" -> Json.fromString("Ada \"the\" C:\\temp\nsecond line"),
    "score" -> Json.fromBigDecimal(BigDecimal("12.50")),
    "active" -> Json.True,
    "born" -> Json.fromString("1815-12-10"),
    "nickname" -> Json.Null
  )

  /** Runs SQL statements against a database. */
  private def sql(db: String, statements: String*): Unit = {
    val conf = Servers.postgresConf
    val connection = DriverManager.getConnection(s"${conf.host}:${conf.port}/$db", conf.user, conf.password)
    try statements.foreach(statement => connection.createStatement().execute(statement))
    finally connection.close()
  }

  private val peopleColumns =
    "(id double precision PRIMARY KEY, first_name text, last_name text, email text, gender text, ip_address text)"

  /** A new table with the people's columns, holding the people whose ids are given. */
  private def tableWith(db: String, table: String, ids: Int*): Unit = {
    sql(db, s"CREATE TABLE $table $peopleColumns")
    val selected = peopleFrame.where(org.apache.spark.sql.functions.col("id").cast("int").isin(ids*))
    run(routeFrames.save(selected, PostgresDB(db, table), "", SaveMode.Append)) shouldBe Right(())
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    tableWith(database, source, (1 to 10)*)
    sql(database, s"CREATE TABLE people_empty $peopleColumns")
    sql(
      database,
      "CREATE TABLE odd_values (id double precision, name text, score numeric(5, 2), active boolean, born date, nickname text)",
      "INSERT INTO odd_values VALUES (1.0, E'Ada \"the\" C:\\\\temp\\nsecond line', 12.50, true, '1815-12-10', NULL)",
      s"CREATE DATABASE $otherDatabase"
    )
    tableWith(otherDatabase, "people_elsewhere", (1 to 10)*)
    sql(database, "CREATE SCHEMA sales")
    tableWith(database, "sales.people", (1 to 10)*)
  }

  private def postgresTable(table: String, db: String = database): DataFrame =
    run(routeFrames.load(PostgresDB(db, table), "")).toOption.get

  /** Runs the route from the source table; it must succeed and leave the source table as it was. */
  private def copyTo(output: Output, saveMode: Option[Consistency], from: Postgres = input): Unit = {
    route(Route(from, output, scala.None, saveMode)) shouldBe a[Right[?, ?]]
    rows(postgresTable(source)) shouldBe peopleRows
  }

  private def peopleWith(ids: Int*): List[List[String]] = peopleRows.filter(row => ids.contains(row.head.toDouble.toInt))

  /** A new source table with the first three people. */
  private def firstThree(): Postgres = {
    val table = s"first_three_${java.util.UUID.randomUUID().toString.take(8)}"
    tableWith(database, table, 1, 2, 3)
    Postgres(database, table)
  }

  private def folderFor(storage: Storage): String =
    storage match {
      case Local => s"${localFolder()}/people"
      case HDFS  => s"${hdfsFolder()}/people"
    }

  private val csv = CSV(inferSchema = true, header = true, separator = ";")

  /** Every file of a format under a folder (local or `hdfs://`). */
  private def readAs(dataType: DataType, folder: String): DataFrame =
    dataType match {
      case CSV(_, _, separator) =>
        spark.read.option("recursiveFileLookup", "true").option("header", "true").option("sep", separator).csv(folder)
      case XML(_, rowTag) => spark.read.option("recursiveFileLookup", "true").format("xml").option("rowTag", rowTag).load(folder)
      case XLSX =>
        val files = workbooks(folder)
        files should have size 1
        run(routeFrames.load(XLSX, files.head)).toOption.get
      case other => readFiles(other.extension, folder)
    }

  private def workbooks(folder: String): List[String] =
    if (folder.startsWith("hdfs://")) {
      val files = Servers.hdfsFs.listFiles(new Path(folder), true)
      Iterator.continually(files).takeWhile(_.hasNext).map(_.next().getPath.toString).filter(_.endsWith(".xlsx")).toList
    } else if (new LocalFile(folder).exists) FileUtils.listFiles(new LocalFile(folder), Array("xlsx"), true).asScala.toList.map(_.getPath)
    else Nil

  private def localFiles(folder: String, extension: String): List[LocalFile] =
    if (new LocalFile(folder).exists) FileUtils.listFiles(new LocalFile(folder), Array(extension), true).asScala.toList else Nil

  private def temporaryRuns: Set[String] =
    Option(new LocalFile(s"${config.app.tmpWorkDir}/postgres-extractor").listFiles).toList.flatten.map(_.getName).toSet

  "A PostgreSQL table" should "start with the ten people" in {
    rows(postgresTable(source)) shouldBe peopleRows
  }

  // Files: the output path says where, a local path or an hdfs:// URI ---------------------------------------------------

  private val formats = List[DataType](JSON, csv, PARQUET(Some(Snappy)), AVRO, ORC(Some(Zlib)), XML("people", "person"), XLSX)

  for (storage <- List(Local, HDFS); dataType <- formats) {
    val format = dataType.getClass.getSimpleName.stripSuffix("$")
    it should s"be copied to $format files on ${if (storage == Local) "the local file system" else "HDFS"}" in {
      val output = folderFor(storage)
      copyTo(File(dataType, output), Some(Overwrite))
      rows(readAs(dataType, output)) shouldBe peopleRows
    }
  }

  it should "be written where the output path says, whatever storage the route names" in {
    for (storage <- List(Some(Local), Some(HDFS), scala.None)) {
      val output = folderFor(Local)
      route(Route(input, File(JSON, output), storage, Some(Overwrite))) shouldBe a[Right[?, ?]]
      rows(readFiles("json", output)) shouldBe peopleRows
    }
  }

  for (
    (compression, suffix) <-
      List(Some(Gzip) -> ".gz.parquet", Some(Snappy) -> ".snappy.parquet", Some(None) -> ".parquet", scala.None -> ".parquet")
  )
    it should s"be copied to Parquet files with compression ${compression.fold("not set")(_.value)}" in {
      val output = folderFor(Local)
      copyTo(File(PARQUET(compression), output), Some(Overwrite))
      localFiles(output, "parquet").map(_.getName.dropWhile(_ != '.')).toSet shouldBe Set(suffix)
      rows(readFiles("parquet", output)) shouldBe peopleRows
    }

  for (
    (compression, suffix) <-
      List(Some(Zlib) -> ".zlib.orc", Some(Snappy) -> ".snappy.orc", Some(Lzo) -> ".lzo.orc", Some(None) -> ".orc", scala.None -> ".orc")
  )
    it should s"be copied to ORC files with compression ${compression.fold("not set")(_.value)}" in {
      val output = folderFor(Local)
      copyTo(File(ORC(compression), output), Some(Overwrite))
      localFiles(output, "orc").map(_.getName.dropWhile(_ != '.')).toSet shouldBe Set(suffix)
      rows(readFiles("orc", output)) shouldBe peopleRows
    }

  for (storage <- List(Local, HDFS)) {
    val where = if (storage == Local) "on the local file system" else "on HDFS"

    it should s"be added to existing files with Append, $where" in {
      val output = folderFor(storage)
      copyTo(File(JSON, output), Some(Overwrite))
      copyTo(File(JSON, output), Some(Append))
      rows(readFiles("json", output)) shouldBe peopleRows.flatMap(row => List(row, row))
    }

    it should s"replace existing files with Overwrite, $where" in {
      val output = folderFor(storage)
      copyTo(File(JSON, output), Some(Overwrite))
      copyTo(File(JSON, output), Some(Overwrite), firstThree())
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }

    it should s"not be copied over existing files with ErrorIfExists, $where" in {
      val output = folderFor(storage)
      copyTo(File(JSON, output), Some(Overwrite), firstThree())
      route(Route(input, File(JSON, output), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }

    it should s"be copied to a new folder with ErrorIfExists, $where" in {
      val output = folderFor(storage)
      copyTo(File(JSON, output), Some(ErrorIfExists))
      rows(readFiles("json", output)) shouldBe peopleRows
    }

    it should s"leave existing files as they are with Ignore, $where" in {
      val output = folderFor(storage)
      copyTo(File(JSON, output), Some(Overwrite), firstThree())
      copyTo(File(JSON, output), Some(Ignore))
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }
  }

  // Another PostgreSQL table ------------------------------------------------------------------------------------------

  it should "be copied to a new PostgreSQL table" in {
    copyTo(Postgres(database, "people_copy"), Some(Overwrite))
    rows(postgresTable("people_copy")) shouldBe peopleRows
  }

  it should "be added to a PostgreSQL table with Append" in {
    copyTo(Postgres(database, "people_appended"), Some(Overwrite))
    copyTo(Postgres(database, "people_appended"), Some(Append))
    rows(postgresTable("people_appended")) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "replace a PostgreSQL table's rows with Overwrite" in {
    copyTo(Postgres(database, "people_replaced"), Some(Overwrite))
    copyTo(Postgres(database, "people_replaced"), Some(Overwrite), firstThree())
    rows(postgresTable("people_replaced")) shouldBe peopleWith(1, 2, 3)
  }

  it should "not be copied to an existing PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres(database, "people_existing"), Some(Overwrite), firstThree())
    route(Route(input, Postgres(database, "people_existing"), scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(postgresTable("people_existing")) shouldBe peopleWith(1, 2, 3)
  }

  it should "be copied to a new PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres(database, "people_error_new"), Some(ErrorIfExists))
    rows(postgresTable("people_error_new")) shouldBe peopleRows
  }

  it should "leave an existing PostgreSQL table as it is, with Ignore" in {
    copyTo(Postgres(database, "people_ignored"), Some(Overwrite), firstThree())
    copyTo(Postgres(database, "people_ignored"), Some(Ignore))
    rows(postgresTable("people_ignored")) shouldBe peopleWith(1, 2, 3)
  }

  it should "be copied to a table in another database" in {
    copyTo(Postgres(otherDatabase, "people_from_postgres"), Some(Overwrite))
    rows(postgresTable("people_from_postgres", otherDatabase)) shouldBe peopleRows
  }

  it should "be copied from a table in another database" in {
    copyTo(Postgres(database, "people_from_other_db"), Some(Overwrite), Postgres(otherDatabase, "people_elsewhere"))
    rows(postgresTable("people_from_other_db")) shouldBe peopleRows
  }

  it should "be copied from and to a table in a schema" in {
    sql(database, "CREATE SCHEMA archive")
    copyTo(Postgres(database, "archive.people"), Some(Overwrite), Postgres(database, "sales.people"))
    rows(postgresTable("archive.people")) shouldBe peopleRows
  }

  it should "not be added to a PostgreSQL table whose columns don't match" in {
    sql(database, "CREATE TABLE other_columns (id double precision, name text)")
    route(Route(input, Postgres(database, "other_columns"), scala.None, Some(Append))) shouldBe a[Left[?, ?]]
    rows(postgresTable(source)) shouldBe peopleRows
    postgresTable("other_columns").count() shouldBe 0
  }

  // Pending until fixed: Spark's Overwrite empties the output table before it reads the input lazily, which is
  // that same table: the route reports success and the table is left empty. Refuse a route whose input and output
  // are the same table (ENHANCEMENTS_PLAN, P0-2).
  it should "keep its rows when copied onto itself with Overwrite" in {
    pendingUntilFixed {
      tableWith(database, "people_self", (1 to 10)*)
      route(Route(Postgres(database, "people_self"), Postgres(database, "people_self"), scala.None, Some(Overwrite)))
      rows(postgresTable("people_self")) shouldBe peopleRows
    }
  }

  // Cassandra ---------------------------------------------------------------------------------------------------------

  it should "be copied to a Cassandra table" in {
    createPeopleTable("people_from_postgres")
    copyTo(Cassandra(Servers.keyspace, "people_from_postgres"), Some(Append))
    rows(cassandraTable("people_from_postgres")) shouldBe peopleRows
  }

  it should "not be copied over a Cassandra table with Overwrite, which Cassandra can't do" in {
    createPeopleTable("people_postgres_kept")
    route(Route(input, Cassandra(Servers.keyspace, "people_postgres_kept"), scala.None, Some(Overwrite))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_postgres_kept")) shouldBe empty
  }

  it should "be copied to an empty Cassandra table with ErrorIfExists" in {
    createPeopleTable("people_postgres_error_empty")
    copyTo(Cassandra(Servers.keyspace, "people_postgres_error_empty"), Some(ErrorIfExists))
    rows(cassandraTable("people_postgres_error_empty")) shouldBe peopleRows
  }

  it should "not be copied to a Cassandra table that has rows, with ErrorIfExists" in {
    createPeopleTable("people_postgres_error_full")
    copyTo(Cassandra(Servers.keyspace, "people_postgres_error_full"), Some(Append), firstThree())
    route(Route(input, Cassandra(Servers.keyspace, "people_postgres_error_full"), scala.None, Some(ErrorIfExists))) shouldBe
      a[Left[?, ?]]
    rows(cassandraTable("people_postgres_error_full")) shouldBe peopleWith(1, 2, 3)
  }

  it should "leave a Cassandra table that has rows as it is, with Ignore" in {
    createPeopleTable("people_postgres_ignore_full")
    copyTo(Cassandra(Servers.keyspace, "people_postgres_ignore_full"), Some(Append), firstThree())
    copyTo(Cassandra(Servers.keyspace, "people_postgres_ignore_full"), Some(Ignore))
    rows(cassandraTable("people_postgres_ignore_full")) shouldBe peopleWith(1, 2, 3)
  }

  it should "not be copied to a Cassandra table that doesn't exist" in {
    refused(Route(input, Cassandra(Servers.keyspace, "no_such_table"), scala.None, Some(Append)))
  }

  it should "not be copied to a Cassandra table whose columns don't match" in {
    cql(s"CREATE TABLE ${Servers.keyspace}.other_columns (id double PRIMARY KEY, name text)")
    refused(Route(input, Cassandra(Servers.keyspace, "other_columns"), scala.None, Some(Append)))
    cassandraTable("other_columns").count() shouldBe 0
  }

  // Elasticsearch and Kafka: no save mode; the table goes through temporary JSON files ---------------------------------

  it should "be indexed into Elasticsearch, one document at a time" in {
    copyTo(Elasticsearch("people-from-postgres-one-by-one", bulkEnabled = false, scala.None), scala.None)
    rowsOfJson(elasticDocuments("people-from-postgres-one-by-one")) shouldBe peopleRows
  }

  it should "be indexed into Elasticsearch, in bulk" in {
    copyTo(Elasticsearch("people-from-postgres-bulk", bulkEnabled = true, scala.None), scala.None)
    rowsOfJson(elasticDocuments("people-from-postgres-bulk")) shouldBe peopleRows
  }

  it should "be added to the documents an index already has" in {
    val index = Elasticsearch("people-from-postgres-added", bulkEnabled = true, scala.None)
    copyTo(index, scala.None, firstThree())
    copyTo(index, scala.None)
    rowsOfJson(elasticDocuments("people-from-postgres-added")) shouldBe (peopleRows ++ peopleWith(1, 2, 3)).sortBy(_.head.toDouble)
  }

  it should "not be indexed into an index Elasticsearch rejects" in {
    refused(Route(input, Elasticsearch("Rejected-Uppercase", bulkEnabled = false, scala.None), scala.None, scala.None))
  }

  it should "be published to Kafka with a Kafka producer" in {
    createTopic("people-from-postgres-producer")
    copyTo(Kafka("people-from-postgres-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None)
    // Waits for one more than expected, so an extra message would show.
    rowsOfJson(consume("people-from-postgres-producer", 11, seconds = 20)) shouldBe peopleRows
  }

  it should "be published to Kafka with Spark's Kafka writer" in {
    createTopic("people-from-postgres-spark")
    copyTo(Kafka("people-from-postgres-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None)
    rowsOfJson(consume("people-from-postgres-spark", 11, seconds = 20)) shouldBe peopleRows
  }

  // Pending until fixed: DBConnectorExtractor never deletes its temporary JSON copy of the table
  // (ENHANCEMENTS_PLAN, P1-3).
  it should "leave no temporary files behind after a route to Elasticsearch or Kafka" in {
    pendingUntilFixed {
      val before = temporaryRuns
      copyTo(Elasticsearch("people-from-postgres-temporary", bulkEnabled = true, scala.None), scala.None)
      (temporaryRuns -- before) shouldBe empty
    }
  }

  // Values are copied as they are ---------------------------------------------------------------------------------------

  /** The odd row, as JSON with the date as text: what the other outputs must give back. */
  private def sameAsOddValues(document: Json): Unit = {
    val fields = document.asObject.get.toMap
    fields("name") shouldBe oddValues.hcursor.downField("name").focus.get
    fields("score").asNumber.map(_.toBigDecimal.get) shouldBe Some(BigDecimal("12.50"))
    fields("active") shouldBe Json.True
    fields("born") shouldBe Json.fromString("1815-12-10")
    fields.get("nickname").forall(_.isNull) shouldBe true
  }

  it should "keep quotes, backslashes, newlines, decimals, booleans, dates and nulls in files" in {
    val output = folderFor(Local)
    route(Route(oddInput, File(PARQUET(scala.None), output), scala.None, Some(Overwrite))) shouldBe a[Right[?, ?]]
    val row = readFiles("parquet", output).collect().head
    row.getAs[String]("name") shouldBe "Ada \"the\" C:\\temp\nsecond line"
    row.getAs[java.math.BigDecimal]("score").compareTo(new java.math.BigDecimal("12.50")) shouldBe 0
    row.getAs[Boolean]("active") shouldBe true
    row.getAs[java.sql.Date]("born").toString shouldBe "1815-12-10"
    Option(row.getAs[String]("nickname")) shouldBe scala.None
  }

  // Pending until fixed: the hand-built JSON doesn't escape quotes, backslashes or newlines, so the record
  // published isn't valid JSON (ENHANCEMENTS_PLAN, P1-2).
  it should "keep quotes, backslashes, newlines, decimals, booleans, dates and nulls in Kafka" in {
    pendingUntilFixed {
      createTopic("odd-from-postgres")
      route(Route(oddInput, Kafka("odd-from-postgres", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
        a[Right[?, ?]]
      val messages = consume("odd-from-postgres", 1)
      messages should have size 1
      sameAsOddValues(parse(messages.head).toOption.get)
    }
  }

  // Pending until fixed: the same: Elasticsearch rejects the unescaped document ("x_content_parse_exception")
  // (ENHANCEMENTS_PLAN, P1-2).
  it should "keep quotes, backslashes, newlines, decimals, booleans, dates and nulls in Elasticsearch" in {
    pendingUntilFixed {
      route(Route(oddInput, Elasticsearch("odd-from-postgres", bulkEnabled = true, scala.None), scala.None, scala.None)) shouldBe
        a[Right[?, ?]]
      val documents = elasticDocuments("odd-from-postgres")
      documents should have size 1
      sameAsOddValues(parse(documents.head).toOption.get)
    }
  }

  // Routes that must be refused ---------------------------------------------------------------------------------------

  it should "not be copied to files without a save mode, and say one is needed" in {
    val output = folderFor(Local)
    refused(Route(input, File(JSON, output), scala.None, scala.None)) should include("must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied to a database without a save mode, and say one is needed" in {
    refused(Route(input, Postgres(database, "people_no_mode"), scala.None, scala.None)) should include("must be set")
    refused(Route(input, Cassandra(Servers.keyspace, "people_no_mode"), scala.None, scala.None)) should include("must be set")
  }

  it should "not be indexed into Elasticsearch with a save mode, and say none is allowed" in {
    val index = "people-postgres-save-mode"
    refused(Route(input, Elasticsearch(index, bulkEnabled = true, scala.None), scala.None, Some(Overwrite))) should
      include("must not be set")
    elasticDocuments(index) shouldBe empty
  }

  it should "not be published to Kafka with a save mode, and say none is allowed" in {
    createTopic("people-postgres-save-mode")
    refused(Route(input, Kafka("people-postgres-save-mode", Some(PureKafkaProducer(Servers.brokers))), scala.None, Some(Append))) should
      include("must not be set")
    consume("people-postgres-save-mode", 1, seconds = 5) shouldBe empty
  }

  it should "not be published to a Kafka topic that doesn't exist" in {
    refused(Route(input, Kafka("no-such-topic-from-postgres", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None))
    topicExists("no-such-topic-from-postgres") shouldBe false
  }

  it should "not be published to Kafka without a producer mode" in {
    createTopic("people-postgres-no-mode")
    refused(Route(input, Kafka("people-postgres-no-mode", scala.None), scala.None, scala.None)) should include("needs a Kafka producer mode")
  }

  it should "not be published to Kafka with a consumer or a streaming mode" in {
    createTopic("people-postgres-bad-mode")
    for (
      mode <- List[KafkaMode](
        SparkKafkaPluginConsumer(Servers.brokers, Earliest),
        PureKafkaConsumer(Servers.brokers, "group", Earliest),
        PureKafkaStreamsConsumer(Servers.brokers, "app", Earliest),
        PureKafkaStreamsProducer(Servers.brokers, "app", Earliest),
        SparkKafkaPluginStreamsProducer(Servers.brokers, Earliest)
      )
    ) refused(Route(input, Kafka("people-postgres-bad-mode", Some(mode)), scala.None, scala.None)) should include("not supported")
    consume("people-postgres-bad-mode", 1, seconds = 5) shouldBe empty
  }

  "A PostgreSQL table that doesn't exist" should "not be copied, and nothing should be written" in {
    val output = folderFor(Local)
    refused(Route(Postgres(database, "no_such_table"), File(JSON, output), scala.None, Some(Overwrite))) should include("no_such_table")
    new LocalFile(output).exists shouldBe false
  }

  "A PostgreSQL database that doesn't exist" should "not be copied from" in {
    refused(Route(Postgres("no_such_database", source), File(JSON, folderFor(Local)), scala.None, Some(Overwrite))) should
      include("no_such_database")
  }

  "A PostgreSQL schema that doesn't exist" should "not be copied from" in {
    refused(Route(Postgres(database, "no_such_schema.people"), File(JSON, folderFor(Local)), scala.None, Some(Overwrite)))
  }

  // An empty table: each route succeeds and writes no rows ---------------------------------------------------------------

  "An empty PostgreSQL table" should "be copied to files, as no rows" in {
    val output = folderFor(Local)
    route(Route(emptyInput, File(PARQUET(scala.None), output), scala.None, Some(Overwrite))) shouldBe a[Right[?, ?]]
    readFiles("parquet", output).count() shouldBe 0
  }

  it should "be copied to another PostgreSQL table, as no rows" in {
    route(Route(emptyInput, Postgres(database, "people_from_empty"), scala.None, Some(Overwrite))) shouldBe a[Right[?, ?]]
    postgresTable("people_from_empty").count() shouldBe 0
  }

  it should "be copied to a Cassandra table, as no rows" in {
    createPeopleTable("people_from_empty_postgres")
    route(Route(emptyInput, Cassandra(Servers.keyspace, "people_from_empty_postgres"), scala.None, Some(Append))) shouldBe
      a[Right[?, ?]]
    cassandraTable("people_from_empty_postgres").count() shouldBe 0
  }

  for (bulk <- List(false, true))
    // Pending until fixed: DataFrames.jsonLines calls head() on the rows, which throws on an empty table
    // (ENHANCEMENTS_PLAN, P1-2).
    it should s"be indexed into Elasticsearch ${if (bulk) "in bulk" else "one document at a time"}, as no documents" in {
      pendingUntilFixed {
        val index = s"people-from-empty-postgres-${if (bulk) "bulk" else "one-by-one"}"
        route(Route(emptyInput, Elasticsearch(index, bulkEnabled = bulk, scala.None), scala.None, scala.None)) shouldBe a[Right[?, ?]]
        elasticDocuments(index) shouldBe empty
      }
    }

  // Pending until fixed: DataFrames.jsonLines calls head() on the rows, which throws on an empty table
  // (ENHANCEMENTS_PLAN, P1-2).
  it should "be published to Kafka with a Kafka producer, as no messages" in {
    pendingUntilFixed {
      createTopic("people-from-empty-postgres-producer")
      route(Route(emptyInput, Kafka("people-from-empty-postgres-producer", Some(PureKafkaProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
        a[Right[?, ?]]
      consume("people-from-empty-postgres-producer", 1, seconds = 5) shouldBe empty
    }
  }

  it should "be published to Kafka with Spark's Kafka writer, as no messages" in {
    createTopic("people-from-empty-postgres-spark")
    route(Route(emptyInput, Kafka("people-from-empty-postgres-spark", Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None, scala.None)) shouldBe
      a[Right[?, ?]]
    consume("people-from-empty-postgres-spark", 1, seconds = 5) shouldBe empty
  }
}
