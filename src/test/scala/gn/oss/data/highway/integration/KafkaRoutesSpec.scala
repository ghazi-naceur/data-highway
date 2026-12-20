package gn.oss.data.highway.integration

import java.io.File as LocalFile
import java.util.UUID

import scala.jdk.CollectionConverters.*

import gn.oss.data.highway.models.*
import io.circe.parser.parse
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.scalatest.concurrent.Eventually
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

/**
  * Every route that starts from a Kafka topic, run through the application's `Dispatcher` against real servers in
  * Docker ([[Servers]]): to files on the local file system or on HDFS, Cassandra, PostgreSQL, Elasticsearch and
  * another topic, with each consumer mode, each save mode, and the routes that must be refused.
  *
  * The Spark consumer reads the topic once, before the route answers. The Kafka consumer, the Kafka Streams consumer
  * and the mirrors keep running in the background: their tests run on an engine of their own ([[withEngine]]),
  * stopped at the end of the test, and wait for the records to arrive.
  *
  * The source topic holds the ten people of the test datasets, one JSON record each.
  */
class KafkaRoutesSpec extends AnyFlatSpec with Matchers with Eventually with IntegrationSpec {

  override implicit val patienceConfig: PatienceConfig = PatienceConfig(timeout = Span(120, Seconds), interval = Span(2, Seconds))

  private lazy val peopleRecords: List[String] = peopleFrame.orderBy("id").toJSON.collect().toList

  /** Three people who are not among the ten: records published while a background route runs. */
  private val latePeople: List[String] = (11 to 13).toList.map { n =>
    s"""{"id":$n.0,"first_name":"Late$n","last_name":"Comer","email":"late$n@example.org","gender":"Female","ip_address":"10.0.0.$n"}"""
  }
  private lazy val lateRows = rowsOfJson(latePeople)

  private lazy val peopleTopic = newTopic("people", peopleRecords)
  private lazy val firstThreeTopic = newTopic("first-three", peopleRecords.take(3))

  override def beforeAll(): Unit = {
    super.beforeAll()
    peopleTopic
    firstThreeTopic
  }

  /** A new topic, with these records. */
  private def newTopic(name: String, records: List[String] = Nil): String = {
    val topic = s"$name-${UUID.randomUUID().toString.take(8)}"
    createTopic(topic)
    if (records.nonEmpty) publish(topic, records)
    topic
  }

  private def unique(prefix: String) = s"$prefix-${UUID.randomUUID().toString.take(8)}"

  private def sparkConsumer(topic: String, offset: Offset = Earliest) =
    Kafka(topic, Some(SparkKafkaPluginConsumer(Servers.brokers, offset)))
  private def kafkaConsumer(topic: String, offset: Offset = Earliest) =
    Kafka(topic, Some(PureKafkaConsumer(Servers.brokers, unique("group"), offset)))
  private def streamsConsumer(topic: String, offset: Offset = Earliest) =
    Kafka(topic, Some(PureKafkaStreamsConsumer(Servers.brokers, unique("app"), offset)))

  /** Runs the route with the Spark consumer; it must succeed. */
  private def copyTo(output: Output, storage: Option[Storage], saveMode: Option[Consistency], topic: String = peopleTopic): Unit =
    route(Route(sparkConsumer(topic), output, storage, saveMode)) shouldBe a[Right[?, ?]]

  /** Starts a background route on an engine of its own, runs `body` while it runs, then stops it. */
  private def running(channel: Route)(body: => Unit): Unit =
    withEngine { route =>
      route(channel) shouldBe a[Right[?, ?]]
      body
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
        files should not be empty
        files.map(file => run(routeFrames.load(XLSX, file)).toOption.get).reduce(_ unionByName _)
      case other => readFiles(other.extension, folder)
    }

  private def workbooks(folder: String): List[String] =
    if (folder.startsWith("hdfs://")) {
      val files = Servers.hdfsFs.listFiles(new Path(folder), true)
      Iterator.continually(files).takeWhile(_.hasNext).map(_.next().getPath.toString).filter(_.endsWith(".xlsx")).toList
    } else if (new LocalFile(folder).exists) FileUtils.listFiles(new LocalFile(folder), Array("xlsx"), true).asScala.toList.map(_.getPath)
    else Nil

  private def folderFor(storage: Storage): String =
    storage match {
      case Local => s"${localFolder()}/people"
      case HDFS  => s"${hdfsFolder()}/people"
    }

  private def postgresTable(table: String) = run(routeFrames.load(PostgresDB("postgres", table), "")).toOption.get

  private def peopleWith(ids: Int*): List[List[String]] = peopleRows.filter(row => ids.contains(row.head.toDouble.toInt))

  private def temporaryRuns: Set[String] =
    Option(new LocalFile(s"${config.app.tmpWorkDir}/kafka-extractor").listFiles).toList.flatten.map(_.getName).toSet

  "A Kafka topic" should "start with the ten people" in {
    rowsOfJson(consume(peopleTopic, 10)) shouldBe peopleRows
  }

  // Spark consumer: files ---------------------------------------------------------------------------------------------

  private val formats = List[DataType](JSON, csv, PARQUET(Some(Snappy)), AVRO, ORC(Some(Zlib)), XML("people", "person"), XLSX)

  for (storage <- List(Local, HDFS); dataType <- formats) {
    val format = dataType.getClass.getSimpleName.stripSuffix("$")
    it should s"be copied to $format files on ${if (storage == Local) "the local file system" else "HDFS"}, with the Spark consumer" in {
      val output = folderFor(storage)
      copyTo(File(dataType, output), Some(storage), Some(Overwrite))
      rows(readAs(dataType, output)) shouldBe peopleRows
    }
  }

  it should "be copied to local files when the route names no storage" in {
    val output = folderFor(Local)
    copyTo(File(JSON, output), scala.None, Some(Overwrite))
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "be read whole by the Spark consumer, even when asked for the latest offset" in {
    val output = folderFor(Local)
    route(Route(sparkConsumer(peopleTopic, Latest), File(JSON, output), Some(Local), Some(Overwrite))) shouldBe a[Right[?, ?]]
    rows(readFiles("json", output)) shouldBe peopleRows
  }

  it should "be added to existing files with Append" in {
    val output = folderFor(Local)
    copyTo(File(JSON, output), Some(Local), Some(Overwrite))
    copyTo(File(JSON, output), Some(Local), Some(Append))
    rows(readFiles("json", output)) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  // Pending until fixed: each run writes under a sub-folder named after its own temporary folder
  // (`<output>/<uuid>`), so a save mode never meets the files of an earlier run: Overwrite and Ignore add files,
  // ErrorIfExists never refuses (ENHANCEMENTS_PLAN, P1-1).
  it should "replace existing files with Overwrite" in {
    pendingUntilFixed {
      val output = folderFor(Local)
      copyTo(File(JSON, output), Some(Local), Some(Overwrite))
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), firstThreeTopic)
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }
  }

  // Pending until fixed: the same: a new sub-folder per run, so there is never an existing output to refuse (P1-1).
  it should "not be copied over existing files with ErrorIfExists" in {
    pendingUntilFixed {
      val output = folderFor(Local)
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), firstThreeTopic)
      route(Route(sparkConsumer(peopleTopic), File(JSON, output), Some(Local), Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }
  }

  // Pending until fixed: the same: a new sub-folder per run, so nothing is ever ignored (P1-1).
  it should "leave existing files as they are with Ignore" in {
    pendingUntilFixed {
      val output = folderFor(Local)
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), firstThreeTopic)
      copyTo(File(JSON, output), Some(Local), Some(Ignore))
      rows(readFiles("json", output)) shouldBe peopleWith(1, 2, 3)
    }
  }

  // Pending until fixed: KafkaExtractor never deletes its temporary folder under `tmp-work-dir/kafka-extractor/`
  // (P1-3).
  it should "leave no temporary files behind after a route to files" in {
    pendingUntilFixed {
      val before = temporaryRuns
      copyTo(File(JSON, folderFor(Local)), Some(Local), Some(Overwrite))
      (temporaryRuns -- before) shouldBe empty
    }
  }

  // Spark consumer: databases -----------------------------------------------------------------------------------------

  it should "be copied to a Cassandra table" in {
    createPeopleTable("people_from_kafka")
    copyTo(Cassandra(Servers.keyspace, "people_from_kafka"), scala.None, Some(Append))
    rows(cassandraTable("people_from_kafka")) shouldBe peopleRows
  }

  it should "not be copied over a Cassandra table with Overwrite, which Cassandra can't do" in {
    createPeopleTable("people_kafka_kept")
    route(Route(sparkConsumer(peopleTopic), Cassandra(Servers.keyspace, "people_kafka_kept"), scala.None, Some(Overwrite))) shouldBe
      a[Left[?, ?]]
    rows(cassandraTable("people_kafka_kept")) shouldBe empty
  }

  it should "be copied to an empty Cassandra table with ErrorIfExists" in {
    createPeopleTable("people_kafka_error_empty")
    copyTo(Cassandra(Servers.keyspace, "people_kafka_error_empty"), scala.None, Some(ErrorIfExists))
    rows(cassandraTable("people_kafka_error_empty")) shouldBe peopleRows
  }

  it should "not be copied to a Cassandra table that has rows, with ErrorIfExists" in {
    createPeopleTable("people_kafka_error_full")
    val table = Cassandra(Servers.keyspace, "people_kafka_error_full")
    copyTo(table, scala.None, Some(Append), firstThreeTopic)
    route(Route(sparkConsumer(peopleTopic), table, scala.None, Some(ErrorIfExists))) shouldBe a[Left[?, ?]]
    rows(cassandraTable("people_kafka_error_full")) shouldBe peopleWith(1, 2, 3)
  }

  it should "leave a Cassandra table that has rows as it is, with Ignore" in {
    createPeopleTable("people_kafka_ignore_full")
    val table = Cassandra(Servers.keyspace, "people_kafka_ignore_full")
    copyTo(table, scala.None, Some(Append), firstThreeTopic)
    copyTo(table, scala.None, Some(Ignore))
    rows(cassandraTable("people_kafka_ignore_full")) shouldBe peopleWith(1, 2, 3)
  }

  it should "not be copied to a Cassandra table that doesn't exist" in {
    refused(Route(sparkConsumer(peopleTopic), Cassandra(Servers.keyspace, "no_such_table"), scala.None, Some(Append)))
  }

  it should "be copied to a PostgreSQL table" in {
    copyTo(Postgres("postgres", "people_from_kafka"), scala.None, Some(Overwrite))
    rows(postgresTable("people_from_kafka")) shouldBe peopleRows
  }

  it should "be added to a PostgreSQL table with Append" in {
    copyTo(Postgres("postgres", "people_kafka_appended"), scala.None, Some(Overwrite))
    copyTo(Postgres("postgres", "people_kafka_appended"), scala.None, Some(Append))
    rows(postgresTable("people_kafka_appended")) shouldBe peopleRows.flatMap(row => List(row, row))
  }

  it should "replace a PostgreSQL table's rows with Overwrite" in {
    copyTo(Postgres("postgres", "people_kafka_replaced"), scala.None, Some(Overwrite))
    copyTo(Postgres("postgres", "people_kafka_replaced"), scala.None, Some(Overwrite), firstThreeTopic)
    rows(postgresTable("people_kafka_replaced")) shouldBe peopleWith(1, 2, 3)
  }

  it should "not be copied to an existing PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres("postgres", "people_kafka_existing"), scala.None, Some(Overwrite), firstThreeTopic)
    route(Route(sparkConsumer(peopleTopic), Postgres("postgres", "people_kafka_existing"), scala.None, Some(ErrorIfExists))) shouldBe
      a[Left[?, ?]]
    rows(postgresTable("people_kafka_existing")) shouldBe peopleWith(1, 2, 3)
  }

  it should "be copied to a new PostgreSQL table with ErrorIfExists" in {
    copyTo(Postgres("postgres", "people_kafka_error_new"), scala.None, Some(ErrorIfExists))
    rows(postgresTable("people_kafka_error_new")) shouldBe peopleRows
  }

  it should "leave an existing PostgreSQL table as it is, with Ignore" in {
    copyTo(Postgres("postgres", "people_kafka_ignored"), scala.None, Some(Overwrite), firstThreeTopic)
    copyTo(Postgres("postgres", "people_kafka_ignored"), scala.None, Some(Ignore))
    rows(postgresTable("people_kafka_ignored")) shouldBe peopleWith(1, 2, 3)
  }

  // Pending until fixed: with HDFS storage, the records are staged locally at the `hdfs://` path, which then fails
  // with "Incomplete HDFS URI, no host" (P1-1).
  it should "be copied to a PostgreSQL table with HDFS storage, leaving no local folder named after HDFS" in {
    pendingUntilFixed {
      val stray = new LocalFile("hdfs:")
      FileUtils.deleteQuietly(stray)
      try {
        copyTo(Postgres("postgres", "people_kafka_hdfs_storage"), Some(HDFS), Some(Overwrite))
        rows(postgresTable("people_kafka_hdfs_storage")) shouldBe peopleRows
        stray.exists shouldBe false
      } finally FileUtils.deleteQuietly(stray)
    }
  }

  // Spark consumer: Elasticsearch -------------------------------------------------------------------------------------

  it should "be indexed into Elasticsearch, one document at a time" in {
    copyTo(Elasticsearch("people-from-kafka-one-by-one", bulkEnabled = false, scala.None), scala.None, scala.None)
    rowsOfJson(elasticDocuments("people-from-kafka-one-by-one")) shouldBe peopleRows
  }

  it should "be indexed into Elasticsearch, in bulk" in {
    copyTo(Elasticsearch("people-from-kafka-bulk", bulkEnabled = true, scala.None), scala.None, scala.None)
    rowsOfJson(elasticDocuments("people-from-kafka-bulk")) shouldBe peopleRows
  }

  it should "be added to the documents an index already has" in {
    val index = Elasticsearch("people-from-kafka-added", bulkEnabled = true, scala.None)
    copyTo(index, scala.None, scala.None, firstThreeTopic)
    copyTo(index, scala.None, scala.None, newTopic("four-five", peopleRecords.slice(3, 5)))
    rowsOfJson(elasticDocuments("people-from-kafka-added")) shouldBe peopleWith(1, 2, 3, 4, 5)
  }

  // Spark consumer: records are copied as they are --------------------------------------------------------------------

  // Pending until fixed: `DataFrames.jsonLines` calls `head()`, which throws on an empty topic ("head of empty
  // array") (P1-2).
  it should "succeed and write nothing when the topic is empty" in {
    pendingUntilFixed {
      val output = folderFor(Local)
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), newTopic("empty"))
      val written = if (new LocalFile(output).exists) FileUtils.listFiles(new LocalFile(output), Array("json"), true).asScala.toList else Nil
      written.flatMap(file => FileUtils.readLines(file, "UTF-8").asScala).filter(_.nonEmpty) shouldBe empty
    }
  }

  // Pending until fixed: the Spark consumer unwraps each record with `substring` and removes every backslash, so
  // `C:\temp` becomes `C:temp` (P1-2).
  it should "keep backslashes in values" in {
    pendingUntilFixed {
      val output = folderFor(Local)
      copyTo(File(JSON, output), Some(Local), Some(Overwrite), newTopic("backslash", List("""{"id":1.0,"path":"C:\\temp"}""")))
      readFiles("json", output).select("path").collect().map(_.getString(0)).toList shouldBe List("""C:\temp""")
    }
  }

  // Pending until fixed: the hand-built JSON is invalid for a nested object, and the bulk request's errors are not
  // checked: the route succeeds with nothing indexed (P1-1, P1-2).
  it should "keep numbers, booleans, nested objects and arrays as they are" in {
    pendingUntilFixed {
      val document = """{"id":1.0,"name":"Ada","score":1.5,"active":true,"address":{"city":"Paris","zip":"75001"},"tags":["a","b"]}"""
      copyTo(Elasticsearch("typed-from-kafka", bulkEnabled = true, scala.None), scala.None, scala.None, newTopic("typed", List(document)))
      elasticDocuments("typed-from-kafka").map(parse(_).toOption.get) shouldBe List(parse(document).toOption.get)
    }
  }

  // Continuous consumers ------------------------------------------------------------------------------------------------

  for ((consumerName, consumer) <- List("the Kafka consumer" -> kafkaConsumer, "the Kafka Streams consumer" -> streamsConsumer)) {
    def mode(topic: String, offset: Offset = Earliest) = consumer(topic, offset)

    it should s"be copied to local files by $consumerName, records published later included" in {
      val topic = newTopic("continuous", peopleRecords)
      val output = folderFor(Local)
      running(Route(mode(topic), File(JSON, output), Some(Local), Some(Append))) {
        eventually(rows(readFiles("json", output)) shouldBe peopleRows)
        publish(topic, latePeople)
        eventually(rows(readFiles("json", output)) shouldBe peopleRows ++ lateRows)
      }
    }

    // Pending until fixed: the continuous consumers send each batch (each record, for Kafka Streams) to the same
    // output folder with the route's save mode, so Overwrite keeps only the last batch (P1-1).
    it should s"keep every record with Overwrite, with $consumerName" in {
      pendingUntilFixed {
        val topic = newTopic("continuous-overwrite", peopleRecords)
        val output = folderFor(Local)
        running(Route(mode(topic), File(JSON, output), Some(Local), Some(Overwrite))) {
          eventually(rows(readFiles("json", output)) shouldBe peopleRows)
          publish(topic, latePeople)
          eventually(rows(readFiles("json", output)) shouldBe peopleRows ++ lateRows)
        }
      }
    }

    it should s"be copied to Parquet files on HDFS by $consumerName" in {
      val topic = newTopic("continuous-hdfs", peopleRecords)
      val output = folderFor(HDFS)
      running(Route(mode(topic), File(PARQUET(Some(Snappy)), output), Some(HDFS), Some(Append))) {
        eventually(rows(readFiles("parquet", output)) shouldBe peopleRows)
      }
    }

    it should s"consume only the records published after it started, with the latest offset, with $consumerName" in {
      val topic = newTopic("continuous-latest", peopleRecords)
      val output = folderFor(Local)
      running(Route(mode(topic, Latest), File(JSON, output), Some(Local), Some(Append))) {
        Thread.sleep(15000) // time to join the group and take the end of the topic as its position
        publish(topic, latePeople)
        eventually(rows(readFiles("json", output)) shouldBe lateRows)
      }
    }

    it should s"be copied to a Cassandra table by $consumerName" in {
      val topic = newTopic("continuous-cassandra", peopleRecords)
      val table = s"people_${if (consumerName.contains("Streams")) "streams" else "consumer"}_to_cassandra"
      createPeopleTable(table)
      running(Route(mode(topic), Cassandra(Servers.keyspace, table), scala.None, Some(Append))) {
        eventually(rows(cassandraTable(table)) shouldBe peopleRows)
      }
    }

    it should s"be copied to a PostgreSQL table by $consumerName" in {
      val topic = newTopic("continuous-postgres", peopleRecords)
      val table = s"people_${if (consumerName.contains("Streams")) "streams" else "consumer"}_to_postgres"
      running(Route(mode(topic), Postgres("postgres", table), scala.None, Some(Append))) {
        eventually(rows(postgresTable(table)) shouldBe peopleRows)
      }
    }

    for (bulk <- List(false, true))
      it should s"be indexed into Elasticsearch ${if (bulk) "in bulk" else "one document at a time"} by $consumerName" in {
        val topic = newTopic("continuous-elastic", peopleRecords)
        val index = unique("continuous-elastic")
        running(Route(mode(topic), Elasticsearch(index, bulkEnabled = bulk, scala.None), scala.None, scala.None)) {
          eventually(rowsOfJson(elasticDocuments(index)) shouldBe peopleRows)
        }
      }

    // Pending until fixed: the continuous consumers check the save mode only when a run sends records, in the
    // background: the route is accepted, and every run fails in the log (P1-1).
    it should s"not be started by $consumerName to files without a save mode" in {
      pendingUntilFixed {
        withEngine { route =>
          route(Route(mode(peopleTopic), File(JSON, folderFor(Local)), Some(Local), scala.None)) shouldBe a[Left[?, ?]]
        }
      }
    }

    // Pending until fixed: the same: the save mode is checked in the background, after the route was accepted (P1-1).
    it should s"not be started by $consumerName to Elasticsearch with a save mode" in {
      pendingUntilFixed {
        withEngine { route =>
          route(Route(mode(peopleTopic), Elasticsearch(unique("refused"), bulkEnabled = true, scala.None), scala.None, Some(Append))) shouldBe
            a[Left[?, ?]]
        }
      }
    }
  }

  // Another topic: mirrors ----------------------------------------------------------------------------------------------

  private def kafkaStreamsMirror(topic: String, offset: Offset) =
    Kafka(topic, Some(PureKafkaStreamsProducer(Servers.brokers, unique("mirror"), offset)))
  private def sparkMirror(topic: String, offset: Offset) = Kafka(topic, Some(SparkKafkaPluginStreamsProducer(Servers.brokers, offset)))

  for ((mirrorName, mirror) <- List("Kafka Streams" -> kafkaStreamsMirror, "Spark Structured Streaming" -> sparkMirror)) {
    it should s"be mirrored into another topic with $mirrorName, records published later included" in {
      val input = newTopic("mirror-in", peopleRecords)
      val output = newTopic("mirror-out")
      running(Route(mirror(input, Earliest), Kafka(output, scala.None), scala.None, scala.None)) {
        rowsOfJson(consume(output, 10, seconds = 120)) shouldBe peopleRows
        publish(input, latePeople)
        rowsOfJson(consume(output, 13, seconds = 120)) shouldBe peopleRows ++ lateRows
      }
    }

    it should s"mirror only the records published after it started, with the latest offset, with $mirrorName" in {
      val input = newTopic("mirror-latest-in", peopleRecords)
      val output = newTopic("mirror-latest-out")
      running(Route(mirror(input, Latest), Kafka(output, scala.None), scala.None, scala.None)) {
        Thread.sleep(20000) // time for the job to start and take the end of the topic as its position
        publish(input, latePeople)
        rowsOfJson(consume(output, 3, seconds = 120)) shouldBe lateRows
        consume(output, 4, seconds = 5) should have size 3
      }
    }

    it should s"not be mirrored with $mirrorName into a topic that doesn't exist" in {
      withEngine { route =>
        route(Route(mirror(peopleTopic, Earliest), Kafka("no-such-mirror-output", scala.None), scala.None, scala.None)) match {
          case Left(error) => error.getMessage should include("topic does not exist")
          case Right(_)    => fail("The mirror started")
        }
      }
      topicExists("no-such-mirror-output") shouldBe false
    }

    it should s"not be mirrored with $mirrorName from a topic that doesn't exist" in {
      val output = newTopic("mirror-no-input")
      withEngine { route =>
        route(Route(mirror("no-such-mirror-input", Earliest), Kafka(output, scala.None), scala.None, scala.None)) shouldBe a[Left[?, ?]]
      }
    }

    // Pending until fixed: a Kafka-to-Kafka mirror ignores the save mode instead of refusing it, as every other
    // route to Kafka does (P1-1).
    it should s"not be mirrored with $mirrorName with a save mode, and say none is allowed" in {
      pendingUntilFixed {
        val output = newTopic("mirror-save-mode")
        withEngine { route =>
          route(Route(mirror(peopleTopic, Earliest), Kafka(output, scala.None), scala.None, Some(Append))) match {
            case Left(error) => error.getMessage should include("must not be set")
            case Right(_)    => fail("The mirror started")
          }
        }
      }
    }
  }

  it should "not be mirrored with a consumer or a one-off producer mode" in {
    val output = newTopic("mirror-bad-mode")
    for (
      mode <- List[KafkaMode](
        SparkKafkaPluginConsumer(Servers.brokers, Earliest),
        PureKafkaConsumer(Servers.brokers, "group", Earliest),
        PureKafkaStreamsConsumer(Servers.brokers, "app", Earliest),
        PureKafkaProducer(Servers.brokers),
        SparkKafkaPluginProducer(Servers.brokers)
      )
    ) refused(Route(Kafka(peopleTopic, Some(mode)), Kafka(output, scala.None), scala.None, scala.None)) should
      include("not supported while mirroring")
    consume(output, 1, seconds = 5) shouldBe empty
  }

  it should "not be mirrored without a mode" in {
    refused(Route(Kafka(peopleTopic, scala.None), Kafka(newTopic("mirror-no-mode"), scala.None), scala.None, scala.None))
  }

  // Routes that must be refused -----------------------------------------------------------------------------------------

  it should "not be consumed without a mode" in {
    refused(Route(Kafka(peopleTopic, scala.None), File(JSON, folderFor(Local)), Some(Local), Some(Overwrite))) should
      include("needs a Kafka consumer mode")
  }

  it should "not be consumed with a producer mode" in {
    for (
      mode <- List[KafkaMode](
        PureKafkaProducer(Servers.brokers),
        SparkKafkaPluginProducer(Servers.brokers),
        PureKafkaStreamsProducer(Servers.brokers, "app", Earliest),
        SparkKafkaPluginStreamsProducer(Servers.brokers, Earliest)
      )
    ) refused(Route(Kafka(peopleTopic, Some(mode)), File(JSON, folderFor(Local)), Some(Local), Some(Overwrite))) should
      include("not supported while consuming")
  }

  it should "not be consumed from a topic that doesn't exist, whatever the consumer" in {
    withEngine { route =>
      for (mode <- List(sparkConsumer, kafkaConsumer, streamsConsumer).map(_("no-such-topic", Earliest)))
        route(Route(mode, File(JSON, folderFor(Local)), Some(Local), Some(Overwrite))) match {
          case Left(error) => error.getMessage should include("topic does not exist")
          case Right(_)    => fail(s"The route from $mode started")
        }
    }
    topicExists("no-such-topic") shouldBe false
  }

  it should "not be copied to files without a save mode, and say one is needed" in {
    val output = folderFor(Local)
    refused(Route(sparkConsumer(peopleTopic), File(JSON, output), Some(Local), scala.None)) should include("must be set")
    new LocalFile(output).exists shouldBe false
  }

  it should "not be copied to a database without a save mode, and say one is needed" in {
    refused(Route(sparkConsumer(peopleTopic), Postgres("postgres", "people_kafka_no_mode"), scala.None, scala.None)) should
      include("must be set")
    refused(Route(sparkConsumer(peopleTopic), Cassandra(Servers.keyspace, "people_kafka_no_mode"), scala.None, scala.None)) should
      include("must be set")
  }

  it should "not be indexed into Elasticsearch with a save mode, and say none is allowed" in {
    refused(Route(sparkConsumer(peopleTopic), Elasticsearch("people-kafka-save-mode", bulkEnabled = true, scala.None), scala.None, Some(Overwrite))) should
      include("must not be set")
    elasticDocuments("people-kafka-save-mode") shouldBe empty
  }

  it should "not be indexed into an index Elasticsearch rejects" in {
    refused(Route(sparkConsumer(peopleTopic), Elasticsearch("Rejected-Uppercase", bulkEnabled = false, scala.None), scala.None, scala.None))
  }
}
