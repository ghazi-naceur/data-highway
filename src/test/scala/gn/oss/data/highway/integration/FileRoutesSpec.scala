package gn.oss.data.highway.integration

import java.nio.file.{Files, Paths}

import gn.oss.data.highway.models.*
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/**
  * Every route that starts from files, run through the application's `Dispatcher` against real servers in Docker
  * ([[Servers]]): files on the local file system or on HDFS, to files on the same file system, Cassandra, PostgreSQL,
  * Elasticsearch and Kafka.
  *
  * Each test runs its route on a fresh copy of the test datasets. A route that succeeds must deliver the data, empty
  * the input folder and move each dataset to the `processed` folder next to it. A route that fails must keep every
  * dataset it didn't write in the input folder; a request that is refused must not touch the files at all.
  */
class FileRoutesSpec extends AnyFlatSpec with Matchers with IntegrationSpec {

  /** The folders of one route run: `input` holds a copy of the datasets; `output` is where file routes write. */
  private case class RouteRun(storage: Storage, root: String, datasets: List[String]) {
    val input = s"$root/input"
    val output = s"$root/output"
    val processed = s"$root/processed"
  }

  /** Copies datasets of `src/test/resources/data/<format>/input` to a new run folder on `storage`. */
  private def stage(storage: Storage, format: String, datasets: List[String]): RouteRun = {
    val root = storage match {
      case Local => localFolder()
      case HDFS  => hdfsFolder()
    }
    val run = RouteRun(storage, root, datasets)
    for (dataset <- datasets) {
      val source = Paths.get(s"src/test/resources/data/$format/input/$dataset")
      storage match {
        case Local => FileUtils.copyDirectory(source.toFile, Paths.get(run.input, dataset).toFile)
        case HDFS  => Servers.hdfsFs.copyFromLocalFile(false, true, new Path(source.toUri), new Path(s"${run.input}/$dataset"))
      }
    }
    run
  }

  private def children(storage: Storage, folder: String): List[String] =
    storage match {
      case Local => Option(new java.io.File(folder).listFiles).toList.flatten.map(_.getName)
      case HDFS  => hdfsChildren(folder)
    }

  /** Runs the route; then the input folder must be empty, and every dataset must have moved to `processed`. */
  private def runRoute(run: RouteRun, output: Output, saveMode: Option[Consistency], inputType: DataType): Unit = {
    route(Route(File(inputType, run.input), output, Some(run.storage), saveMode)) shouldBe a[Right[?, ?]]
    children(run.storage, run.input) shouldBe empty
    children(run.storage, run.processed) should contain theSameElementsAs run.datasets
  }


  /** Runs a route that must fail; then every dataset must still be in `input`, and none in `processed`. */
  private def failsKeepingInput(run: RouteRun, output: Output, saveMode: Option[Consistency], inputType: DataType): String = {
    val message = refused(Route(File(inputType, run.input), output, Some(run.storage), saveMode))
    children(run.storage, run.input) should contain theSameElementsAs run.datasets
    children(run.storage, run.processed) shouldBe empty
    message
  }

  /** A dataset whose only file is not what its name says: Spark can't read it as Parquet. */
  private val broken = "zz-broken"

  private def addBrokenDataset(run: RouteRun): RouteRun = {
    val file = s"${run.input}/$broken/part-00000.parquet"
    run.storage match {
      case Local =>
        Files.createDirectories(Paths.get(run.input, broken))
        Files.writeString(Paths.get(file), "not parquet")
      case HDFS =>
        val out = Servers.hdfsFs.create(new Path(file))
        try out.write("not parquet".getBytes) finally out.close()
    }
    run.copy(datasets = run.datasets :+ broken)
  }

  /** The sub-folders that still hold files. */
  private def datasetsIn(storage: Storage, folder: String): List[String] =
    children(storage, folder).filter { dataset =>
      storage match {
        case Local => Option(new java.io.File(s"$folder/$dataset").listFiles).exists(_.exists(_.isFile))
        case HDFS  => Servers.hdfsFs.listFiles(new Path(s"$folder/$dataset"), true).hasNext
      }
    }

  private def mkdirs(storage: Storage, folder: String): Unit =
    storage match {
      case Local => Files.createDirectories(Paths.get(folder))
      case HDFS  => Servers.hdfsFs.mkdirs(new Path(folder))
    }

  /** The ids of each people dataset. */
  private val idsOf = Map("mock-data-1" -> (1 to 5).map(_.toDouble).toList, "mock-data-2" -> (6 to 10).map(_.toDouble).toList)

  private def postgresTable(table: String) = run(routeFrames.load(PostgresDB("postgres", table), ""))

  // Routes ------------------------------------------------------------------------------------------------------------

  for (storage <- List(Local, HDFS)) {
    val name = storage.toString.toLowerCase
    val files = if (storage == Local) "Local files" else "HDFS files"

    files should "convert JSON datasets to Parquet files" in {
      val run = stage(storage, "json", people)
      runRoute(run, File(PARQUET(Some(Snappy)), run.output), Some(Overwrite), JSON)
      ids(readFiles("parquet", run.output)) shouldBe allIds
      children(storage, run.output) should contain theSameElementsAs people // one output folder per dataset
    }

    it should "convert CSV datasets to Avro files" in {
      val run = stage(storage, "csv", people)
      runRoute(run, File(AVRO, run.output), Some(Overwrite), CSV(inferSchema = true, header = true, separator = ";"))
      ids(readFiles("avro", run.output)) shouldBe allIds
    }

    it should "convert XLSX files to JSON files" in {
      val run = stage(storage, "xlsx", List("folder1", "folder2"))
      // XLSX datasets are files, read one by one: the expected rows are those of each input file.
      val expected = children(storage, run.input)
        .flatMap(folder => children(storage, s"${run.input}/$folder").map(file => s"${run.input}/$folder/$file"))
        .flatMap(file => ids(this.run(routeFrames.load(XLSX, file)).toOption.get))
        .sorted
      expected should not be empty
      runRoute(run, File(JSON, run.output), Some(Overwrite), XLSX)
      ids(readFiles("json", run.output)) shouldBe expected
    }

    it should "insert the rows into a Cassandra table" in {
      val table = s"persons_$name"
      createPeopleTable(table)
      val run = stage(storage, "json", people)
      runRoute(run, Cassandra(Servers.keyspace, table), Some(Append), JSON)
      ids(cassandraTable(table)) shouldBe allIds
    }

    it should "insert the rows into a PostgreSQL table" in {
      val table = s"persons_$name"
      val run = stage(storage, "parquet", people)
      runRoute(run, Postgres("postgres", table), Some(Append), PARQUET(scala.None))
      ids(this.run(routeFrames.load(PostgresDB("postgres", table), "")).toOption.get) shouldBe allIds
    }

    it should "index the rows into Elasticsearch, one document at a time" in {
      val index = s"persons-$name-one-by-one"
      val run = stage(storage, "avro", people)
      runRoute(run, Elasticsearch(index, bulkEnabled = false, scala.None), scala.None, AVRO)
      elasticIds(index) shouldBe allIds
    }

    it should "index the rows into Elasticsearch, in bulk" in {
      val index = s"persons-$name-bulk"
      val run = stage(storage, "orc", people)
      runRoute(run, Elasticsearch(index, bulkEnabled = true, scala.None), scala.None, ORC(scala.None))
      elasticIds(index) shouldBe allIds
    }

    it should "publish the rows to Kafka with a Kafka producer" in {
      val topic = s"persons-$name-producer"
      createTopic(topic)
      val run = stage(storage, "json", people)
      runRoute(run, Kafka(topic, Some(PureKafkaProducer(Servers.brokers))), scala.None, JSON)
      idsOfJson(consume(topic, 10)) shouldBe allIds
    }

    it should "publish the rows to Kafka with Spark's Kafka writer" in {
      val topic = s"persons-$name-spark"
      createTopic(topic)
      val run = stage(storage, "json", people)
      runRoute(run, Kafka(topic, Some(SparkKafkaPluginProducer(Servers.brokers))), scala.None, JSON)
      idsOfJson(consume(topic, 10)) shouldBe allIds
    }

    // A failed route keeps what it didn't write: nothing is deleted, or archived to `processed`, unless written.

    it should "keep the input files when the Cassandra table doesn't exist" in {
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Cassandra(Servers.keyspace, s"no_such_table_$name"), Some(Append), JSON)
    }

    it should "keep the input files when Cassandra refuses Overwrite" in {
      val table = s"persons_overwrite_$name"
      createPeopleTable(table)
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Cassandra(Servers.keyspace, table), Some(Overwrite), JSON)
      cassandraTable(table).count() shouldBe 0
    }

    it should "keep the input files when the rows don't fit the Cassandra table" in {
      val table = s"persons_narrow_$name"
      cql(s"CREATE TABLE ${Servers.keyspace}.$table (id double PRIMARY KEY, first_name text)") // no email, gender...
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Cassandra(Servers.keyspace, table), Some(Append), JSON)
    }

    it should "keep the input files when the PostgreSQL table exists, with ErrorIfExists" in {
      val table = s"persons_existing_$name"
      this.run(routeFrames.save(peopleFrame, PostgresDB("postgres", table), "", org.apache.spark.sql.SaveMode.Overwrite)) shouldBe a[Right[?, ?]]
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Postgres("postgres", table), Some(ErrorIfExists), JSON)
      postgresTable(table).map(ids) shouldBe Right(allIds)
    }

    it should "keep the input files when the output folder exists, with ErrorIfExists" in {
      val run = stage(storage, "json", people)
      people.foreach(dataset => mkdirs(storage, s"${run.output}/$dataset"))
      failsKeepingInput(run, File(PARQUET(scala.None), run.output), Some(ErrorIfExists), JSON)
    }

    it should "keep the input files when Elasticsearch rejects the index, one document at a time" in {
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Elasticsearch(s"Rejected-Uppercase-$name", bulkEnabled = false, scala.None), scala.None, JSON)
    }

    // Pending until fixed: a bulk request's per-document errors are not checked (ENHANCEMENTS_PLAN, P1-1), so the route
    // reports success, and archives the files, when Elasticsearch rejects every document.
    it should "keep the input files when Elasticsearch rejects the index, in bulk" in {
      pendingUntilFixed {
        val run = stage(storage, "json", people)
        failsKeepingInput(run, Elasticsearch(s"Rejected-Uppercase-Bulk-$name", bulkEnabled = true, scala.None), scala.None, JSON)
      }
    }

    it should "keep the input files when the Kafka topic doesn't exist" in {
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Kafka(s"no-such-topic-$name", Some(PureKafkaProducer(Servers.brokers))), scala.None, JSON)
      topicExists(s"no-such-topic-$name") shouldBe false
    }

    it should "keep a dataset it can't read, and archive only the datasets it wrote" in {
      val table = s"persons_partial_$name"
      val run = addBrokenDataset(stage(storage, "parquet", people))
      refused(Route(File(PARQUET(scala.None), run.input), Postgres("postgres", table), Some(storage), Some(Append)))
      // On HDFS a dataset's files move one by one, leaving its folder empty in `input`: count the folders with files.
      val (input, processed) = (datasetsIn(storage, run.input), datasetsIn(storage, run.processed))
      input should contain(broken)
      (input ++ processed) should contain theSameElementsAs run.datasets // nothing lost, nothing in both
      val written = processed.flatMap(idsOf).sorted
      if (written.isEmpty) postgresTable(table).map(ids).getOrElse(Nil) shouldBe empty
      else postgresTable(table).map(ids) shouldBe Right(written)
    }

    // Requests that must be refused, before anything is read or written

    it should "be refused without a save mode, to files and databases" in {
      val run = stage(storage, "json", people)
      failsKeepingInput(run, File(PARQUET(scala.None), run.output), scala.None, JSON) should include("must be set")
      failsKeepingInput(run, Postgres("postgres", s"persons_no_mode_$name"), scala.None, JSON) should include("must be set")
      failsKeepingInput(run, Cassandra(Servers.keyspace, s"persons_no_mode_$name"), scala.None, JSON) should include("must be set")
    }

    it should "be refused with a save mode, to Elasticsearch and Kafka" in {
      val topic = s"persons-save-mode-$name"
      createTopic(topic)
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Elasticsearch(s"persons-save-mode-$name", bulkEnabled = true, scala.None), Some(Overwrite), JSON) should
        include("must not be set")
      failsKeepingInput(run, Kafka(topic, Some(PureKafkaProducer(Servers.brokers))), Some(Append), JSON) should include("must not be set")
      elasticDocuments(s"persons-save-mode-$name") shouldBe empty
      consume(topic, 1, seconds = 5) shouldBe empty
    }

    it should "be refused without a Kafka producer mode" in {
      val topic = s"persons-no-mode-$name"
      createTopic(topic)
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Kafka(topic, scala.None), scala.None, JSON) should include("needs a Kafka producer mode")
    }

    it should "be refused with a Kafka consumer mode" in {
      val topic = s"persons-consumer-mode-$name"
      createTopic(topic)
      val run = stage(storage, "json", people)
      failsKeepingInput(run, Kafka(topic, Some(SparkKafkaPluginConsumer(Servers.brokers, Earliest))), scala.None, JSON) should
        include("not supported")
      consume(topic, 1, seconds = 5) shouldBe empty
    }

    // Input folders

    it should "fail, naming the folder, when the input folder doesn't exist" in {
      val missing = s"${if (storage == Local) localFolder() else hdfsFolder()}/no-such-folder"
      refused(Route(File(JSON, missing), File(PARQUET(scala.None), s"$missing-output"), Some(storage), Some(Overwrite))) should
        include("no-such-folder")
    }

    it should "succeed and write nothing when the input folder is empty" in {
      val run = stage(storage, "json", Nil)
      mkdirs(storage, run.input)
      route(Route(File(JSON, run.input), File(PARQUET(scala.None), run.output), Some(storage), Some(Overwrite))) shouldBe a[Right[?, ?]]
      children(storage, run.output) shouldBe empty
    }
  }

  "Files" should "be refused without a storage, whatever the output" in {
    val run = stage(Local, "json", people)
    def withoutStorage(output: Output, saveMode: Option[Consistency]) =
      refused(Route(File(JSON, run.input), output, scala.None, saveMode))
    withoutStorage(File(PARQUET(scala.None), run.output), Some(Overwrite)) should include("'Storage' and 'Consistency' properties must be set")
    withoutStorage(Postgres("postgres", "persons_no_storage"), Some(Append)) should include("'Storage' and 'Consistency' properties must be set")
    withoutStorage(Cassandra(Servers.keyspace, "persons_no_storage"), Some(Append)) should include("'Storage' and 'Consistency' properties must be set")
    withoutStorage(Elasticsearch("persons-no-storage", bulkEnabled = true, scala.None), scala.None) should include("'Storage' property must be set")
    withoutStorage(Kafka("persons-no-storage", Some(PureKafkaProducer(Servers.brokers))), scala.None) should include("'Storage' property must be set")
    children(Local, run.input) should contain theSameElementsAs people
  }
}
