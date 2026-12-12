package gn.oss.data.highway.integration

import java.nio.file.Paths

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
  * Each test runs its route on a fresh copy of the test datasets, then checks that the data arrived, and that the
  * route emptied the input folder and moved each dataset to the `processed` folder next to it.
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
  }
}
