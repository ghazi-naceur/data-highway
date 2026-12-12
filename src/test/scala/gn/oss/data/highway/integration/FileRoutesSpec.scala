package gn.oss.data.highway.integration

import java.net.URI
import java.nio.file.{Files, Path as LocalPath, Paths}
import java.time.Duration
import java.util.{Collections, Properties, UUID}

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.std.{Dispatcher as EffectDispatcher, Supervisor}
import cats.effect.unsafe.implicits.global
import com.sksamuel.elastic4s.{ElasticClient, ElasticProperties}
import com.sksamuel.elastic4s.http.JavaClient
import gn.oss.data.highway.DataHighway
import gn.oss.data.highway.algebras.{DataFrames, Elastic, HdfsFiles, Jobs, KafkaClient, Workspace}
import gn.oss.data.highway.configs.{CassandraConfigs, HadoopConfigs, PostgresConfigs}
import gn.oss.data.highway.engine.Dispatcher
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.*
import gn.oss.data.highway.utils.CassandraStore
import org.apache.commons.io.FileUtils
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.utility.DockerImageName

/**
  * Every route that starts from files, run through the application's `Dispatcher` against real servers in Docker:
  * files on the local file system or on HDFS, to files on the same file system, Cassandra, PostgreSQL,
  * Elasticsearch and Kafka.
  *
  * Each test runs its route on a fresh copy of the test datasets, then checks that the data arrived, and that the
  * route emptied the input folder and moved each dataset to the `processed` folder next to it.
  */
class FileRoutesSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with TestHelper {

  // Servers -----------------------------------------------------------------------------------------------------------

  private class Server(image: String) extends GenericContainer[Server](DockerImageName.parse(image))

  private val cassandraServer = new Server("cassandra:5.0")
    .withExposedPorts(9042)
    .withEnv("MAX_HEAP_SIZE", "512M")
    .withEnv("HEAP_NEWSIZE", "128M")
    .waitingFor(Wait.forLogMessage(".*Starting listening for CQL clients.*", 1))
    .withStartupTimeout(Duration.ofMinutes(4))

  private val elasticServer = new Server("elasticsearch:8.19.26")
    .withExposedPorts(9200)
    .withEnv("discovery.type", "single-node")
    .withEnv("xpack.security.enabled", "false")
    .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
    .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow").forPort(9200))
    .withStartupTimeout(Duration.ofMinutes(4))

  private val postgresPassword = "data-highway"
  private val postgresServer = new Server("postgres:19-alpine")
    .withExposedPorts(5432)
    .withEnv("POSTGRES_PASSWORD", postgresPassword)
    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2))
    .withStartupTimeout(Duration.ofMinutes(2))

  // Kafka 4 broker, Kafka 3.9 client: the pairing the README promises.
  private val kafkaServer = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.4.0"))

  private val hdfsServer = new HdfsContainer

  // The engine, wired to the servers ----------------------------------------------------------------------------------

  private lazy val cassandraConf = CassandraConfigs(cassandraServer.getHost, cassandraServer.getMappedPort(9042).toString, "datacenter1")
  private lazy val postgresConf =
    PostgresConfigs(s"jdbc:postgresql://${postgresServer.getHost}", postgresServer.getMappedPort(5432).toString, "postgres", postgresPassword)
  private lazy val brokers = kafkaServer.getBootstrapServers
  private lazy val esClient =
    ElasticClient(JavaClient(ElasticProperties(s"http://${elasticServer.getHost}:${elasticServer.getMappedPort(9200)}")))
  private lazy val hdfsFs = FileSystem.newInstance(new URI(hdfsServer.uri), new Configuration())

  private lazy val routeFrames = DataFrames.make[IO](spark, postgresConf, cassandraConf)

  // The engine's background-job and callback runners, released after all tests.
  private lazy val (supervisor, releaseSupervisor) = Supervisor[IO](await = false).allocated.unsafeRunSync()
  private lazy val (effectDispatcher, releaseDispatcher) = EffectDispatcher.sequential[IO].allocated.unsafeRunSync()

  private lazy val dispatcher: Dispatcher[IO] = DataHighway.engine[IO](
    localFiles,
    HdfsFiles.make[IO](hdfsFs, hdfsServer.uri),
    routeFrames,
    Elastic.make[IO](esClient),
    KafkaClient.make[IO](effectDispatcher),
    Workspace.make[IO](config.app, HadoopConfigs(s"hdfs://${hdfsServer.host}", hdfsServer.port.toString)),
    Jobs.make[IO](supervisor)
  )

  override def beforeAll(): Unit = {
    Startables.deepStart(cassandraServer, elasticServer, postgresServer, kafkaServer, hdfsServer).join()
    val session = CassandraStore.openSession(cassandraConf)
    try session.execute("CREATE KEYSPACE dh WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
    finally session.close()
  }

  override def afterAll(): Unit = {
    (releaseDispatcher >> releaseSupervisor).attempt.unsafeRunSync()
    esClient.close()
    hdfsFs.close()
    List(cassandraServer, elasticServer, postgresServer, kafkaServer, hdfsServer).foreach(_.stop())
    localRuns.foreach(run => FileUtils.deleteDirectory(run.toFile))
  }

  // Test data ---------------------------------------------------------------------------------------------------------

  /** The two datasets every format has: people 1 to 5, and 6 to 10. */
  private val people = List("mock-data-1", "mock-data-2")
  private val allIds = (1 to 10).map(_.toDouble).toList

  /** The folders of one route run: `input` holds a copy of the datasets; `output` is where file routes write. */
  private case class RouteRun(storage: Storage, root: String, datasets: List[String]) {
    val input = s"$root/input"
    val output = s"$root/output"
    val processed = s"$root/processed"
  }

  private val localRuns = scala.collection.mutable.ListBuffer.empty[LocalPath]

  /** Copies datasets of `src/test/resources/data/<format>/input` to a new run folder on `storage`. */
  private def stage(storage: Storage, format: String, datasets: List[String]): RouteRun = {
    val root = storage match {
      case Local =>
        val folder = Files.createTempDirectory("data-highway-routes")
        localRuns += folder
        folder.toString
      case HDFS => s"${hdfsServer.uri}/routes/${UUID.randomUUID()}"
    }
    val run = RouteRun(storage, root, datasets)
    for (dataset <- datasets) {
      val source = Paths.get(s"src/test/resources/data/$format/input/$dataset")
      storage match {
        case Local => FileUtils.copyDirectory(source.toFile, Paths.get(run.input, dataset).toFile)
        case HDFS  => hdfsFs.copyFromLocalFile(false, true, new Path(source.toUri), new Path(s"${run.input}/$dataset"))
      }
    }
    run
  }

  private def children(storage: Storage, folder: String): List[String] =
    storage match {
      case Local => Option(new java.io.File(folder).listFiles).toList.flatten.map(_.getName)
      case HDFS  => if (hdfsFs.exists(new Path(folder))) hdfsFs.listStatus(new Path(folder)).toList.map(_.getPath.getName) else Nil
    }

  /** Runs the route; then the input folder must be empty, and every dataset must have moved to `processed`. */
  private def runRoute(run: RouteRun, output: Output, saveMode: Option[Consistency], inputType: DataType): Unit = {
    val response = this.run(dispatcher(Route(File(inputType, run.input), output, Some(run.storage), saveMode)))
    response shouldBe a[Right[?, ?]]
    children(run.storage, run.input) shouldBe empty
    children(run.storage, run.processed) should contain theSameElementsAs run.datasets
  }

  /** The `id` column, as sorted doubles. */
  private def ids(frame: DataFrame): List[Double] =
    frame.select(col("id").cast("double")).collect().toList.map(_.getDouble(0)).sorted

  private def idsOfJson(lines: Iterable[String]): List[Double] =
    lines.toList.map(line => io.circe.parser.parse(line).flatMap(_.hcursor.get[Double]("id")).toOption.get).sorted

  /** Every file of a format under a folder, whatever the sub-folders the route made. */
  private def readFiles(format: String, folder: String): DataFrame =
    spark.read.option("recursiveFileLookup", "true").format(format).load(folder)

  private def createTopic(topic: String): Unit = {
    val admin = AdminClient.create(Map[String, AnyRef](AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers).asJava)
    try admin.createTopics(Collections.singletonList(new NewTopic(topic, 1, 1.toShort))).all().get()
    finally admin.close()
  }

  /** Reads a topic from the start until `expected` records arrive, or 60 seconds pass. */
  private def consume(topic: String, expected: Int): List[String] = {
    val properties = new Properties()
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers)
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, s"check-${UUID.randomUUID()}")
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    val consumer = new KafkaConsumer[String, String](properties, new StringDeserializer, new StringDeserializer)
    try {
      consumer.subscribe(Collections.singletonList(topic))
      val deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos
      var values = List.empty[String]
      while (values.size < expected && System.nanoTime() < deadline)
        values ++= consumer.poll(Duration.ofMillis(500)).asScala.map(_.value())
      values
    } finally consumer.close()
  }

  private def elasticIds(index: String): List[Double] = {
    import com.sksamuel.elastic4s.ElasticDsl.*
    esClient.execute(refreshIndex(index)).await
    val hits = esClient.execute(search(index).matchAllQuery().size(100)).await.result.hits.hits.toList
    idsOfJson(hits.map(_.sourceAsString))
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
      val session = CassandraStore.openSession(cassandraConf)
      try session.execute(
        s"CREATE TABLE dh.$table (id double PRIMARY KEY, first_name text, last_name text, email text, gender text, ip_address text)"
      )
      finally session.close()
      val run = stage(storage, "json", people)
      runRoute(run, Cassandra("dh", table), Some(Append), JSON)
      ids(CassandraStore.load(spark, cassandraConf, "dh", table)) shouldBe allIds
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
      runRoute(run, Kafka(topic, Some(PureKafkaProducer(brokers))), scala.None, JSON)
      idsOfJson(consume(topic, 10)) shouldBe allIds
    }

    it should "publish the rows to Kafka with Spark's Kafka writer" in {
      val topic = s"persons-$name-spark"
      createTopic(topic)
      val run = stage(storage, "json", people)
      runRoute(run, Kafka(topic, Some(SparkKafkaPluginProducer(brokers))), scala.None, JSON)
      idsOfJson(consume(topic, 10)) shouldBe allIds
    }
  }
}
