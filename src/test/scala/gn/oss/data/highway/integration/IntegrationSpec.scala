package gn.oss.data.highway.integration

import java.nio.file.{Files, Path as LocalPath}
import java.time.Duration
import java.util.{Collections, Properties, UUID}

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import cats.effect.std.{Dispatcher as EffectDispatcher, Supervisor}
import cats.effect.unsafe.implicits.global
import gn.oss.data.highway.DataHighway
import gn.oss.data.highway.algebras.{DataFrames, Elastic, HdfsFiles, Jobs, KafkaClient, Workspace}
import gn.oss.data.highway.engine.Dispatcher
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.{Channel, DataHighwaySuccessResponse}
import gn.oss.data.highway.utils.CassandraStore
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.Path
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{StringDeserializer, StringSerializer}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.scalatest.{BeforeAndAfterAll, Suite}

/**
  * The application's engine wired to the [[Servers]], and what the integration specs check the servers with.
  * Routes run through the engine's `Dispatcher`, as they do behind the REST API.
  */
trait IntegrationSpec extends TestHelper with BeforeAndAfterAll { this: Suite =>

  lazy val routeFrames: DataFrames[IO] = DataFrames.make[IO](spark, Servers.postgresConf, Servers.cassandraConf)

  // The engine's background-job and callback runners, released after the spec.
  private lazy val (supervisor, releaseSupervisor) = Supervisor[IO](await = false).allocated.unsafeRunSync()
  private lazy val (effectDispatcher, releaseDispatcher) = EffectDispatcher.sequential[IO].allocated.unsafeRunSync()

  lazy val dispatcher: Dispatcher[IO] = DataHighway.engine[IO](
    localFiles,
    HdfsFiles.make[IO](Servers.hdfsFs, Servers.hdfsUri),
    routeFrames,
    Elastic.make[IO](Servers.esClient),
    KafkaClient.make[IO](effectDispatcher),
    Workspace.make[IO](config.app, Servers.hadoopConf),
    Jobs.make[IO](supervisor)
  )

  /** Runs a route or an operation, giving its error as a `Left`. */
  def route(channel: Channel): Either[Throwable, DataHighwaySuccessResponse] = run(dispatcher(channel))

  /**
    * Runs `body` with an engine of its own, given as its `route` function. The background jobs the engine starts
    * (continuous consumers, mirrors) are stopped when `body` returns, so they can't outlive the test.
    */
  def withEngine[A](body: (Channel => Either[Throwable, DataHighwaySuccessResponse]) => A): A = {
    val runners = for {
      callbacks <- EffectDispatcher.sequential[IO]
      jobs <- Supervisor[IO](await = false) // released first: its jobs may still call back through `callbacks`
    } yield (jobs, callbacks)
    val ((jobs, callbacks), release) = runners.allocated.unsafeRunSync()
    val engine = DataHighway.engine[IO](
      localFiles,
      HdfsFiles.make[IO](Servers.hdfsFs, Servers.hdfsUri),
      routeFrames,
      Elastic.make[IO](Servers.esClient),
      KafkaClient.make[IO](callbacks),
      Workspace.make[IO](config.app, Servers.hadoopConf),
      Jobs.make[IO](jobs)
    )
    try body(channel => run(engine(channel)))
    finally release.unsafeRunSync()
  }

  /** Runs a route that must fail, and gives the error's message. */
  def refused(channel: Channel): String =
    route(channel) match {
      case Left(error)     => String.valueOf(error.getMessage)
      case Right(response) => throw new AssertionError(s"Expected the route to fail, but it answered $response")
    }

  override def beforeAll(): Unit = {
    super.beforeAll()
    Servers.start()
  }

  override def afterAll(): Unit = {
    (releaseDispatcher >> releaseSupervisor).attempt.unsafeRunSync()
    localFolders.foreach(folder => FileUtils.deleteDirectory(folder.toFile))
    super.afterAll()
  }

  // Data --------------------------------------------------------------------------------------------------------------

  /** The two datasets every format has in `src/test/resources/data/<format>/input`: people 1 to 5, and 6 to 10. */
  val people: List[String] = List("mock-data-1", "mock-data-2")
  val allIds: List[Double] = (1 to 10).map(_.toDouble).toList

  /** The ten people, from the JSON test datasets. */
  def peopleFrame: DataFrame = spark.read.json(people.map(dataset => s"${jsonFolder}input/$dataset")*)

  /** The `id` column, as sorted doubles. */
  def ids(frame: DataFrame): List[Double] =
    frame.select(col("id").cast("double")).collect().toList.map(_.getDouble(0)).sorted

  /** The columns of the people datasets. */
  val columns: List[String] = List("id", "first_name", "last_name", "email", "gender", "ip_address")

  /** Whole rows: the [[columns]] as text (a number as a double: `1.0`; null as null), sorted by id. */
  def rows(frame: DataFrame): List[List[String]] =
    frame
      .select(columns.map(name => col(name).cast("string"))*)
      .collect()
      .toList
      .map(row => columns.indices.toList.map(i => Option(row.get(i)).map(_.toString).orNull))
      .map(values => values.updated(0, values.head.toDouble.toString))
      .sortBy(_.head.toDouble)

  /** Whole rows of JSON documents, as [[rows]] gives them. */
  def rowsOfJson(lines: Iterable[String]): List[List[String]] =
    lines.toList
      .map { line =>
        val document = io.circe.parser.parse(line).toOption.get.hcursor
        columns.map { name =>
          document.downField(name).focus.filterNot(_.isNull).map(json => json.asString.getOrElse(json.asNumber.get.toDouble.toString)).orNull
        }
      }
      .map(values => values.updated(0, values.head.toDouble.toString)) // an id written as text ("1") reads as 1.0
      .sortBy(_.head.toDouble)

  /** The ten people, as [[rows]]. */
  lazy val peopleRows: List[List[String]] = rows(peopleFrame)

  /** The `id` field of JSON documents, as sorted doubles. */
  def idsOfJson(lines: Iterable[String]): List[Double] =
    lines.toList.map(line => io.circe.parser.parse(line).flatMap(_.hcursor.get[Double]("id")).toOption.get).sorted

  /** Every file of a format under a folder (local or `hdfs://`), whatever the sub-folders. */
  def readFiles(format: String, folder: String): DataFrame =
    spark.read.option("recursiveFileLookup", "true").format(format).load(folder)

  // Folders -----------------------------------------------------------------------------------------------------------

  private val localFolders = scala.collection.mutable.ListBuffer.empty[LocalPath]

  /** A new local folder, deleted after the spec. */
  def localFolder(): String = {
    val folder = Files.createTempDirectory("data-highway-it")
    localFolders += folder
    folder.toString
  }

  /** A new folder URI on HDFS. */
  def hdfsFolder(): String = s"${Servers.hdfsUri}/it/${UUID.randomUUID()}"

  def hdfsChildren(folder: String): List[String] =
    if (Servers.hdfsFs.exists(new Path(folder))) Servers.hdfsFs.listStatus(new Path(folder)).toList.map(_.getPath.getName)
    else Nil

  // Cassandra ---------------------------------------------------------------------------------------------------------

  def cql(statement: String): Unit = {
    val session = CassandraStore.openSession(Servers.cassandraConf)
    try session.execute(statement)
    finally session.close()
  }

  /** A table in the [[Servers.keyspace]] with the columns of the people datasets. */
  def createPeopleTable(table: String): Unit =
    cql(
      s"CREATE TABLE ${Servers.keyspace}.$table " +
        "(id double PRIMARY KEY, first_name text, last_name text, email text, gender text, ip_address text)"
    )

  def cassandraTable(table: String): DataFrame = CassandraStore.load(spark, Servers.cassandraConf, Servers.keyspace, table)

  // Elasticsearch -----------------------------------------------------------------------------------------------------

  /** The documents of an index, as JSON; none if the index doesn't exist. */
  def elasticDocuments(index: String): List[String] = {
    import com.sksamuel.elastic4s.ElasticDsl.*
    if (!Servers.esClient.execute(indexExists(index)).await.result.isExists) Nil
    else {
      Servers.esClient.execute(refreshIndex(index)).await
      Servers.esClient.execute(search(index).matchAllQuery().size(1000)).await.result.hits.hits.toList.map(_.sourceAsString)
    }
  }

  /** The ids of every document of an index. */
  def elasticIds(index: String): List[Double] = idsOfJson(elasticDocuments(index))

  // Kafka -------------------------------------------------------------------------------------------------------------

  def createTopic(topic: String): Unit = {
    val admin = AdminClient.create(Map[String, AnyRef](AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> Servers.brokers).asJava)
    try admin.createTopics(Collections.singletonList(new NewTopic(topic, 1, 1.toShort))).all().get()
    finally admin.close()
  }

  def topicExists(topic: String): Boolean = {
    val admin = AdminClient.create(Map[String, AnyRef](AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> Servers.brokers).asJava)
    try admin.listTopics().names().get().contains(topic)
    finally admin.close()
  }

  /** Sends each value as a record, with no key. */
  def publish(topic: String, values: List[String]): Unit = {
    val properties = new Properties()
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, Servers.brokers)
    val producer = new KafkaProducer[String, String](properties, new StringSerializer, new StringSerializer)
    try {
      values.foreach(value => producer.send(new ProducerRecord[String, String](topic, value)))
      producer.flush()
    } finally producer.close()
  }

  /** Reads a topic from the start until `expected` records arrive, or `seconds` pass. */
  def consume(topic: String, expected: Int, seconds: Int = 60): List[String] = {
    val properties = new Properties()
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, Servers.brokers)
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, s"check-${UUID.randomUUID()}")
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
    val consumer = new KafkaConsumer[String, String](properties, new StringDeserializer, new StringDeserializer)
    try {
      consumer.subscribe(Collections.singletonList(topic))
      val deadline = System.nanoTime() + Duration.ofSeconds(seconds.toLong).toNanos
      var values = List.empty[String]
      while (values.size < expected && System.nanoTime() < deadline)
        values ++= consumer.poll(Duration.ofMillis(500)).asScala.map(_.value())
      values
    } finally consumer.close()
  }
}
