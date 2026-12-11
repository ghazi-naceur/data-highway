package gn.oss.data.highway.engine

import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.Duration

import scala.jdk.CollectionConverters._

import cats.effect.IO
import cats.effect.std.{Dispatcher as EffectDispatcher, Supervisor}
import cats.effect.unsafe.implicits.global
import com.sksamuel.elastic4s.{ElasticClient, ElasticProperties}
import com.sksamuel.elastic4s.http.JavaClient
import gn.oss.data.highway.DataHighway
import gn.oss.data.highway.algebras.{Elastic, Jobs, KafkaClient, Workspace}
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait

/**
  * Runs the Elasticsearch routes and admin operations, through the application's `Dispatcher`, against real
  * Elasticsearch 7 and 8 servers (Docker), one after the other.
  */
class ElasticsearchSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with TestHelper {

  private val versions = List("7.17.28", "8.19.26")

  private class Server(version: String) extends GenericContainer[Server](s"elasticsearch:$version")

  // The engine's background-job and callback runners (unused by these routes), released after all tests.
  private val (supervisor, releaseSupervisor) = Supervisor[IO](await = false).allocated.unsafeRunSync()
  private val (effectDispatcher, releaseDispatcher) = EffectDispatcher.sequential[IO].allocated.unsafeRunSync()

  /** A client for the running server, the `Elastic` interpreter on it, and the whole engine around it. */
  private class Cluster(server: Server) {
    val esClient: ElasticClient =
      ElasticClient(JavaClient(ElasticProperties(s"http://${server.getHost}:${server.getMappedPort(9200)}")))
    val elastic: Elastic[IO] = Elastic.make[IO](esClient)
    val dispatcher: Dispatcher[IO] = DataHighway.engine[IO](
      localFiles,
      hdfsFiles,
      frames,
      elastic,
      KafkaClient.make[IO](effectDispatcher),
      Workspace.make[IO](config.app, config.hadoop),
      Jobs.make[IO](supervisor)
    )
  }

  private val tempDirectories = scala.collection.mutable.ListBuffer.empty[Path]

  private def tempDirectory(): Path = {
    val directory = Files.createTempDirectory("data-highway-es")
    tempDirectories += directory
    directory
  }

  private def count(cluster: Cluster, index: String): Long = {
    import com.sksamuel.elastic4s.ElasticDsl._
    cluster.esClient.execute(com.sksamuel.elastic4s.ElasticDsl.count(index)).await.result.count
  }

  private def exists(cluster: Cluster, index: String): Boolean = {
    import com.sksamuel.elastic4s.ElasticDsl._
    cluster.esClient.execute(indexExists(index)).await.result.isExists
  }

  /** A fresh copy of two JSON datasets (10 people): the routes move their input to a `processed` folder. */
  private def inputCopy(): Path = {
    val input = tempDirectory().resolve("input")
    for (dataset <- List("mock-data-1", "mock-data-2")) {
      val source = Paths.get(jsonFolder, "input", dataset)
      val target = Files.createDirectories(input.resolve(dataset))
      Files.list(source).iterator().asScala.foreach(f => Files.copy(f, target.resolve(f.getFileName), StandardCopyOption.REPLACE_EXISTING))
    }
    input
  }

  private val mapping =
    """{"properties": {"id": {"type": "float"}, "first_name": {"type": "text"}, "last_name": {"type": "text"},
      |"email": {"type": "keyword"}, "gender": {"type": "keyword"}, "ip_address": {"type": "keyword"}}}""".stripMargin

  for (version <- versions) {
    val index = s"persons-${version.replace('.', '-')}"
    lazy val server = new Server(version)
      .withExposedPorts(9200)
      .withEnv("discovery.type", "single-node")
      .withEnv("xpack.security.enabled", "false")
      .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
      .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow").forPort(9200))
      .withStartupTimeout(Duration.ofMinutes(4))

    lazy val cluster = new Cluster(server)
    def route(channel: Channel) = run(cluster.dispatcher(channel))

    s"Elasticsearch $version" should "start" in {
      server.start()
    }

    it should "create an index with a mapping" in {
      route(ElasticOps(IndexCreation(index, Some(mapping)))) shouldBe
        Right(DataHighwayElasticResponse(index, "Index created successfully"))
      exists(cluster, index) shouldBe true
    }

    it should "index JSON files one document at a time, then in bulk" in {
      def indexing(bulk: Boolean) =
        Route(File(JSON, inputCopy().toString), Elasticsearch(index, bulkEnabled = bulk, scala.None), Some(Local), scala.None)
      route(indexing(bulk = false)) shouldBe a[Right[?, ?]]
      count(cluster, index) shouldBe 10
      route(indexing(bulk = true)) shouldBe a[Right[?, ?]]
      count(cluster, index) shouldBe 20 // every person twice: searches below scroll past the first page of 10
    }

    it should "run every kind of search query" in {
      def hits(query: SearchQuery): Int = cluster.elastic.search(index, query).unsafeRunSync().size
      val twoIds = cluster.elastic.search(index, MatchAllQuery).unsafeRunSync().take(2).map(_.id)

      // Each person is indexed twice, so the counts are even.
      hits(MatchAllQuery) shouldBe 20
      hits(MatchQuery(Field("first_name", "Cass"))) shouldBe 2
      hits(MultiMatchQuery(List("Cass", "Dom"))) shouldBe 4
      hits(TermQuery(Field("gender", "Female"))) shouldBe 6
      hits(TermsQuery(FieldValues("gender", List("Female", "Male")))) shouldBe 20
      hits(CommonTermsQuery(Field("last_name", "Roux"))) shouldBe 2
      hits(QueryStringQuery("first_name:(Cass OR Dom)")) shouldBe 4
      hits(SimpleStringQuery("Cass | Dom")) shouldBe 4
      hits(PrefixQuery(Prefix("email", "croux"))) shouldBe 2
      hits(MoreLikeThisQuery(LikeFields(List("first_name"), List("Cass")))) should be >= 0 // runs; too little data to match
      hits(RangeQuery(RangeField(FloatRange, "id", lte = Some("3"), gte = Some("2")))) shouldBe 4
      hits(ExistsQuery("email")) shouldBe 20
      hits(WildcardQuery(Field("email", "*@wired.com"))) shouldBe 2
      hits(RegexQuery(Field("email", "[a-c].*"))) shouldBe 8
      hits(FuzzyQuery(Field("first_name", "casz"))) shouldBe 2
      hits(IdsQuery(twoIds)) shouldBe 2
      hits(BoolMatchPhraseQuery(Must, List(Field("first_name", "Cass"), Field("gender", "Male")))) shouldBe 2
      hits(BoolMatchPhraseQuery(MustNot, List(Field("gender", "Male")))) shouldBe 6
      hits(BoolMatchPhraseQuery(Should, List(Field("first_name", "Cass"), Field("first_name", "Dom")))) shouldBe 4
    }

    it should "write the documents a query selects to files" in {
      val output = tempDirectory().resolve("females").toString
      route(
        Route(
          Elasticsearch(index, bulkEnabled = false, Some(TermQuery(Field("gender", "Female")))),
          File(JSON, output),
          Some(Local),
          Some(Overwrite)
        )
      ) shouldBe a[Right[?, ?]]
      spark.read.json(s"$output/$index").count() shouldBe 6 // one folder per source index
    }

    it should "add a mapping to an existing index" in {
      route(ElasticOps(IndexMapping(index, """{"properties": {"age": {"type": "integer"}}}"""))) shouldBe a[Right[?, ?]]
      import com.sksamuel.elastic4s.ElasticDsl._
      val mappings = cluster.esClient.execute(getMapping(index)).await.result
      mappings.flatMap(_.mappings.keys) should contain("age")
    }

    it should "delete the index" in {
      route(ElasticOps(IndexDeletion(index))) shouldBe a[Right[?, ?]]
      exists(cluster, index) shouldBe false
    }

    it should "stop" in {
      cluster.esClient.close()
      server.stop()
    }
  }

  override def afterAll(): Unit = {
    (releaseDispatcher >> releaseSupervisor).unsafeRunSync()
    tempDirectories.foreach(directory => org.apache.commons.io.FileUtils.deleteDirectory(directory.toFile))
  }
}
