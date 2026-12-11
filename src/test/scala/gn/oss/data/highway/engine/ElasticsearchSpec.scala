package gn.oss.data.highway.engine

import java.net.ServerSocket
import java.nio.file.{Files, Path, Paths, StandardCopyOption}
import java.time.Duration

import scala.io.Source
import scala.jdk.CollectionConverters._

import com.typesafe.config.ConfigFactory
import gn.oss.data.highway.engine.extractors.ElasticExtractor
import gn.oss.data.highway.engine.ops.ElasticAdminOps
import gn.oss.data.highway.engine.sinks.ElasticSink
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.containers.FixedHostPortGenericContainer
import org.testcontainers.containers.wait.strategy.Wait

/**
  * Runs the Elasticsearch routes and admin operations against real Elasticsearch 7 and 8 servers (Docker).
  *
  * The Elasticsearch client reads its port once, when it is first used: both servers are started, one after the
  * other, on the same host port, and the configuration is pointed at it before any Elasticsearch code runs.
  */
class ElasticsearchSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll with TestHelper {

  private val versions = List("7.17.28", "8.19.26")

  private val port: Int = {
    val socket = new ServerSocket(0)
    try socket.getLocalPort
    finally socket.close()
  }

  @annotation.nowarn("cat=deprecation") // a fixed host port: the Elasticsearch client reads it once
  private class Server(version: String)
      extends FixedHostPortGenericContainer[Server](s"elasticsearch:$version")

  override def beforeAll(): Unit = {
    val config = Source.fromFile("src/test/resources/application.conf").mkString
    val pointed = config.replaceFirst("""(?s)(elasticsearch\s*\{.*?port\s*=\s*)"\d+"""", "$1\"" + port + "\"")
    require(pointed != config, "could not find the elasticsearch port in the test application.conf")
    val file = Files.createTempFile("data-highway-elasticsearch", ".conf")
    file.toFile.deleteOnExit()
    Files.writeString(file, pointed)
    System.setProperty("config.file", file.toString)
    ConfigFactory.invalidateCaches()
  }

  private def esClient = ElasticAdminOps.esClient

  private val tempDirectories = scala.collection.mutable.ListBuffer.empty[Path]

  private def tempDirectory(): Path = {
    val directory = Files.createTempDirectory("data-highway-es")
    tempDirectories += directory
    directory
  }

  private def count(index: String): Long = {
    import com.sksamuel.elastic4s.ElasticDsl._
    esClient.execute(com.sksamuel.elastic4s.ElasticDsl.count(index)).await.result.count
  }

  private def exists(index: String): Boolean = {
    import com.sksamuel.elastic4s.ElasticDsl._
    esClient.execute(indexExists(index)).await.result.isExists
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
      .withFixedExposedPort(port, 9200)
      .withEnv("discovery.type", "single-node")
      .withEnv("xpack.security.enabled", "false")
      .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
      .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow").forPort(9200))
      .withStartupTimeout(Duration.ofMinutes(4))

    s"Elasticsearch $version" should "start" in {
      server.start()
    }

    it should "create an index with a mapping" in {
      ElasticAdminOps.execute(IndexCreation(index, Some(mapping))) shouldBe
        Right(DataHighwayElasticResponse(index, "Index created successfully"))
      exists(index) shouldBe true
    }

    it should "index JSON files one document at a time, then in bulk" in {
      ElasticSink.handleElasticsearchChannel(File(JSON, inputCopy().toString), Elasticsearch(index, bulkEnabled = false, scala.None), Some(Local)) shouldBe a[Right[?, ?]]
      count(index) shouldBe 10
      ElasticSink.handleElasticsearchChannel(File(JSON, inputCopy().toString), Elasticsearch(index, bulkEnabled = true, scala.None), Some(Local)) shouldBe a[Right[?, ?]]
      count(index) shouldBe 20 // every person twice: searches below scroll past the first page of 10
    }

    it should "run every kind of search query" in {
      def hits(query: SearchQuery): Int = ElasticExtractor.searchHits(index, query).fold(throw _, _.size)
      val twoIds = ElasticExtractor.searchHits(index, MatchAllQuery).fold(throw _, _.take(2).map(_.id))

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
      ElasticExtractor.saveDocuments(
        Elasticsearch(index, bulkEnabled = false, Some(TermQuery(Field("gender", "Female")))),
        File(JSON, output),
        Some(Local),
        Some(Overwrite)
      ) shouldBe a[Right[?, ?]]
      spark.read.json(s"$output/$index").count() shouldBe 6 // one folder per source index
    }

    it should "add a mapping to an existing index" in {
      ElasticAdminOps.execute(IndexMapping(index, """{"properties": {"age": {"type": "integer"}}}""")) shouldBe a[Right[?, ?]]
      import com.sksamuel.elastic4s.ElasticDsl._
      val mappings = esClient.execute(getMapping(index)).await.result
      mappings.flatMap(_.mappings.keys) should contain("age")
    }

    it should "delete the index" in {
      ElasticAdminOps.execute(IndexDeletion(index)) shouldBe a[Right[?, ?]]
      exists(index) shouldBe false
    }

    it should "stop" in {
      server.stop()
    }
  }

  override def afterAll(): Unit = {
    System.clearProperty("config.file")
    tempDirectories.foreach(directory => org.apache.commons.io.FileUtils.deleteDirectory(directory.toFile))
  }
}
