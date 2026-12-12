package gn.oss.data.highway.integration

import java.net.URI
import java.time.Duration

import com.sksamuel.elastic4s.{ElasticClient, ElasticProperties}
import com.sksamuel.elastic4s.http.JavaClient
import gn.oss.data.highway.configs.{CassandraConfigs, HadoopConfigs, PostgresConfigs}
import gn.oss.data.highway.utils.CassandraStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileSystem
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.lifecycle.Startables
import org.testcontainers.utility.DockerImageName

/**
  * The servers the integration specs run against, in Docker: started together by the first spec that needs them,
  * and shared by every spec of the test run. Testcontainers removes them when the test JVM exits.
  */
object Servers {

  private class Server(image: String) extends GenericContainer[Server](DockerImageName.parse(image))

  private val cassandra = new Server("cassandra:5.0")
    .withExposedPorts(9042)
    .withEnv("MAX_HEAP_SIZE", "512M")
    .withEnv("HEAP_NEWSIZE", "128M")
    .waitingFor(Wait.forLogMessage(".*Starting listening for CQL clients.*", 1))
    .withStartupTimeout(Duration.ofMinutes(4))

  private val elasticsearch = new Server("elasticsearch:8.19.26")
    .withExposedPorts(9200)
    .withEnv("discovery.type", "single-node")
    .withEnv("xpack.security.enabled", "false")
    .withEnv("ES_JAVA_OPTS", "-Xms512m -Xmx512m")
    .waitingFor(Wait.forHttp("/_cluster/health?wait_for_status=yellow").forPort(9200))
    .withStartupTimeout(Duration.ofMinutes(4))

  private val postgresPassword = "data-highway"
  private val postgres = new Server("postgres:19-alpine")
    .withExposedPorts(5432)
    .withEnv("POSTGRES_PASSWORD", postgresPassword)
    .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*", 2))
    .withStartupTimeout(Duration.ofMinutes(2))

  // Kafka 4 broker, Kafka 3.9 client: the pairing the README promises.
  private val kafka = new KafkaContainer(DockerImageName.parse("apache/kafka-native:4.4.0"))

  private val hdfs = new HdfsContainer

  /** The Cassandra keyspace the specs create their tables in. */
  val keyspace = "dh"

  private var started = false

  /** Starts every server, once. */
  def start(): Unit = synchronized {
    if (!started) {
      Startables.deepStart(cassandra, elasticsearch, postgres, kafka, hdfs).join()
      val session = CassandraStore.openSession(cassandraConf)
      try session.execute(s"CREATE KEYSPACE $keyspace WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
      finally session.close()
      started = true
    }
  }

  lazy val cassandraConf: CassandraConfigs =
    CassandraConfigs(cassandra.getHost, cassandra.getMappedPort(9042).toString, "datacenter1")

  lazy val postgresConf: PostgresConfigs =
    PostgresConfigs(s"jdbc:postgresql://${postgres.getHost}", postgres.getMappedPort(5432).toString, "postgres", postgresPassword)

  lazy val brokers: String = kafka.getBootstrapServers

  lazy val esClient: ElasticClient =
    ElasticClient(JavaClient(ElasticProperties(s"http://${elasticsearch.getHost}:${elasticsearch.getMappedPort(9200)}")))

  /** `hdfs://<ip>:8020` */
  lazy val hdfsUri: String = hdfs.uri

  lazy val hadoopConf: HadoopConfigs = HadoopConfigs(s"hdfs://${hdfs.host}", hdfs.port.toString)

  lazy val hdfsFs: FileSystem = FileSystem.newInstance(new URI(hdfs.uri), new Configuration())
}
