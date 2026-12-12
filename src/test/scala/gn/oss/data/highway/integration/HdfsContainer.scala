package gn.oss.data.highway.integration

import java.time.Duration

import scala.jdk.CollectionConverters.*

import com.github.dockerjava.api.command.CreateContainerCmd
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

/**
  * A one-node HDFS (a namenode and a datanode in one container), on the Hadoop version of the client.
  *
  * HDFS clients write to the datanode at the address the namenode gives them, so port mapping can't work. The
  * container is reached on its own IP instead, which a Linux host can route to (not Docker Desktop on macOS or Windows).
  * The fixed hostname makes the datanode register with that IP rather than 127.0.0.1.
  */
class HdfsContainer extends GenericContainer[HdfsContainer](DockerImageName.parse("apache/hadoop:3.4.1")) {

  private val hostname = "hdfs-test"
  val port = 8020

  withCreateContainerCmdModifier((cmd: CreateContainerCmd) => cmd.withHostName(hostname))
  // The image's start script turns these variables into core-site.xml and hdfs-site.xml.
  withEnv("CORE-SITE.XML_fs.defaultFS", s"hdfs://$hostname:$port")
  withEnv("HDFS-SITE.XML_dfs.namenode.rpc-bind-host", "0.0.0.0")
  withEnv("HDFS-SITE.XML_dfs.replication", "1")
  withEnv("HDFS-SITE.XML_dfs.permissions.enabled", "false") // the tests write as the local user
  withEnv("HDFS-SITE.XML_dfs.namenode.name.dir", "/tmp/hdfs/name")
  withEnv("ENSURE_NAMENODE_DIR", "/tmp/hdfs/name") // formats the namenode on first start
  withEnv("HDFS-SITE.XML_dfs.datanode.data.dir", "/tmp/hdfs/data")
  withCommand("sh", "-c", "hdfs namenode & exec hdfs datanode")
  waitingFor(Wait.forLogMessage(".*Successfully sent block report.*", 1)) // the datanode has joined
  withStartupTimeout(Duration.ofMinutes(2))

  /** The container's IP address. */
  def host: String = getContainerInfo.getNetworkSettings.getNetworks.asScala.values.head.getIpAddress

  /** `hdfs://<ip>:8020` */
  def uri: String = s"hdfs://$host:$port"
}
