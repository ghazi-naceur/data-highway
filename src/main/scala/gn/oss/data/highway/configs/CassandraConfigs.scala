package gn.oss.data.highway.configs

import pureconfig.ConfigReader

// datacenter: the local datacenter the Cassandra Java driver must be given ("datacenter1" in a default install).
case class CassandraConfigs(host: String, port: String, datacenter: String = "datacenter1") derives ConfigReader
trait CassandraUtils {
  val cassandraConf: CassandraConfigs = ConfigLoader().loadConfigs[CassandraConfigs]("cassandra")
}
