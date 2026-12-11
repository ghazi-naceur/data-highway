package gn.oss.data.highway.configs

import pureconfig.ConfigReader

case class PostgresConfigs(host: String, port: String, user: String, password: String) derives ConfigReader
trait PostgresUtils {
  val postgresConf: PostgresConfigs = ConfigLoader().loadConfigs[PostgresConfigs]("postgres")
}
