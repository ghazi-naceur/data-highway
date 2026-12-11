package gn.oss.data.highway.configs

import cats.effect.Sync
import cats.syntax.all.*
import gn.oss.data.highway.models.LogLevel
import pureconfig.{ConfigReader, ConfigSource}

case class SparkConfigs(appName: String, masterUrl: String, generateSuccessFile: Boolean, logLevel: LogLevel)
    derives ConfigReader

case class AppConfigs(tmpWorkDir: String) derives ConfigReader

case class HadoopConfigs(host: String, port: String) derives ConfigReader {

  /** `hdfs://host:port`: the prefix of every HDFS URI. */
  def uri: String = s"$host:$port"
}

// datacenter: the local datacenter the Cassandra Java driver must be given ("datacenter1" in a default install).
case class CassandraConfigs(host: String, port: String, datacenter: String = "datacenter1") derives ConfigReader

case class PostgresConfigs(host: String, port: String, user: String, password: String) derives ConfigReader

case class ElasticConfigs(host: String, port: String) derives ConfigReader

/** The whole application configuration, read once at start-up (`application.conf`, or `-Dconfig.file`). */
case class AppConfig(
  spark: SparkConfigs,
  app: AppConfigs,
  hadoop: HadoopConfigs,
  cassandra: CassandraConfigs,
  postgres: PostgresConfigs,
  elasticsearch: ElasticConfigs
)

object AppConfig {

  /** Fails with every problem found in the first invalid section, so the app stops at start-up, not mid-request. */
  def load[F[_]: Sync]: F[AppConfig] =
    Sync[F].blocking(ConfigSource.defaultApplication.config()).flatMap {
      case Left(errors) => Sync[F].raiseError(invalid(errors.prettyPrint()))
      case Right(config) =>
        val source = ConfigSource.fromConfig(config)
        (
          source.at("spark").load[SparkConfigs],
          source.at("app").load[AppConfigs],
          source.at("hadoop").load[HadoopConfigs],
          source.at("cassandra").load[CassandraConfigs],
          source.at("postgres").load[PostgresConfigs],
          source.at("elasticsearch").load[ElasticConfigs]
        ).mapN(AppConfig.apply)
          .leftMap(errors => invalid(errors.prettyPrint()))
          .liftTo[F]
    }

  private def invalid(details: String) = new IllegalStateException(s"Invalid configuration:\n$details")
}
