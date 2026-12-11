package gn.oss.data.highway.configs

import pureconfig.ConfigReader

case class AppConfigs(tmpWorkDir: String) derives ConfigReader
trait AppUtils {
  val appConf: AppConfigs = ConfigLoader().loadConfigs[AppConfigs]("app")
}
