package gn.oss.data.highway.configs

import gn.oss.data.highway.models.LogLevel
import org.apache.spark.sql.SparkSession
import pureconfig.ConfigReader

case class SparkConfigs(appName: String, masterUrl: String, generateSuccessFile: Boolean, logLevel: LogLevel) derives ConfigReader

trait SparkUtils extends CassandraUtils {
  val sparkConf: SparkConfigs = ConfigLoader().loadConfigs[SparkConfigs]("spark")
  val sparkSession: SparkSession = {
    val ss = SparkSession
      .builder()
      .appName(sparkConf.appName)
      .master(sparkConf.masterUrl)
      .getOrCreate()
    ss.sparkContext.setLogLevel(sparkConf.logLevel.value)
    ss.sparkContext.hadoopConfiguration
      .set("mapreduce.fileoutputcommitter.marksuccessfuljobs", sparkConf.generateSuccessFile.toString)
    ss
  }
}
