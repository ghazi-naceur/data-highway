package gn.oss.data.highway.helper

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import gn.oss.data.highway.algebras.{DataFrames, HdfsFiles, LocalFiles}
import gn.oss.data.highway.configs.AppConfig
import gn.oss.data.highway.engine.converter.FileConverter
import org.apache.hadoop.conf.Configuration
import org.typelevel.log4cats.Logger
import org.typelevel.log4cats.slf4j.Slf4jLogger
import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.hdfs.MiniDFSCluster
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.types.{DoubleType, StringType, StructField, StructType}

import java.io.File
import java.nio.file.{Files, Paths}
import scala.jdk.CollectionConverters.*
import scala.reflect.io.Directory

case class HdfsEntity(fs: FileSystem, hdfsUri: String)

trait TestHelper {

  lazy val spark: SparkSession = {
    SparkSession
      .builder()
      .master("local")
      .appName("spark session")
      .config("spark.sql.shuffle.partitions", "1")
      // as `generate-success-file = false` in the test application.conf: no _SUCCESS marker files
      .config("spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs", "false")
      .getOrCreate()
  }

  given Logger[IO] = Slf4jLogger.getLogger[IO]

  /** Runs an effect, giving its error as a `Left`. */
  def run[A](effect: IO[A]): Either[Throwable, A] = effect.attempt.unsafeRunSync()

  lazy val config: AppConfig = AppConfig.load[IO].unsafeRunSync()
  lazy val localFiles: LocalFiles[IO] = LocalFiles.make[IO]
  lazy val hdfsFiles: HdfsFiles[IO] = HdfsFiles.make[IO](hdfsEntity.fs, hdfsEntity.hdfsUri)
  lazy val frames: DataFrames[IO] = DataFrames.make[IO](spark, config.postgres, config.cassandra)
  lazy val fileConverter: FileConverter[IO] = new FileConverter[IO](localFiles, hdfsFiles, frames)

  val parquetFolder = "src/test/resources/data/parquet/"
  val jsonFolder = "src/test/resources/data/json/"
  val orcFolder = "src/test/resources/data/orc/"
  val avroFolder = "src/test/resources/data/avro/"
  val xlsxFolder = "src/test/resources/data/xlsx/"
  val xmlFolder = "src/test/resources/data/xml/"
  val csvFolder = "src/test/resources/data/csv/"

  /** A DataFrame from plain rows: Spark's tuple encoders (`.toDF`) need Scala 2 type tags, which Scala 3 lacks. */
  def dataFrame(schema: StructType, rows: Seq[Any]*): DataFrame =
    spark.createDataFrame(rows.map(values => Row.fromSeq(values)).asJava, schema)

  private val personSchema = StructType(
    StructField("id", DoubleType, nullable = false) ::
      List("first_name", "last_name", "email", "gender", "ip_address").map(StructField(_, StringType))
  )

  val expected: DataFrame = dataFrame(
    personSchema,
    List(6.0, "Marquita", "Jarrad", "mjarrad5@rakuten.co.jp", "Female", "247.246.40.151"),
    List(7.0, "Bordie", "Altham", "baltham6@hud.gov", "Male", "234.202.91.240"),
    List(8.0, "Dom", "Greson", "dgreson7@somehting.com", "Male", "103.7.243.71"),
    List(9.0, "Alphard", "Meardon", "ameardon8@comsenz.com", "Male", "37.31.17.200"),
    List(10.0, "Reynold", "Neighbour", "rneighbour9@gravatar.com", "Male", "215.57.123.52")
  )

  val expected2: DataFrame = dataFrame(
    personSchema,
    List(1.0, "Cass", "Roux", "croux0@flavors.me", "Male", "97.27.35.122"),
    List(2.0, "Tabbitha", "Richfield", "trichfield1@imageshack.us", "Female", "133.61.220.171"),
    List(3.0, "Patrizia", "Dwane", "pdwane2@multiply.com", "Female", "53.91.92.116")
  )

  lazy val hdfsEntity: HdfsEntity = { // lazy: only the specs that use HDFS start the cluster
    val baseDir = Files.createTempDirectory("test_hdfs").toFile.getAbsoluteFile
    val conf = new Configuration()
    conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, baseDir.getAbsolutePath)
    val builder = new MiniDFSCluster.Builder(conf)
    val hdfsCluster = builder.build()

    val hdfsURI = "hdfs://localhost:" + hdfsCluster.getNameNodePort()
    val fs = hdfsCluster.getFileSystem
    HdfsEntity(fs, hdfsURI)
  }

  def deleteFolderWithItsContent(path: String): Unit = {
    new File(path).listFiles.toList
      .filterNot(_.getName.endsWith(".gitkeep"))
      .foreach(file => {
        val path = Paths.get(file.getPath)
        val directory = new Directory(file)
        directory.deleteRecursively()
        Files.deleteIfExists(path)
      })
  }
}
