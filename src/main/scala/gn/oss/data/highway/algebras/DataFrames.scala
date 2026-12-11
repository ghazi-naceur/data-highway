package gn.oss.data.highway.algebras

import cats.effect.{Resource, Sync}
import cats.syntax.all.*
import gn.oss.data.highway.configs.{CassandraConfigs, PostgresConfigs, SparkConfigs}
import gn.oss.data.highway.models.{
  AVRO,
  CSV,
  CassandraDB,
  Compression,
  DataType,
  Earliest,
  JSON,
  Latest,
  ORC,
  Offset,
  PARQUET,
  PostgresDB,
  XLSX,
  XML
}
import gn.oss.data.highway.utils.CassandraStore
import org.apache.spark.sql.functions.{struct, to_json}
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.typelevel.log4cats.Logger

import java.util.UUID
import scala.jdk.CollectionConverters.*

/** Spark: reading and writing datasets in every supported format, database and Kafka. */
trait DataFrames[F[_]] {

  /** Reads a dataset. `path` is ignored for databases. */
  def load(dataType: DataType, path: String): F[DataFrame]

  /** Writes a dataset. `path` is ignored for databases. */
  def save(dataframe: DataFrame, dataType: DataType, path: String, saveMode: SaveMode): F[Unit]

  /** Each row as a JSON object, collected to the driver. */
  def jsonLines(dataframe: DataFrame): F[List[String]]

  /** The values of a topic, as JSON lines, read once (a batch query: `Latest` reads from the start too). */
  def readTopic(brokers: String, topic: String, offset: Offset): F[List[String]]

  /** Publishes each row, as JSON, to a topic. */
  def writeTopic(dataframe: DataFrame, brokers: String, topic: String): F[Unit]

  /** Copies a topic into another with Spark Structured Streaming, until cancelled. */
  def mirrorTopic(brokers: String, input: String, output: String, offset: Offset, checkpoint: String): F[Unit]
}

object DataFrames {

  /** The Spark session, stopped when released. */
  def session[F[_]: Sync](conf: SparkConfigs): Resource[F, SparkSession] =
    Resource.make(Sync[F].blocking {
      val spark = SparkSession.builder().appName(conf.appName).master(conf.masterUrl).getOrCreate()
      spark.sparkContext.setLogLevel(conf.logLevel.value)
      spark.sparkContext.hadoopConfiguration
        .set("mapreduce.fileoutputcommitter.marksuccessfuljobs", conf.generateSuccessFile.toString)
      spark
    })(spark => Sync[F].blocking(spark.stop()))

  def make[F[_]: Sync: Logger](
    spark: SparkSession,
    postgres: PostgresConfigs,
    cassandra: CassandraConfigs
  ): DataFrames[F] = new DataFrames[F] {
    private val F = Sync[F]
    private val excel = "dev.mauch.spark.excel" // spark-excel moved from com.crealytics to dev.mauch

    def load(dataType: DataType, path: String): F[DataFrame] =
      F.blocking {
        dataType match {
          case JSON => spark.read.json(path)
          case CSV(inferSchema, header, separator) =>
            spark.read.option("inferSchema", inferSchema).option("header", header).option("sep", separator).csv(path)
          case PARQUET(_) => spark.read.parquet(path)
          case ORC(_)     => spark.read.orc(path)
          case AVRO       => spark.read.format(AVRO.extension).load(path)
          case XLSX =>
            spark.read
              .format(excel)
              .option("header", "true")
              .option("treatEmptyValuesAsNulls", "true")
              .option("inferSchema", "true")
              .load(path)
          case XML(rootTag, rowTag) =>
            // built into Spark since 4.0 (replaces spark-xml)
            spark.read.format("xml").option("rootTag", rootTag).option("rowTag", rowTag).load(path)
          case CassandraDB(keyspace, table) => CassandraStore.load(spark, cassandra, keyspace, table)
          case PostgresDB(database, table) =>
            spark.read
              .format("jdbc")
              .option("url", s"${postgres.host}:${postgres.port}/$database")
              .option("dbtable", table) // "table" or "schema.table"
              .option("user", postgres.user)
              .option("password", postgres.password)
              .load()
        }
      }

    def save(dataframe: DataFrame, dataType: DataType, path: String, saveMode: SaveMode): F[Unit] =
      F.blocking {
        dataType match {
          case JSON => dataframe.coalesce(1).write.mode(saveMode).json(path)
          case CSV(inferSchema, header, separator) =>
            dataframe
              .coalesce(1)
              .write
              .mode(saveMode)
              .option("inferSchema", inferSchema)
              .option("header", header)
              .option("sep", separator)
              .csv(path)
          case PARQUET(compression) =>
            dataframe.write.mode(saveMode).option("compression", codec(compression)).parquet(path)
          case ORC(compression) =>
            dataframe.write.mode(saveMode).option("compression", codec(compression)).orc(path)
          case AVRO => dataframe.write.format(AVRO.extension).mode(saveMode).save(path)
          case XLSX =>
            dataframe.write
              .format(excel)
              .option("dataAddress", "'My Sheet'!A1:Z1000000")
              .option("header", "true")
              .option("dateFormat", "yy-mmm-d")
              .mode(saveMode)
              .save(s"$path/generated_xlsx-${UUID.randomUUID()}-${System.currentTimeMillis()}.xlsx")
          case XML(rootTag, rowTag) =>
            dataframe
              .coalesce(1)
              .write
              .mode(saveMode)
              .format("xml")
              .option("rootTag", rootTag)
              .option("rowTag", rowTag)
              .save(path)
          case CassandraDB(keyspace, table) => CassandraStore.save(dataframe, cassandra, keyspace, table, saveMode)
          case PostgresDB(database, table) =>
            dataframe.write
              .format("jdbc")
              .option("url", s"${postgres.host}:${postgres.port}/$database")
              .option("dbtable", table)
              .option("user", postgres.user)
              .option("password", postgres.password)
              .mode(saveMode)
              .save()
        }
      }

    private def codec(compression: Option[Compression]): String =
      compression.getOrElse(gn.oss.data.highway.models.None).value

    def jsonLines(dataframe: DataFrame): F[List[String]] =
      F.blocking {
        import spark.implicits.*
        val fieldNames = dataframe.head().schema.fieldNames.toIndexedSeq
        dataframe.map(row => toJson(row.getValuesMap(fieldNames))).collectAsList().asScala.toList
      }

    def readTopic(brokers: String, topic: String, offset: Offset): F[List[String]] =
      F.whenA(offset == Latest)(
        Logger[F].warn(s"Starting offset can't be '$offset' for batch queries on Kafka. So, we'll set it at 'Earliest'.")
      ) >>
        F.blocking(
          spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .option("startingOffsets", Earliest.value)
            .option("subscribe", topic)
            .load()
            .selectExpr("CAST(value AS STRING) AS value")
        ).flatMap(jsonLines)

    def writeTopic(dataframe: DataFrame, brokers: String, topic: String): F[Unit] =
      F.blocking {
        dataframe
          .select(to_json(struct("*")).as("value"))
          .write
          .format("kafka")
          .option("kafka.bootstrap.servers", brokers)
          .option("topic", topic)
          .save()
      }

    def mirrorTopic(brokers: String, input: String, output: String, offset: Offset, checkpoint: String): F[Unit] = {
      val query = Resource.make(F.blocking {
        spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", brokers)
          .option("startingOffsets", offset.value)
          .option("subscribe", input)
          .load()
          .selectExpr("CAST(value AS STRING)")
          .writeStream
          .format("kafka")
          .option("kafka.bootstrap.servers", brokers)
          .option("checkpointLocation", checkpoint)
          .option("topic", output)
          .start()
      })(query => F.blocking(query.stop()))
      query.use(running => F.interruptible(running.awaitTermination()))
    }
  }

  // Hand-built JSON, kept as it was (P1-2 replaces it with Spark's own `to_json`).
  private def toJson(element: Any): String =
    element match {
      case map: Map[String, Any] @unchecked  => s"{${map.map(toJson).mkString(",")}}"
      case pair: (String, Any) @unchecked    => s""""${pair._1}":${toJson(pair._2)}"""
      case seq: Seq[Any]                     => s"""[${seq.map(toJson).mkString(",")}]"""
      case string: String                    => s""""$string""""
      case null                              => "null"
      case _                                 => element.toString
    }
}
