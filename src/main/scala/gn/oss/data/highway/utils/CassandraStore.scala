package gn.oss.data.highway.utils

import java.net.InetSocketAddress

import scala.jdk.CollectionConverters._

import com.datastax.oss.driver.api.core.CqlSession
import com.datastax.oss.driver.api.core.`type`.{DataType => CqlType, DataTypes => CqlTypes}
import gn.oss.data.highway.configs.CassandraConfigs
import gn.oss.data.highway.models.{DataHighwayError, ErrorKind}
import org.apache.spark.sql.functions.{col, struct, to_json}
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, Encoders, SaveMode, SparkSession}

/**
  * Reads and writes Cassandra tables with the Cassandra Java driver.
  *
  * No Spark connector supports Cassandra on Spark 4, so rows travel as JSON (`SELECT JSON` / `INSERT ... JSON`).
  * Reads go through the Spark driver, unlike the old connector's parallel token-range scans.
  */
object CassandraStore {

  /** `SELECT JSON` writes timestamps as `2026-12-10 10:15:30.123Z`: `X` reads the `Z` (or any offset). */
  private val ReadTimestampFormat = "yyyy-MM-dd HH:mm:ss.SSSX"

  /** A form Cassandra accepts on insert (offset as `+0000`). */
  private val WriteTimestampFormat = "yyyy-MM-dd HH:mm:ss.SSSZ"

  def openSession(conf: CassandraConfigs): CqlSession =
    CqlSession
      .builder()
      .addContactPoint(new InetSocketAddress(conf.host, conf.port.toInt))
      .withLocalDatacenter(conf.datacenter)
      .build()

  private def withSession[A](conf: CassandraConfigs)(f: CqlSession => A): A = {
    val session = openSession(conf)
    try f(session)
    finally session.close()
  }

  def load(spark: SparkSession, conf: CassandraConfigs, keyspace: String, table: String): DataFrame =
    withSession(conf) { session =>
      val schema = sparkSchema(session, keyspace, table)
      val rows = session
        .execute(s"SELECT JSON * FROM ${quote(keyspace)}.${quote(table)}")
        .asScala
        .map(_.getString(0))
        .toSeq
      spark.read
        .schema(schema)
        .option("timestampFormat", ReadTimestampFormat)
        .json(spark.createDataset(rows)(using Encoders.STRING))
    }

  def save(df: DataFrame, conf: CassandraConfigs, keyspace: String, table: String, saveMode: SaveMode): Unit = {
    val target = s"${quote(keyspace)}.${quote(table)}"
    val hasRows = withSession(conf) { session =>
      sparkSchema(session, keyspace, table) // fails clearly when the table doesn't exist
      session.execute(s"SELECT * FROM $target LIMIT 1").one() != null
    }
    saveMode match {
      case SaveMode.Append                     => insert(df, conf, target)
      case SaveMode.Ignore if hasRows          => ()
      case SaveMode.Ignore                     => insert(df, conf, target)
      case SaveMode.ErrorIfExists if hasRows =>
        throw DataHighwayError(
          s"SaveMode is ErrorIfExists and table $target already contains data.",
          "Use Append to add rows.",
          ErrorKind.Conflict
        )
      case SaveMode.ErrorIfExists => insert(df, conf, target)
      case SaveMode.Overwrite =>
        // Same rule as the former Spark Cassandra connector without `confirm.truncate`: never truncate implicitly.
        throw DataHighwayError(
          s"SaveMode Overwrite would truncate $target and is not supported for Cassandra.",
          "Use Append.",
          ErrorKind.InvalidRequest
        )
    }
  }

  private def insert(df: DataFrame, conf: CassandraConfigs, target: String): Unit = {
    val json = df.select(to_json(struct(df.columns.map(c => col(s"`$c`"))*), Map("timestampFormat" -> WriteTimestampFormat)))
    json.foreachPartition { (rows: Iterator[org.apache.spark.sql.Row]) =>
      if (rows.nonEmpty) {
        val session = openSession(conf)
        try {
          val statement = session.prepare(s"INSERT INTO $target JSON ?")
          rows.foreach(row => session.execute(statement.bind(row.getString(0))))
        } finally session.close()
      }
    }
  }

  private[utils] def sparkSchema(session: CqlSession, keyspace: String, table: String): StructType = {
    val metadata = session.getMetadata
      .getKeyspace(quote(keyspace))
      .flatMap(_.getTable(quote(table)))
      .orElseThrow(() => DataHighwayError(s"Cassandra table $keyspace.$table does not exist", "", ErrorKind.NotFound))
    StructType(metadata.getColumns.values().asScala.toSeq.map { column =>
      StructField(column.getName.asInternal(), sparkType(column.getType), nullable = true)
    })
  }

  /** Cassandra types without a direct Spark equivalent (uuid, inet, blob, collections, UDTs, ...) are read as text. */
  private def sparkType(cqlType: CqlType): DataType =
    cqlType match {
      case CqlTypes.TEXT | CqlTypes.ASCII     => StringType
      case CqlTypes.INT                       => IntegerType
      case CqlTypes.BIGINT | CqlTypes.COUNTER => LongType
      case CqlTypes.SMALLINT                  => ShortType
      case CqlTypes.TINYINT                   => ByteType
      case CqlTypes.FLOAT                     => FloatType
      case CqlTypes.DOUBLE                    => DoubleType
      case CqlTypes.BOOLEAN                   => BooleanType
      case CqlTypes.DECIMAL                   => DecimalType(38, 18)
      case CqlTypes.VARINT                    => DecimalType(38, 0)
      case CqlTypes.TIMESTAMP                 => TimestampType
      case CqlTypes.DATE                      => DateType
      case _                                  => StringType
    }

  /** Cassandra lowercases unquoted names: quote them so mixed-case names are kept as given. */
  private def quote(name: String): String = "\"" + name.replace("\"", "\"\"") + "\""
}
