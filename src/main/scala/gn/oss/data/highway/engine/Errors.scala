package gn.oss.data.highway.engine

import com.datastax.oss.driver.api.core.{AllNodesFailedException, DriverTimeoutException}
import com.datastax.oss.driver.api.core.servererrors.{InvalidQueryException, SyntaxError}
import gn.oss.data.highway.models.{DataHighwayError, DataHighwayErrorResponse, ErrorKind}
import org.apache.kafka.common.errors.{
  InvalidPartitionsException,
  InvalidReplicationFactorException,
  InvalidTopicException,
  RecordTooLargeException,
  TopicExistsException,
  UnknownTopicOrPartitionException,
  TimeoutException as KafkaTimeoutException
}
import org.apache.spark.SparkThrowable

import java.io.FileNotFoundException
import java.net.{ConnectException, NoRouteToHostException, SocketTimeoutException, UnknownHostException}
import java.nio.file.{FileAlreadyExistsException, NoSuchFileException}
import java.sql.SQLException
import java.util.concurrent.{CompletionException, ExecutionException}

/** Turns the exceptions of the libraries the engine uses into errors of a kind the REST API reports. */
object Errors {

  /**
    * The error to report for a failure: a domain error as it is; any other exception with its message, its cause and
    * the kind [[classify]] finds.
    */
  def from(error: Throwable): DataHighwayErrorResponse =
    unwrap(error) match {
      case domain: DataHighwayErrorResponse => domain
      case other =>
        DataHighwayError(
          Option(other.getMessage).filter(_.nonEmpty).getOrElse(other.getClass.getSimpleName),
          Option(other.getCause).fold("")(_.toString),
          classify(other)
        )
    }

  /** The kind of the first exception in the chain of causes that has a known kind; `Failed` when none has. */
  def classify(error: Throwable): ErrorKind =
    causes(error).iterator.map(kindOf).collectFirst { case Some(kind) => kind }.getOrElse(ErrorKind.Failed)

  /** The exception and its causes, outermost first (stopping at a cycle). */
  private def causes(error: Throwable): List[Throwable] =
    Iterator.iterate(Option(error))(_.flatMap(e => Option(e.getCause).filterNot(_ eq e))).takeWhile(_.isDefined).flatten.take(20).toList

  /** `ExecutionException` and the like only carry the exception that matters. */
  private def unwrap(error: Throwable): Throwable =
    error match {
      case wrapper @ (_: ExecutionException | _: CompletionException) if wrapper.getCause != null => unwrap(wrapper.getCause)
      case other => other
    }

  private def kindOf(error: Throwable): Option[ErrorKind] =
    error match {
      case domain: DataHighwayErrorResponse => Some(domain.kind)
      // Files
      case _: FileNotFoundException | _: NoSuchFileException => Some(ErrorKind.NotFound)
      case _: FileAlreadyExistsException | _: org.apache.hadoop.fs.FileAlreadyExistsException => Some(ErrorKind.Conflict)
      // Spark
      case spark: SparkThrowable => sparkKind(spark, error)
      // JDBC (PostgreSQL): by SQL state
      case sql: SQLException => Option(sql.getSQLState).flatMap(sqlStateKind)
      // Cassandra
      case _: AllNodesFailedException | _: DriverTimeoutException => Some(ErrorKind.Unavailable)
      case _: InvalidQueryException | _: SyntaxError => Some(ErrorKind.Rejected)
      // Kafka
      case _: TopicExistsException => Some(ErrorKind.Conflict)
      case _: UnknownTopicOrPartitionException => Some(ErrorKind.NotFound)
      case _: RecordTooLargeException => Some(ErrorKind.Rejected)
      case _: InvalidTopicException | _: InvalidPartitionsException | _: InvalidReplicationFactorException =>
        Some(ErrorKind.InvalidRequest)
      case _: KafkaTimeoutException => Some(ErrorKind.Unavailable)
      // Network
      case _: ConnectException | _: UnknownHostException | _: NoRouteToHostException | _: SocketTimeoutException =>
        Some(ErrorKind.Unavailable)
      case _ => None
    }

  private def sparkKind(spark: SparkThrowable, error: Throwable): Option[ErrorKind] =
    Option(spark.getCondition).getOrElse("") match {
      case "PATH_NOT_FOUND" | "TABLE_OR_VIEW_NOT_FOUND"            => Some(ErrorKind.NotFound)
      case "PATH_ALREADY_EXISTS" | "TABLE_OR_VIEW_ALREADY_EXISTS"  => Some(ErrorKind.Conflict)
      // A JDBC table that exists, with ErrorIfExists, still has a legacy condition: its message says it.
      case condition if condition.startsWith("_LEGACY_ERROR") && String.valueOf(error.getMessage).contains("already exists") =>
        Some(ErrorKind.Conflict)
      case _ => None
    }

  /** PostgreSQL's SQL states: https://www.postgresql.org/docs/current/errcodes-appendix.html */
  private def sqlStateKind(state: String): Option[ErrorKind] =
    state match {
      case "42P01" | "3D000" | "3F000" => Some(ErrorKind.NotFound) // no such table, database, schema
      case "42P07"                     => Some(ErrorKind.Conflict) // the table already exists
      case s if s.startsWith("08")     => Some(ErrorKind.Unavailable) // can't connect
      case s if s.startsWith("22") || s.startsWith("23") || s == "42703" || s == "42804" =>
        Some(ErrorKind.Rejected) // data that doesn't fit: bad value, constraint, unknown column, wrong type
      case _ => None
    }
}
