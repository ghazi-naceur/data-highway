package gn.oss.data.highway.engine

import gn.oss.data.highway.models.{DataHighwayError, ErrorKind}
import org.apache.kafka.common.errors.{RecordTooLargeException, TopicExistsException, UnknownTopicOrPartitionException}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.FileNotFoundException
import java.net.ConnectException
import java.sql.SQLException
import java.util.concurrent.ExecutionException

class ErrorsSpec extends AnyFlatSpec with Matchers {

  "Errors.from" should "keep a domain error as it is" in {
    val domain = DataHighwayError("Refused", "why", ErrorKind.Conflict)
    Errors.from(domain) shouldBe domain
  }

  it should "keep the message and cause of any other exception, with its kind" in {
    Errors.from(new FileNotFoundException("no folder")) shouldBe DataHighwayError("no folder", "", ErrorKind.NotFound)
    val wrapped = new RuntimeException("outer", new ConnectException("refused"))
    Errors.from(wrapped) shouldBe DataHighwayError("outer", "java.net.ConnectException: refused", ErrorKind.Unavailable)
  }

  it should "unwrap an ExecutionException, which only carries the exception that matters" in {
    Errors.from(new ExecutionException(new TopicExistsException("exists"))) shouldBe
      DataHighwayError("exists", "", ErrorKind.Conflict)
  }

  it should "name the exception when it has no message" in {
    Errors.from(new IllegalStateException()) shouldBe DataHighwayError("IllegalStateException", "", ErrorKind.Failed)
  }

  "Errors.classify" should "find the kind anywhere in the chain of causes" in {
    Errors.classify(new RuntimeException("a", new IllegalStateException("b", new UnknownTopicOrPartitionException("c")))) shouldBe
      ErrorKind.NotFound
  }

  it should "give Failed when no exception in the chain has a known kind" in {
    Errors.classify(new RuntimeException("a", new IllegalStateException("b"))) shouldBe ErrorKind.Failed
  }

  it should "classify Kafka's refusals" in {
    Errors.classify(new RecordTooLargeException("too big")) shouldBe ErrorKind.Rejected
    Errors.classify(new TopicExistsException("exists")) shouldBe ErrorKind.Conflict
  }

  it should "classify PostgreSQL errors by their SQL state" in {
    def sql(state: String) = new SQLException("failed", state)
    Errors.classify(sql("42P01")) shouldBe ErrorKind.NotFound // no such table
    Errors.classify(sql("3D000")) shouldBe ErrorKind.NotFound // no such database
    Errors.classify(sql("42P07")) shouldBe ErrorKind.Conflict // the table exists
    Errors.classify(sql("08001")) shouldBe ErrorKind.Unavailable // can't connect
    Errors.classify(sql("22P02")) shouldBe ErrorKind.Rejected // a value of the wrong type
    Errors.classify(sql("XX000")) shouldBe ErrorKind.Failed
  }

  it should "stop at a cause that is its own cause" in {
    val looping = new RuntimeException("loop") {
      override def getCause: Throwable = this
    }
    Errors.classify(looping) shouldBe ErrorKind.Failed
  }

  "ErrorKind" should "give each kind its HTTP status" in {
    ErrorKind.values.map(kind => kind -> kind.status).toMap shouldBe Map(
      ErrorKind.InvalidRequest -> 400,
      ErrorKind.NotFound -> 404,
      ErrorKind.Conflict -> 409,
      ErrorKind.Rejected -> 422,
      ErrorKind.Failed -> 500,
      ErrorKind.Unavailable -> 503
    )
  }
}
