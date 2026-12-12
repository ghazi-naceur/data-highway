package gn.oss.data.highway.engine

import cats.effect.IO
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.{Earliest, Latest}
import io.github.embeddedkafka.{EmbeddedKafka, EmbeddedKafkaConfig}
import org.apache.kafka.common.serialization.{Deserializer, StringDeserializer}
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

import java.nio.file.Files
import scala.concurrent.duration.*

/** Spark's Kafka connector (`spark-sql-kafka-0-10`) against a real broker: it runs on the kafka-clients jar this
  * build picks, which may be newer than the one Spark is built against, so these tests vouch for the pairing.
  */
class KafkaExtractorSpec extends AnyWordSpecLike with Matchers with EmbeddedKafka with TestHelper {

  private given Deserializer[String] = new StringDeserializer

  private def brokers(using config: EmbeddedKafkaConfig) = s"localhost:${config.kafkaPort}"

  /** Waits up to `timeout` for `number` messages: Spark jobs take longer to start than embedded-kafka's default 5 s. */
  private def consume(topic: String, number: Int, timeout: FiniteDuration = 60.seconds)(using EmbeddedKafkaConfig) =
    consumeNumberMessagesFromTopics[String](Set(topic), number, timeout = timeout).getOrElse(topic, Nil)

  "DataFrames.writeTopic" should {
    "publish each row as a JSON value" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0)) { implicit config =>
        val names = dataFrame(StructType(Seq(StructField("name", StringType))), Seq("a"), Seq("b"))
        run(frames.writeTopic(names, brokers, "spark-out")) shouldBe Right(())
        consume("spark-out", 2).sorted shouldBe List("""{"name":"a"}""", """{"name":"b"}""")
      }
    }
  }

  "DataFrames.readTopic" should {
    "read a topic from its start, even when asked for the latest offset" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0)) { implicit config =>
        publishStringMessageToKafka("spark-in", "one")
        publishStringMessageToKafka("spark-in", "two")
        run(frames.readTopic(brokers, "spark-in", Latest)).map(_.sorted) shouldBe
          Right(List("""{"value":"one"}""", """{"value":"two"}"""))
      }
    }
  }

  "DataFrames.mirrorTopic" should {
    "copy a topic into another with Structured Streaming while it runs" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0)) { implicit config =>
        publishStringMessageToKafka("mirror-in", "copied")
        val checkpoint = Files.createTempDirectory("dh-mirror-checkpoint").toString
        val copied = frames
          .mirrorTopic(brokers, "mirror-in", "mirror-out", Earliest, checkpoint)
          .background
          .use(_ => IO.blocking(consume("mirror-out", 1)))
        run(copied) shouldBe Right(List("copied"))
      }
    }
  }
}
