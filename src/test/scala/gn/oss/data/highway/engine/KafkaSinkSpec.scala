package gn.oss.data.highway.engine

import cats.effect.IO
import cats.effect.std.Dispatcher
import gn.oss.data.highway.algebras.KafkaClient
import gn.oss.data.highway.helper.TestHelper
import gn.oss.data.highway.models.Earliest
import io.github.embeddedkafka.{EmbeddedKafka, EmbeddedKafkaConfig}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpecLike

class KafkaSinkSpec extends AnyWordSpecLike with Matchers with BeforeAndAfterEach with EmbeddedKafka with TestHelper {

  private val record = "{\"some-key\":\"some value\"}"

  /** Runs `use` with a Kafka client, giving its error as a `Left`. */
  private def withClient[A](use: KafkaClient[IO] => IO[A]): Either[Throwable, A] =
    run(Dispatcher.sequential[IO].use(dispatcher => use(KafkaClient.make[IO](dispatcher))))

  "KafkaClient.publish" should {
    "publish lines to a topic" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0, zooKeeperPort = 0)) { implicit actualConfig =>
        withClient(_.publish(s"localhost:${actualConfig.kafkaPort}", "topic-1", List(record, record, record))) shouldBe Right(())
        consumeFirstStringMessageFrom("topic-1") shouldBe record
      }
    }

    "fail without a topic" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0, zooKeeperPort = 0)) { implicit actualConfig =>
        withClient(_.publish(s"localhost:${actualConfig.kafkaPort}", null, List(""))).swap.toOption.get shouldBe a[Throwable]
      }
    }
  }

  "KafkaClient.mirror" should {
    "copy a topic into another with Kafka Streams while it runs" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0, zooKeeperPort = 0)) { implicit actualConfig =>
        publishStringMessageToKafka("topic-3", record)
        val copied = withClient(
          _.mirror("stream-app-2", s"localhost:${actualConfig.kafkaPort}", "topic-3", "topic-4", Earliest)
            .use(_ => IO.blocking(consumeFirstStringMessageFrom("topic-4")))
        )
        copied shouldBe Right(record)
      }
    }

    "fail to start with an invalid configuration" in {
      withRunningKafkaOnFoundPort(EmbeddedKafkaConfig(kafkaPort = 0, zooKeeperPort = 0)) { _ =>
        withClient(_.mirror("", "", "", "", Earliest).use(_ => IO.unit)).swap.toOption.get shouldBe a[Throwable]
      }
    }
  }
}
