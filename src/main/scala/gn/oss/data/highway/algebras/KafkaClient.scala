package gn.oss.data.highway.algebras

import cats.effect.std.Dispatcher
import cats.effect.{Resource, Sync}
import cats.syntax.all.*
import gn.oss.data.highway.models.Offset
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{Serdes, StringDeserializer, StringSerializer}
import org.apache.kafka.streams.scala.StreamsBuilder
import org.apache.kafka.streams.{KafkaStreams, StreamsConfig}
import org.typelevel.log4cats.Logger

import java.time.Duration
import java.util.{Collections, Properties, UUID}
import scala.jdk.CollectionConverters.*

/** Kafka clients. Every call names its brokers: they come from the request. */
trait KafkaClient[F[_]] {

  def createTopic(brokers: String, topic: String, partitions: Int, replicationFactor: Short): F[Unit]

  def deleteTopic(brokers: String, topic: String): F[Unit]

  def listTopics(brokers: String): F[List[String]]

  /** Sends each line as a record (random key); returns once all are sent. */
  def publish(brokers: String, topic: String, lines: List[String]): F[Unit]

  /** The values one consumer of `group` gets from one poll (1 second), committed automatically. */
  def poll(brokers: String, topic: String, group: String, offset: Offset): F[List[String]]

  /** A Kafka Streams app copying `input` into `output`, running while the resource is held. */
  def mirror(appId: String, brokers: String, input: String, output: String, offset: Offset): Resource[F, Unit]

  /** A Kafka Streams app running `onValue` for each value of `topic`, while the resource is held. */
  def consume(appId: String, brokers: String, topic: String, offset: Offset)(onValue: String => F[Unit]): Resource[F, Unit]
}

object KafkaClient {

  def make[F[_]: Sync: Logger](dispatcher: Dispatcher[F]): KafkaClient[F] = new KafkaClient[F] {
    private val F = Sync[F]

    private def properties(entries: (String, AnyRef)*): Properties = {
      val props = new Properties()
      entries.foreach((key, value) => props.put(key, value))
      props
    }

    private def admin(brokers: String): Resource[F, AdminClient] =
      Resource.fromAutoCloseable(
        F.blocking(AdminClient.create(properties(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers)))
      )

    private def consumer(props: Properties): Resource[F, KafkaConsumer[String, String]] =
      Resource.fromAutoCloseable(F.blocking(new KafkaConsumer[String, String](props)))

    def createTopic(brokers: String, topic: String, partitions: Int, replicationFactor: Short): F[Unit] =
      admin(brokers).use { client =>
        F.interruptible {
          client.createTopics(Collections.singleton(new NewTopic(topic, partitions, replicationFactor))).values().get(topic).get()
        }.void
      }

    def deleteTopic(brokers: String, topic: String): F[Unit] =
      admin(brokers).use { client =>
        F.interruptible(client.deleteTopics(Collections.singleton(topic)).topicNameValues().get(topic).get()).void
      }

    def listTopics(brokers: String): F[List[String]] =
      consumer(
        properties(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
          ConsumerConfig.GROUP_ID_CONFIG -> "list-topics-consumer-group",
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName
        )
      ).use(client => F.blocking(client.listTopics().asScala.keys.toList))

    def publish(brokers: String, topic: String, lines: List[String]): F[Unit] =
      Resource
        .fromAutoCloseable(
          F.blocking(
            new KafkaProducer[String, String](
              properties(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName
              )
            )
          )
        )
        .use { producer =>
          lines.traverse_ { line =>
            F.blocking(producer.send(new ProducerRecord[String, String](topic, UUID.randomUUID().toString, line))) >>
              Logger[F].info(s"Topic: '$topic' - Sent data: '$line'")
          } >> F.blocking(producer.flush())
        }

    def poll(brokers: String, topic: String, group: String, offset: Offset): F[List[String]] =
      consumer(
        properties(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> offset.value,
          ConsumerConfig.GROUP_ID_CONFIG -> group
        )
      ).use { client =>
        F.blocking {
          client.subscribe(Collections.singletonList(topic))
          client.poll(Duration.ofSeconds(1)).asScala.toList
        }.flatTap(_.traverse_ { record =>
          Logger[F].info(
            s"Topic: ${record.topic()}, Key: ${record.key()}, Value: ${record.value()}, " +
              s"Offset: ${record.offset()}, Partition: ${record.partition()}"
          )
        }).map(_.map(_.value()))
      }

    private def streamsProperties(appId: String, brokers: String, offset: Offset): Properties =
      properties(
        StreamsConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
        StreamsConfig.APPLICATION_ID_CONFIG -> appId,
        StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG -> Serdes.String().getClass,
        StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG -> Serdes.String().getClass,
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> offset.value
      )

    /** Starts the topology that `build` defines; closes the app (10 seconds at most) on release. */
    private def run(appId: String, brokers: String, offset: Offset)(build: StreamsBuilder => Unit): Resource[F, Unit] =
      Resource
        .make(F.blocking {
          val builder = new StreamsBuilder
          build(builder)
          val streams = new KafkaStreams(builder.build(), streamsProperties(appId, brokers, offset))
          streams.start()
          streams
        })(streams => F.blocking(streams.close(Duration.ofSeconds(10))).void)
        .void

    def mirror(appId: String, brokers: String, input: String, output: String, offset: Offset): Resource[F, Unit] = {
      import org.apache.kafka.streams.scala.ImplicitConversions.*
      import org.apache.kafka.streams.scala.serialization.Serdes.*
      Resource.eval(Logger[F].info(s"Sending data through Kafka streams from '$input' to '$output'.")) >>
        run(appId, brokers, offset)(_.stream[String, String](input).to(output))
    }

    def consume(appId: String, brokers: String, topic: String, offset: Offset)(onValue: String => F[Unit]): Resource[F, Unit] = {
      import org.apache.kafka.streams.scala.ImplicitConversions.*
      import org.apache.kafka.streams.scala.serialization.Serdes.*
      // Kafka Streams calls back on its own threads: the dispatcher runs the effect there, one value at a time.
      run(appId, brokers, offset)(_.stream[String, String](topic).foreach((_, value) => dispatcher.unsafeRunSync(onValue(value))))
    }
  }
}
