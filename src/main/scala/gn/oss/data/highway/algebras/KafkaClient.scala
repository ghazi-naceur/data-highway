package gn.oss.data.highway.algebras

import cats.effect.std.Dispatcher
import cats.effect.{Async, Deferred, Resource}
import cats.syntax.all.*
import gn.oss.data.highway.models.Offset
import org.apache.kafka.clients.admin.{AdminClient, AdminClientConfig, NewTopic}
import org.apache.kafka.clients.consumer.{ConsumerConfig, KafkaConsumer}
import org.apache.kafka.clients.producer.{KafkaProducer, ProducerConfig, ProducerRecord}
import org.apache.kafka.common.serialization.{Serdes, StringDeserializer, StringSerializer}
import org.apache.kafka.streams.kstream.{Consumed, KStream, Produced}
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
import org.apache.kafka.streams.{KafkaStreams, StreamsBuilder, StreamsConfig}
import org.typelevel.log4cats.Logger

import java.time.Duration
import java.util.{Collections, Properties, UUID}
import scala.jdk.CollectionConverters.*

/** Kafka clients. Every call names its brokers: they come from the request. */
trait KafkaClient[F[_]] {

  def createTopic(brokers: String, topic: String, partitions: Int, replicationFactor: Short): F[Unit]

  def deleteTopic(brokers: String, topic: String): F[Unit]

  def listTopics(brokers: String): F[List[String]]

  /** Sends each line as a record (random key); returns once the broker confirmed every record, or fails on the first it refused. */
  def publish(brokers: String, topic: String, lines: List[String]): F[Unit]

  /**
    * Polls once (1 second) as a consumer of `group`, hands the values to `handle`, and commits their offsets only once
    * `handle` succeeded: values it failed on are polled again next time.
    *
    * @return How many values were handled
    */
  def poll(brokers: String, topic: String, group: String, offset: Offset)(handle: List[String] => F[Unit]): F[Int]

  /**
    * A Kafka Streams app copying `input` into `output`, running while the resource is held.
    *
    * @return An effect that ends, failing, if the app stops by itself (a stream thread failed)
    */
  def mirror(appId: String, brokers: String, input: String, output: String, offset: Offset): Resource[F, F[Unit]]

  /**
    * A Kafka Streams app running `onValue` for each value of `topic`, while the resource is held. If `onValue` fails,
    * the app stops without committing that value, which is read again when a new app starts.
    *
    * @return An effect that ends, failing, if the app stops by itself
    */
  def consume(appId: String, brokers: String, topic: String, offset: Offset)(onValue: String => F[Unit]): Resource[F, F[Unit]]
}

object KafkaClient {

  /** How long a request waits for unreachable brokers before failing, instead of Kafka's default minute. */
  private val apiTimeoutMs = "15000"

  def make[F[_]: Async: Logger](dispatcher: Dispatcher[F]): KafkaClient[F] = new KafkaClient[F] {
    private val F = Async[F]

    private def properties(entries: (String, AnyRef)*): Properties = {
      val props = new Properties()
      entries.foreach((key, value) => props.put(key, value))
      props
    }

    private def admin(brokers: String): Resource[F, AdminClient] =
      Resource.fromAutoCloseable(
        F.blocking(
          AdminClient.create(
            properties(
              AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
              AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG -> apiTimeoutMs,
              AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG -> apiTimeoutMs
            )
          )
        )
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
          ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG -> apiTimeoutMs,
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
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG -> classOf[StringSerializer].getName,
                ProducerConfig.MAX_BLOCK_MS_CONFIG -> apiTimeoutMs // waiting for unreachable brokers' metadata
              )
            )
          )
        )
        .use { producer =>
          // `send` only queues the record: its future says whether the broker took it, and `flush` doesn't.
          lines
            .traverse(line => F.blocking(producer.send(new ProducerRecord[String, String](topic, UUID.randomUUID().toString, line))))
            .flatTap(_ => F.blocking(producer.flush()))
            .flatMap(_.traverse_(sent => F.blocking(sent.get())))
            .adaptError { case wrapped: java.util.concurrent.ExecutionException if wrapped.getCause != null => wrapped.getCause } >>
            Logger[F].info(s"Topic: '$topic' - ${lines.size} records sent.")
        }

    def poll(brokers: String, topic: String, group: String, offset: Offset)(handle: List[String] => F[Unit]): F[Int] =
      consumer(
        properties(
          ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
          ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
          ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG -> classOf[StringDeserializer].getName,
          ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> offset.value,
          ConsumerConfig.GROUP_ID_CONFIG -> group,
          ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG -> "false", // committed below, once the values are handled
          ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG -> apiTimeoutMs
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
          // Committed even when empty: a new consumer of the group then starts from here, not from `offset` again
          // (with `latest`, records published between two polls would be skipped).
          .flatMap(values => handle(values) >> F.blocking(client.commitSync()).as(values.size))
      }

    private def streamsProperties(appId: String, brokers: String, offset: Offset): Properties =
      properties(
        StreamsConfig.BOOTSTRAP_SERVERS_CONFIG -> brokers,
        StreamsConfig.APPLICATION_ID_CONFIG -> appId,
        StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG -> Serdes.String().getClass,
        StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG -> Serdes.String().getClass,
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG -> offset.value
      )

    /**
      * Starts the topology that `build` defines; closes the app (10 seconds at most) on release. A stream thread that
      * fails shuts the app down, rather than being replaced to fail again on the same record.
      *
      * @return An effect that ends, failing with the thread's error, once the app has stopped by itself
      */
    private def run(appId: String, brokers: String, offset: Offset)(build: StreamsBuilder => Unit): Resource[F, F[Unit]] =
      Resource.eval(Deferred[F, Throwable]).flatMap { stopped =>
        Resource
          .make(F.blocking {
            val builder = new StreamsBuilder
            build(builder)
            val streams = new KafkaStreams(builder.build(), streamsProperties(appId, brokers, offset))
            streams.setUncaughtExceptionHandler(new StreamsUncaughtExceptionHandler {
              def handle(error: Throwable): StreamThreadExceptionResponse = {
                dispatcher.unsafeRunAndForget(stopped.complete(error))
                StreamThreadExceptionResponse.SHUTDOWN_CLIENT
              }
            })
            streams.start()
            streams
          })(streams => F.blocking(streams.close(Duration.ofSeconds(10))).void)
          .as(stopped.get.flatMap(error => F.raiseError[Unit](error)))
      }

    private def strings(builder: StreamsBuilder, topic: String): KStream[String, String] =
      builder.stream(topic, Consumed.`with`(Serdes.String(), Serdes.String()))

    def mirror(appId: String, brokers: String, input: String, output: String, offset: Offset): Resource[F, F[Unit]] =
      Resource.eval(Logger[F].info(s"Sending data through Kafka streams from '$input' to '$output'.")) >>
        run(appId, brokers, offset)(strings(_, input).to(output, Produced.`with`(Serdes.String(), Serdes.String())))

    def consume(appId: String, brokers: String, topic: String, offset: Offset)(onValue: String => F[Unit]): Resource[F, F[Unit]] =
      // Kafka Streams calls back on its own threads: the dispatcher runs the effect there, one value at a time.
      run(appId, brokers, offset)(strings(_, topic).foreach((_, value) => dispatcher.unsafeRunSync(onValue(value))))
  }
}
