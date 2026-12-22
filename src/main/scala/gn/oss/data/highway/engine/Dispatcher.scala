package gn.oss.data.highway.engine

import cats.MonadThrow
import cats.effect.{ExitCode, IO, IOApp}
import cats.syntax.all.*
import com.typesafe.config.{ConfigFactory, ConfigRenderOptions}
import gn.oss.data.highway.DataHighway
import gn.oss.data.highway.configs.AppConfig
import gn.oss.data.highway.engine.converter.FileConverter
import gn.oss.data.highway.engine.extractors.{DBConnectorExtractor, ElasticExtractor, KafkaExtractor}
import gn.oss.data.highway.engine.ops.{ElasticAdminOps, KafkaAdminOps}
import gn.oss.data.highway.engine.sinks.{DBConnectorSink, ElasticSink, KafkaSink}
import gn.oss.data.highway.models.DataHighwayRuntimeException.{MustNotHaveSaveModeError, RouteError}
import gn.oss.data.highway.models.{
  Channel,
  DBConnector,
  DataHighwaySuccessResponse,
  ElasticOps,
  Elasticsearch,
  File,
  JsonCodecs,
  Kafka,
  KafkaOps,
  PureKafkaConsumer,
  PureKafkaStreamsConsumer,
  Route
}
import org.typelevel.log4cats.Logger

/** Sends each route or operation to the engine part that handles it. */
class Dispatcher[F[_]: MonadThrow: Logger](
  fileConverter: FileConverter[F],
  dbConnectorSink: DBConnectorSink[F],
  elasticSink: ElasticSink[F],
  kafkaSink: KafkaSink[F],
  dbConnectorExtractor: DBConnectorExtractor[F],
  elasticExtractor: ElasticExtractor[F],
  kafkaExtractor: KafkaExtractor[F],
  elasticAdminOps: ElasticAdminOps[F],
  kafkaAdminOps: KafkaAdminOps[F]
) {

  def apply(channel: Channel): F[DataHighwaySuccessResponse] =
    Logger[F].info(s"$channel route is activated ...") >> {
      channel match {
        case ElasticOps(operation) => elasticAdminOps.execute(operation)
        case KafkaOps(operation)   => kafkaAdminOps.execute(operation)
        case Route(input: File, output: File, storage, saveMode) =>
          fileConverter.handleChannel(input, output, storage, saveMode)
        case Route(input: File, output: DBConnector, storage, saveMode) =>
          dbConnectorSink.handleDBConnectorChannel(input, output, storage, saveMode)
        // Elasticsearch and Kafka have no save mode, whatever the input (as for routes from a database).
        case Route(_: File, _: Elasticsearch | _: Kafka, _, Some(_)) => MonadThrow[F].raiseError(MustNotHaveSaveModeError)
        case Route(input: File, output: Elasticsearch, storage, _) =>
          elasticSink.handleElasticsearchChannel(input, output, storage)
        case Route(input: File, output: Kafka, storage, _) =>
          kafkaSink.handleKafkaChannel(input, output, storage)
        case Route(input: DBConnector, output, _, saveMode) =>
          dbConnectorExtractor.extractRows(input, output, saveMode)
        case Route(input: Elasticsearch, output, storage, saveMode) =>
          elasticExtractor.saveDocuments(input, output, storage, saveMode)
        case Route(_: Kafka, _: Kafka, _, Some(_))    => MonadThrow[F].raiseError(MustNotHaveSaveModeError)
        case Route(input: Kafka, output: Kafka, _, _) => kafkaSink.mirrorTopic(input, output)
        case Route(input: Kafka, output, storage, saveMode) =>
          kafkaExtractor.consumeFromTopic(input, output, storage, saveMode)
        case _ => MonadThrow[F].raiseError(RouteError)
      }
    }
}

/**
  * Runs the route in the configuration's `route` block (the REST API's request format, see the README) and exits;
  * a route that starts a background job keeps running until stopped.
  */
object Dispatcher extends IOApp {

  def run(args: List[String]): IO[ExitCode] =
    for {
      config <- AppConfig.load[IO]
      route <- readRoute
      _ <- DataHighway.resource[IO](config).use { dispatcher =>
        dispatcher(route).flatMap(response => IO.println(response)) >> IO.whenA(runsInBackground(route))(IO.never)
      }
    } yield ExitCode.Success

  private val readRoute: IO[Route] =
    IO.blocking(ConfigFactory.load().getValue("route").render(ConfigRenderOptions.concise())).flatMap { json =>
      io.circe.jawn.parse(json).flatMap(_.as[Route](using JsonCodecs.routeDecoder)) match {
        case Right(route) => IO.pure(route)
        case Left(invalid: io.circe.DecodingFailure) =>
          IO.raiseError(new IllegalArgumentException(s"Invalid route in the configuration: ${JsonCodecs.describe(invalid)}"))
        case Left(error) =>
          IO.raiseError(new IllegalArgumentException(s"Invalid route in the configuration: ${error.getMessage}"))
      }
    }

  /** Kafka-to-Kafka mirrors and the continuous Kafka consumers run as background jobs. */
  private def runsInBackground(route: Route): Boolean =
    route match {
      case Route(_: Kafka, _: Kafka, _, _) => true
      case Route(Kafka(_, Some(_: PureKafkaConsumer | _: PureKafkaStreamsConsumer)), _, _, _) => true
      case _ => false
    }
}
