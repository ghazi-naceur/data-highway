package gn.oss.data.highway.engine.sinks

import cats.effect.{Async, Resource}
import cats.syntax.all.*
import gn.oss.data.highway.algebras.{DataFrames, HdfsFiles, Jobs, KafkaClient, LocalFiles, Workspace}
import gn.oss.data.highway.engine.Routes
import gn.oss.data.highway.engine.ops.KafkaAdminOps
import gn.oss.data.highway.models
import gn.oss.data.highway.models.DataHighwayRuntimeException.{
  KafkaMirrorSupportModeError,
  KafkaProducerMissingModeError,
  KafkaProducerSupportModeError,
  MustHaveFileSystemError
}
import gn.oss.data.highway.models.{
  DataHighwaySuccessResponse,
  DataType,
  HDFS,
  Kafka,
  Local,
  PureKafkaProducer,
  PureKafkaStreamsProducer,
  SparkKafkaPluginProducer,
  SparkKafkaPluginStreamsProducer,
  Storage,
  XLSX
}
import org.typelevel.log4cats.Logger

import java.io.File

/** Files to Kafka, and Kafka to Kafka. */
class KafkaSink[F[_]: Async: Logger](
  local: LocalFiles[F],
  hdfs: HdfsFiles[F],
  frames: DataFrames[F],
  kafka: KafkaClient[F],
  kafkaAdmin: KafkaAdminOps[F],
  workspace: Workspace[F],
  jobs: Jobs[F]
) {

  /** Publishes every dataset under the input path, moves each to `processed`, then empties the input folder. */
  def handleKafkaChannel(input: models.File, output: Kafka, storage: Option[Storage]): F[DataHighwaySuccessResponse] = {
    val basePath = new File(input.path).getParent
    (storage, output.kafkaMode) match {
      case (_, None) => Async[F].raiseError(KafkaProducerMissingModeError) // before any folder is touched
      case (Some(HDFS), _) =>
        Routes.respond(input, output) {
          hdfs.listFolders(input.path).flatMap(_.traverse_(publishFolder(input.dataType, _, output, basePath, storage))) >>
            hdfs.cleanup(input.path)
        }
      case (Some(Local), _) =>
        Routes.respond(input, output) {
          local
            .listNonEmptyFoldersRecursively(input.path)
            .flatMap(_.traverse_(publishFolder(input.dataType, _, output, basePath, storage))) >>
            local.cleanup(input.path)
        }
      case (None, _) => Async[F].raiseError(MustHaveFileSystemError)
    }
  }

  /**
    * Copies a topic into another, in the background, until the application stops or the copy fails. Both topics
    * must exist. Returns once the job has started.
    */
  def mirrorTopic(input: Kafka, output: Kafka): F[DataHighwaySuccessResponse] = {
    def bothTopics(brokers: String) =
      kafkaAdmin.requireTopic(input.topic, brokers) >> kafkaAdmin.requireTopic(output.topic, brokers)
    input.kafkaMode match {
      case Some(PureKafkaStreamsProducer(brokers, streamAppId, offset)) =>
        bothTopics(brokers) >> Routes.respond(input, output) {
          // The job ends, and logs why, if the Kafka Streams app stops by itself.
          jobs.start(s"kafka-streams-mirror-$streamAppId", kafka.mirror(streamAppId, brokers, input.topic, output.topic, offset))(
            stopped => stopped
          )
        }
      case Some(SparkKafkaPluginStreamsProducer(brokers, offset)) =>
        bothTopics(brokers) >> Routes.respond(input, output) {
          workspace.temporary("checkpoint", None).flatMap { checkpoint =>
            jobs.start(s"spark-mirror-${input.topic}-${output.topic}", Resource.unit[F]) { _ =>
              frames.mirrorTopic(brokers, input.topic, output.topic, offset, checkpoint.path)
            }
          }
        }
      // Checked before the topics: the mode is the request's mistake whatever the topics.
      case _ => Async[F].raiseError(KafkaMirrorSupportModeError)
    }
  }

  /** Publishes one dataset folder, with the output's producer mode, then moves it to `processed`. */
  private def publishFolder(
    dataType: DataType,
    folder: String,
    output: Kafka,
    basePath: String,
    storage: Option[Storage]
  ): F[Unit] =
    (storage, output.kafkaMode) match {
      case (Some(filesystem), Some(mode)) =>
        kafkaAdmin.requireTopic(output.topic, mode.brokers) >>
          (mode match {
            case PureKafkaProducer(brokers) =>
              publishPathContent(dataType, folder, output.topic, basePath, filesystem, brokers)
            case SparkKafkaPluginProducer(brokers) =>
              publishWithSparkKafkaPlugin(dataType, folder, filesystem, brokers, output.topic, basePath)
            case _ => Async[F].raiseError(KafkaProducerSupportModeError)
          })
      case _ => Async[F].raiseError(MustHaveFileSystemError)
    }

  /** With Spark's Kafka writer: each row as a JSON record. */
  private def publishWithSparkKafkaPlugin(
    dataType: DataType,
    inputPath: String,
    storage: Storage,
    brokers: String,
    topic: String,
    basePath: String
  ): F[Unit] =
    Logger[F].info(s"Sending data through Spark Kafka Plugin to '$topic'.") >>
      ((dataType, storage) match {
        case (XLSX, _) =>
          xlsxFiles(inputPath, storage).flatMap(_.traverse_(file => frames.load(dataType, file).flatMap(frames.writeTopic(_, brokers, topic)))) >>
            moveToProcessed(inputPath, basePath, storage)
        case (_, HDFS) =>
          frames.load(dataType, inputPath).flatMap(frames.writeTopic(_, brokers, topic)) >>
            moveToProcessed(inputPath, basePath, storage)
        case (_, Local) =>
          local.listNonEmptyFoldersRecursively(inputPath).flatMap(_.traverse_ { folder =>
            frames.load(dataType, folder).flatMap(frames.writeTopic(_, brokers, topic)) >>
              local.movePathContent(new File(folder).getAbsolutePath, s"$basePath/processed")
          })
      })

  /** With a Kafka producer: the rows are collected as JSON lines and sent one by one. */
  private def publishPathContent(
    dataType: DataType,
    inputPath: String,
    topic: String,
    basePath: String,
    storage: Storage,
    brokers: String
  ): F[Unit] = {
    val lines = dataType match {
      case XLSX => xlsxFiles(inputPath, storage).flatMap(_.flatTraverse(file => frames.load(dataType, file).flatMap(frames.jsonLines)))
      case _    => frames.load(dataType, inputPath).flatMap(frames.jsonLines)
    }
    lines.flatMap(kafka.publish(brokers, topic, _)) >> moveToProcessed(inputPath, basePath, storage)
  }

  private def xlsxFiles(input: String, storage: Storage): F[List[String]] =
    storage match {
      case HDFS  => hdfs.listFilesRecursively(input)
      case Local => local.listFilesRecursively(new File(input), XLSX.extension).map(_.map(_.getAbsolutePath))
    }

  private def moveToProcessed(input: String, basePath: String, storage: Storage): F[Unit] =
    storage match {
      case HDFS  => hdfs.movePathContent(input, basePath).void
      case Local => local.movePathContent(input, s"$basePath/processed").void
    }
}
