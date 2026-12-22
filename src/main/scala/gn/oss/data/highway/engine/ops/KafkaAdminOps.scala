package gn.oss.data.highway.engine.ops

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.KafkaClient
import gn.oss.data.highway.engine.Errors
import gn.oss.data.highway.models.DataHighwayRuntimeException.KafkaTopicNotFoundError
import gn.oss.data.highway.models.{
  DataHighwayKafkaResponse,
  DataHighwayKafkaTopicsListResponse,
  DataHighwaySuccessResponse,
  KafkaOperation,
  TopicCreation,
  TopicDeletion,
  TopicsList
}
import org.typelevel.log4cats.Logger

/** Kafka topic administration. */
class KafkaAdminOps[F[_]: MonadThrow: Logger](kafka: KafkaClient[F]) {

  def execute(operation: KafkaOperation): F[DataHighwaySuccessResponse] =
    operation match {
      case TopicCreation(topic, brokers, partitions, replicationFactor) =>
        val message = s"The topic '$topic' was successfully created."
        reported(kafka.createTopic(brokers, topic, partitions, replicationFactor)) >>
          Logger[F].info(message).as(DataHighwayKafkaResponse(topic, message))
      case TopicDeletion(topic, brokers) =>
        val message = s"The topic '$topic' was successfully deleted."
        reported(kafka.deleteTopic(brokers, topic)) >> Logger[F].info(message).as(DataHighwayKafkaResponse(topic, message))
      case TopicsList(brokers) => listTopics(brokers).widen
    }

  def listTopics(brokers: String): F[DataHighwayKafkaTopicsListResponse] =
    reported(kafka.listTopics(brokers))
      .map(DataHighwayKafkaTopicsListResponse(_, "All available Kafka topics retrieved successfully"))

  /** Fails with `KafkaTopicNotFoundError` unless the topic exists. */
  def requireTopic(topic: String, brokers: String): F[Unit] =
    listTopics(brokers).flatMap(found => MonadThrow[F].raiseUnless(found.topics.contains(topic))(KafkaTopicNotFoundError(topic)))

  private def reported[A](operation: F[A]): F[A] =
    operation.handleErrorWith { error =>
      Logger[F].error(error)("Kafka operation failed") >> MonadThrow[F].raiseError(Errors.from(error))
    }
}
