package gn.oss.data.highway.engine.ops

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.Elastic
import gn.oss.data.highway.engine.Errors
import gn.oss.data.highway.models.{
  DataHighwayElasticResponse,
  DataHighwayError,
  ErrorKind,
  DataHighwaySuccessResponse,
  ElasticOperation,
  IndexCreation,
  IndexDeletion,
  IndexMapping
}
import org.typelevel.log4cats.Logger

/** Elasticsearch index administration. */
class ElasticAdminOps[F[_]: MonadThrow: Logger](elastic: Elastic[F]) {

  def execute(operation: ElasticOperation): F[DataHighwaySuccessResponse] =
    operation match {
      case IndexCreation(index, mapping) =>
        val created = elastic.createIndex(index)
        val withMapping = mapping.fold(created)(raw => created >> elastic.putMapping(index, raw))
        outcome(index, "create the index")(withMapping, "Index created successfully", "The index was not created")
      case IndexDeletion(index) =>
        outcome(index, "delete the index")(elastic.deleteIndex(index), "Index deleted successfully", "The index was not deleted")
      case IndexMapping(index, mapping) =>
        outcome(index, "add the mapping")(
          elastic.putMapping(index, mapping),
          "Mapping added successfully",
          "The mapping was not added"
        )
    }

  private def outcome(index: String, action: String)(
    acknowledged: F[Boolean],
    done: String,
    notDone: String
  ): F[DataHighwaySuccessResponse] =
    acknowledged.attempt.flatMap {
      case Right(true)  => Logger[F].info(s"'$index': $done").as(DataHighwayElasticResponse(index, done))
      // Not acknowledged: the cluster didn't confirm in time; the change may still happen.
      case Right(false) =>
        val error = DataHighwayError(s"$notDone: Elasticsearch did not acknowledge it in time.", s"Index '$index'", ErrorKind.Unavailable)
        Logger[F].warn(error.getMessage) >> MonadThrow[F].raiseError(error)
      case Left(error) =>
        // What Elasticsearch refuses here (a mapping it can't parse) is part of the request.
        val reported = Errors.from(error) match {
          case DataHighwayError(message, cause, ErrorKind.Rejected) => DataHighwayError(message, cause, ErrorKind.InvalidRequest)
          case other                                                => other
        }
        Logger[F].error(error)(s"An error occurred when trying to $action '$index'") >> MonadThrow[F].raiseError(reported)
    }
}
