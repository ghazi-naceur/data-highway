package gn.oss.data.highway.engine.ops

import cats.MonadThrow
import cats.syntax.all.*
import gn.oss.data.highway.algebras.Elastic
import gn.oss.data.highway.models.{
  DataHighwayElasticResponse,
  DataHighwayError,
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
        outcome(index, "create the index")(withMapping, "Index created successfully", "Index is not created")
      case IndexDeletion(index) =>
        outcome(index, "delete the index")(elastic.deleteIndex(index), "Index deleted successfully", "Index is not deleted")
      case IndexMapping(index, mapping) =>
        outcome(index, "add the mapping")(
          elastic.putMapping(index, mapping),
          "Mapping added successfully",
          "Mapping is not added"
        )
    }

  private def outcome(index: String, action: String)(
    acknowledged: F[Boolean],
    done: String,
    notDone: String
  ): F[DataHighwaySuccessResponse] =
    acknowledged.attempt.flatMap {
      case Right(true)  => Logger[F].info(s"'$index': $done").as(DataHighwayElasticResponse(index, done))
      case Right(false) => Logger[F].info(s"'$index': $notDone").as(DataHighwayElasticResponse(index, notDone))
      case Left(error) =>
        Logger[F].error(error)(s"An error occurred when trying to $action '$index'") >>
          MonadThrow[F].raiseError(DataHighwayError(error.getMessage, ""))
    }
}
