package gn.oss.data.highway.models

sealed trait DataHighwayResponse

sealed trait DataHighwaySuccessResponse
sealed trait DataHighwayErrorResponse extends Throwable {

  /** What went wrong, which says the HTTP status the REST API answers with. */
  def kind: ErrorKind
}

/** The kinds of failure, each with the HTTP status that reports it. */
enum ErrorKind(val status: Int) {

  /** The request can't be run as it is: a missing or forbidden field, an unsupported mode, an invalid name. */
  case InvalidRequest extends ErrorKind(400)

  /** Something the request names doesn't exist: an input folder, a table, a topic, an index. */
  case NotFound extends ErrorKind(404)

  /** The output already exists and the save mode forbids writing over it, or the topic or index already exists. */
  case Conflict extends ErrorKind(409)

  /** A server refused the data: a record too large, a document that doesn't fit the mapping, a column that doesn't fit the table. */
  case Rejected extends ErrorKind(422)

  /** Anything else: a bug, or a failure on this server. */
  case Failed extends ErrorKind(500)

  /** A server can't be reached, or didn't answer in time. */
  case Unavailable extends ErrorKind(503)
}

case class DataHighwaySuccess(input: String, output: String) extends DataHighwaySuccessResponse

case class DataHighwayElasticResponse(index: String, description: String) extends DataHighwaySuccessResponse

case class DataHighwayKafkaResponse(topic: String, description: String) extends DataHighwaySuccessResponse

case class DataHighwayKafkaTopicsListResponse(topics: List[String], description: String)
    extends DataHighwaySuccessResponse

case class DataHighwayError(message: String, cause: String, kind: ErrorKind = ErrorKind.Failed)
    extends Exception(if (cause.isEmpty) message else s"$message $cause")
    with DataHighwayErrorResponse
object DataHighwayError {
  def prettyError(thr: Throwable): String =
    s"""
       | - Message: ${thr.getMessage}
       | - Cause: ${thr.getCause}
       | - Stacktrace: ${thr.getStackTrace.toList.mkString("\n")}
       |""".stripMargin
}

sealed trait DataHighwayRuntimeException extends DataHighwayErrorResponse

/** The requests that can't be run as they are, and the Kafka topic that isn't there. */
object DataHighwayRuntimeException {

  private def invalid(message: String, cause: String): DataHighwayErrorResponse =
    DataHighwayError(message, cause, ErrorKind.InvalidRequest)

  private val producerModes = "'pure-kafka-producer' and 'spark-kafka-plugin-producer'"
  private val consumerModes = "'pure-kafka-consumer', 'spark-kafka-plugin-consumer' and 'pure-kafka-streams-consumer'"
  private val mirrorModes = "'pure-kafka-streams-producer' and 'spark-kafka-plugin-streams-producer'"

  val MustNotHaveSaveModeError: DataHighwayErrorResponse =
    invalid(
      "The 'Consistency' property must not be set.",
      "This route should not have a 'save-mode' field: it handles 'Kafka' or 'Elasticsearch' as an output, which take none."
    )
  val MustHaveSaveModeError: DataHighwayErrorResponse =
    invalid(
      "The 'Consistency' property must be set.",
      "This route should have a 'save-mode' field: it handles 'File', 'Postgres' or 'Cassandra' as an output."
    )
  val MustHaveFileSystemError: DataHighwayErrorResponse =
    invalid("The 'Storage' property must be set.", "This route should have a 'storage' field: 'local' or 'hdfs'.")
  val MustHaveFileSystemAndSaveModeError: DataHighwayErrorResponse =
    invalid(
      "The 'Storage' and 'Consistency' properties must be set.",
      "This route should have a 'storage' field ('local' or 'hdfs') and a 'save-mode' field."
    )
  val MustHaveSearchQueryError: DataHighwayErrorResponse =
    invalid("The 'SearchQuery' property must be set.", "This route should have a 'search-query' field.")
  val KafkaProducerSupportModeError: DataHighwayErrorResponse =
    invalid("This mode is not supported while publishing files' content to Kafka topic.", s"The supported modes are $producerModes.")
  val KafkaMirrorSupportModeError: DataHighwayErrorResponse =
    invalid("This mode is not supported while mirroring kafka topics.", s"The supported modes are $mirrorModes.")
  val KafkaConsumerSupportModeError: DataHighwayErrorResponse =
    invalid("This mode is not supported while consuming Kafka topics.", s"The supported modes are $consumerModes.")
  val KafkaProducerMissingModeError: DataHighwayErrorResponse =
    invalid("Publishing to Kafka needs a Kafka producer mode.", s"The supported modes are $producerModes.")
  val KafkaConsumerMissingModeError: DataHighwayErrorResponse =
    invalid("This mode needs a Kafka consumer mode.", s"The supported modes are $consumerModes.")
  val RouteError: DataHighwayErrorResponse =
    invalid(
      "The provided route is not supported yet.",
      "Combine the available routes to send the data where you want it."
    )

  def KafkaTopicNotFoundError(topic: String): DataHighwayErrorResponse =
    DataHighwayError(
      "The topic does not exist.",
      s"The topic '$topic' is not present. You may want to create it first.",
      ErrorKind.NotFound
    )
}
