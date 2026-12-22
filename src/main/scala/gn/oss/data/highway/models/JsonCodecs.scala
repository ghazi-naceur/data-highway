package gn.oss.data.highway.models

import io.circe.{CursorOp, Decoder, DecodingFailure, Encoder, HCursor, Json}

/**
  * The JSON format of the REST API: request decoders and response encoders.
  *
  * One rule covers every choice in a request (input/output kind, file format, compression, save mode, Kafka mode,
  * search query, admin operation...):
  *   - a choice without options is a string: `"avro"`, `"local"`, `"append"`, `"earliest"`;
  *   - a choice with options is an object with a single key, the choice's name, holding the options:
  *     `{"csv": {"separator": ";"}}`, `{"file": {"path": "/data/in", "format": "json"}}`;
  *   - a choice with a single required option holds that option's value directly:
  *     `{"pure-kafka-producer": "localhost:9092"}` (the object form, here
  *     `{"pure-kafka-producer": {"brokers": "localhost:9092"}}`, is accepted too).
  *     Optional options are always written out: `{"parquet": {"compression": "gzip"}}`.
  * Choices whose options are all optional accept both forms (`"csv"` or `{"csv": {...}}`).
  * Field names are kebab-case, and unknown fields are rejected so that a typo doesn't go unnoticed.
  */
object JsonCodecs {

  // ---------------------------------------------------------------- helpers

  private def fail(c: HCursor, message: String): DecodingFailure = DecodingFailure(message, c.history)

  /**
    * Decodes a choice: `name` alone as a string, or `{"name": {options}}`.
    *
    * @param what    What is being chosen, for error messages ("file format", "save mode"...)
    * @param plain   The choices that can be written as a bare string
    * @param options The choices that can be written as an object holding their options
    */
  private def choice[A](what: String, plain: Map[String, A], options: Map[String, Decoder[? <: A]]): Decoder[A] = {
    val names = (plain.keys ++ options.keys).toList.distinct.sorted.map(n => s"'$n'").mkString(", ")
    Decoder.instance { c =>
      c.value.fold(
        jsonNull = Left(fail(c, s"expected a $what: one of $names")),
        jsonBoolean = _ => Left(fail(c, s"expected a $what: one of $names")),
        jsonNumber = _ => Left(fail(c, s"expected a $what: one of $names")),
        jsonString = name =>
          plain.get(name) match {
            case Some(value) => Right(value)
            case scala.None if options.contains(name) =>
              Left(fail(c, s"'$name' needs options: write it as {\"$name\": ...}"))
            case scala.None => Left(fail(c, s"unknown $what '$name': expected one of $names"))
          },
        jsonArray = _ => Left(fail(c, s"expected a $what: one of $names")),
        jsonObject = obj =>
          obj.keys.toList match {
            case List(name) =>
              val field = c.downField(name)
              options.get(name) match {
                case Some(decoder) => field.as(using decoder).map(value => value: A)
                case scala.None if plain.contains(name) =>
                  // `{"avro": {}}` is accepted as a spelled-out `"avro"`.
                  if (field.focus.flatMap(_.asObject).exists(_.isEmpty)) Right(plain(name))
                  else Left(fail(c, s"'$name' takes no options: write it as \"$name\""))
                case scala.None => Left(fail(c, s"unknown $what '$name': expected one of $names"))
              }
            case Nil => Left(fail(c, s"empty object: expected a $what, one of $names"))
            case keys =>
              Left(fail(c, s"expected a single $what, got several keys (${keys.mkString(", ")}): one of $names"))
          }
      )
    }
  }

  /** Decodes an object whose fields must all be in `allowed`. */
  private def fields[A](allowed: String*)(decode: HCursor => Decoder.Result[A]): Decoder[A] =
    Decoder.instance { c =>
      c.value.asObject match {
        case scala.None => Left(fail(c, s"expected an object with the fields: ${allowed.mkString(", ")}"))
        case Some(obj) =>
          obj.keys.find(key => !allowed.contains(key)) match {
            case Some(unknown) =>
              Left(fail(c, s"unknown field '$unknown': expected ${allowed.mkString(", ")}"))
            case scala.None => decode(c)
          }
      }
    }

  /**
    * A choice's only option: its value directly (`"localhost:9092"`) or, spelled out, `{"brokers": "localhost:9092"}`.
    */
  private def single[V: Decoder, A](option: String)(f: V => A): Decoder[A] =
    Decoder.instance { c =>
      if (c.value.isObject) fields(option)(o => required[V](o, option).map(f)).apply(c)
      else c.as[V].left.map(readable).map(f)
    }

  /** A required field, with a readable message when it is missing or has the wrong type. */
  private def required[A: Decoder](c: HCursor, name: String): Decoder.Result[A] =
    if (c.downField(name).succeeded) c.downField(name).as[A].left.map(readable)
    else Left(fail(c, s"missing field '$name'"))

  private def optional[A: Decoder](c: HCursor, name: String): Decoder.Result[Option[A]] =
    c.downField(name).success match {
      case Some(field) if !field.value.isNull => field.as[A].map(Some(_)).left.map(readable)
      case _                                  => Right(scala.None)
    }

  private val WrongType = """Got value '(.*)' with wrong type, expecting (.*)""".r

  /** Words circe's type-mismatch messages the way the rest of the API does: "expected ..., got ...". */
  private def readable(failure: DecodingFailure): DecodingFailure =
    failure.message match {
      case WrongType(got, "array")          => failure.copy(message = s"expected a list, got $got")
      case WrongType(got, expected)         => failure.copy(message = s"expected $expected, got $got")
      case message if message.contains(" ") => failure
      case message                          => failure.copy(message = s"expected a value of type $message")
    }

  /** The location of a failure in the request, as `input.file.format.csv.separator` or `fields[1].value`. */
  def path(failure: DecodingFailure): String =
    failure.history.reverse
      .foldLeft(List.empty[String]) {
        case (acc, CursorOp.DownField(name)) => name :: acc
        case (acc, CursorOp.DownArray)       => "[0]" :: acc
        case (acc, CursorOp.DownN(n))        => s"[$n]" :: acc
        case (index :: acc, CursorOp.MoveRight) if index.startsWith("[") =>
          s"[${index.stripPrefix("[").stripSuffix("]").toInt + 1}]" :: acc
        case (_ :: acc, CursorOp.MoveUp) => acc
        case (acc, _)                    => acc
      }
      .reverse
      .foldLeft("") {
        case ("", segment)                           => segment
        case (prefix, index) if index.startsWith("[") => prefix + index
        case (prefix, name)                          => s"$prefix.$name"
      }

  /** A failure as one line: `input.file.format: unknown file format 'jsn': expected one of ...`. */
  def describe(failure: DecodingFailure): String = {
    val where = path(failure)
    if (where.isEmpty) failure.message else s"$where: ${failure.message}"
  }

  /** A JSON document given either as an object (preferred) or as a string holding JSON. */
  private val jsonText: Decoder[String] = Decoder.instance { c =>
    c.value.asString match {
      case Some(text) => Right(text)
      case scala.None if c.value.isObject => Right(c.value.noSpaces)
      case scala.None => Left(fail(c, "expected a JSON object (or a string holding one)"))
    }
  }

  // ---------------------------------------------------------------- simple choices

  implicit val storageDecoder: Decoder[Storage] =
    choice("storage", Map("local" -> Local, "hdfs" -> HDFS), Map.empty)

  implicit val saveModeDecoder: Decoder[Consistency] =
    choice(
      "save mode",
      Map("overwrite" -> Overwrite, "append" -> Append, "error-if-exists" -> ErrorIfExists, "ignore" -> Ignore),
      Map.empty
    )

  implicit val offsetDecoder: Decoder[Offset] =
    choice("offset", Map("earliest" -> Earliest, "latest" -> Latest), Map.empty)

  implicit val parquetCompressionDecoder: Decoder[ParquetCompression] =
    choice("Parquet compression", Map("snappy" -> Snappy, "gzip" -> Gzip, "none" -> None), Map.empty)

  implicit val orcCompressionDecoder: Decoder[OrcCompression] =
    choice("ORC compression", Map("snappy" -> Snappy, "lzo" -> Lzo, "zlib" -> Zlib, "none" -> None), Map.empty)

  implicit val boolFilterDecoder: Decoder[BoolFilter] =
    choice("bool filter", Map("must" -> Must, "must-not" -> MustNot, "should" -> Should), Map.empty)

  implicit val rangeTypeDecoder: Decoder[RangeType] =
    choice(
      "range type",
      Map("integer" -> IntegerRange, "long" -> LongRange, "float" -> FloatRange, "string" -> StringRange),
      Map.empty
    )

  // ---------------------------------------------------------------- file formats

  private val DefaultCsv = CSV(inferSchema = true, header = true, separator = ",")

  implicit val fileFormatDecoder: Decoder[DataType] = choice[DataType](
    "file format",
    plain = Map(
      "json" -> JSON,
      "avro" -> AVRO,
      "xlsx" -> XLSX,
      "csv" -> DefaultCsv,
      "parquet" -> PARQUET(scala.None),
      "orc" -> ORC(scala.None)
    ),
    options = Map(
      "csv" -> fields("infer-schema", "header", "separator") { c =>
        for {
          inferSchema <- optional[Boolean](c, "infer-schema")
          header <- optional[Boolean](c, "header")
          separator <- optional[String](c, "separator")
        } yield CSV(
          inferSchema.getOrElse(DefaultCsv.inferSchema),
          header.getOrElse(DefaultCsv.header),
          separator.getOrElse(DefaultCsv.separator)
        )
      },
      "xml" -> fields("root-tag", "row-tag") { c =>
        for {
          rootTag <- required[String](c, "root-tag")
          rowTag <- required[String](c, "row-tag")
        } yield XML(rootTag, rowTag)
      },
      "parquet" -> fields("compression")(c => optional[ParquetCompression](c, "compression").map(PARQUET.apply)),
      "orc" -> fields("compression")(c => optional[OrcCompression](c, "compression").map(ORC.apply))
    )
  )

  // ---------------------------------------------------------------- Kafka modes

  private def brokersAndOffset[A](f: (String, Offset) => A): Decoder[A] =
    fields("brokers", "offset") { c =>
      for {
        brokers <- required[String](c, "brokers")
        offset <- required[Offset](c, "offset")
      } yield f(brokers, offset)
    }

  private def brokersAppIdAndOffset[A](f: (String, String, Offset) => A): Decoder[A] =
    fields("brokers", "stream-app-id", "offset") { c =>
      for {
        brokers <- required[String](c, "brokers")
        appId <- required[String](c, "stream-app-id")
        offset <- required[Offset](c, "offset")
      } yield f(brokers, appId, offset)
    }

  private def brokersOnly[A](f: String => A): Decoder[A] = single[String, A]("brokers")(f)

  implicit val kafkaModeDecoder: Decoder[KafkaMode] = choice[KafkaMode](
    "Kafka mode",
    plain = Map.empty,
    options = Map(
      "pure-kafka-consumer" -> fields("brokers", "consumer-group", "offset") { c =>
        for {
          brokers <- required[String](c, "brokers")
          group <- required[String](c, "consumer-group")
          offset <- required[Offset](c, "offset")
        } yield PureKafkaConsumer(brokers, group, offset)
      },
      "pure-kafka-streams-consumer" -> brokersAppIdAndOffset(PureKafkaStreamsConsumer.apply),
      "spark-kafka-plugin-consumer" -> brokersAndOffset(SparkKafkaPluginConsumer.apply),
      "pure-kafka-producer" -> brokersOnly(PureKafkaProducer.apply),
      "spark-kafka-plugin-producer" -> brokersOnly(SparkKafkaPluginProducer.apply),
      "pure-kafka-streams-producer" -> brokersAppIdAndOffset(PureKafkaStreamsProducer.apply),
      "spark-kafka-plugin-streams-producer" -> brokersAndOffset(SparkKafkaPluginStreamsProducer.apply)
    )
  )

  // ---------------------------------------------------------------- Elasticsearch search queries

  /** `{"field": "name", "value": "text"}`, the options of most single-field queries. */
  private val fieldAndValue: Decoder[Field] = fields("field", "value") { c =>
    for {
      name <- required[String](c, "field")
      value <- required[String](c, "value")
    } yield Field(name, value)
  }

  implicit val searchQueryDecoder: Decoder[SearchQuery] = choice[SearchQuery](
    "search query",
    plain = Map("match-all" -> MatchAllQuery),
    options = Map(
      "match" -> fieldAndValue.map(MatchQuery.apply),
      "multi-match" -> single[List[String], SearchQuery]("values")(MultiMatchQuery.apply),
      "term" -> fieldAndValue.map(TermQuery.apply),
      "terms" -> fields("field", "values") { c =>
        for {
          name <- required[String](c, "field")
          values <- required[List[String]](c, "values")
        } yield TermsQuery(FieldValues(name, values))
      },
      "common-terms" -> fieldAndValue.map(CommonTermsQuery.apply),
      "query-string" -> single[String, SearchQuery]("query")(QueryStringQuery.apply),
      "simple-string" -> single[String, SearchQuery]("query")(SimpleStringQuery.apply),
      "prefix" -> fieldAndValue.map(field => PrefixQuery(Prefix(field.name, field.value))),
      "more-like-this" -> fields("fields", "like-texts") { c =>
        for {
          names <- required[List[String]](c, "fields")
          likeTexts <- required[List[String]](c, "like-texts")
        } yield MoreLikeThisQuery(LikeFields(names, likeTexts))
      },
      "range" -> fields("field", "range-type", "lte", "gte") { c =>
        for {
          name <- required[String](c, "field")
          rangeType <- required[RangeType](c, "range-type")
          lte <- optional[String](c, "lte")(using boundDecoder)
          gte <- optional[String](c, "gte")(using boundDecoder)
        } yield RangeQuery(RangeField(rangeType, name, lte, gte))
      },
      "exists" -> single[String, SearchQuery]("field")(ExistsQuery.apply),
      "wildcard" -> fieldAndValue.map(WildcardQuery.apply),
      "regex" -> fieldAndValue.map(RegexQuery.apply),
      "fuzzy" -> fieldAndValue.map(FuzzyQuery.apply),
      "ids" -> single[List[String], SearchQuery]("values")(IdsQuery.apply),
      "bool-match-phrase" -> fields("bool-filter", "fields") { c =>
        for {
          filter <- required[BoolFilter](c, "bool-filter")
          matches <- required[List[Field]](c, "fields")(using Decoder.decodeList(using fieldAndValue))
        } yield BoolMatchPhraseQuery(filter, matches)
      }
    )
  )

  /** A range bound may be written as a number (`"gte": 10`) or a string (`"gte": "2021-01-01"`). */
  private lazy val boundDecoder: Decoder[String] =
    Decoder.decodeString.or(Decoder.decodeJsonNumber.map(_.toString))

  // ---------------------------------------------------------------- inputs and outputs

  /** Every kind of input can also be an output. */
  implicit val plugDecoder: Decoder[Input & Output] = choice[Input & Output](
    "input or output",
    plain = Map.empty,
    options = Map(
      "file" -> fields("path", "format") { c =>
        for {
          path <- required[String](c, "path")
          format <- required[DataType](c, "format")
        } yield File(format, path)
      },
      "cassandra" -> fields("keyspace", "table") { c =>
        for {
          keyspace <- required[String](c, "keyspace")
          table <- required[String](c, "table")
        } yield Cassandra(keyspace, table)
      },
      "postgres" -> fields("database", "table") { c =>
        for {
          database <- required[String](c, "database")
          table <- required[String](c, "table")
        } yield Postgres(database, table)
      },
      "elasticsearch" -> fields("index", "bulk-enabled", "search-query") { c =>
        for {
          index <- required[String](c, "index")
          bulk <- optional[Boolean](c, "bulk-enabled")
          query <- optional[SearchQuery](c, "search-query")
        } yield Elasticsearch(index, bulk.getOrElse(false), query)
      },
      "kafka" -> fields("topic", "mode") { c =>
        for {
          topic <- required[String](c, "topic")
          mode <- optional[KafkaMode](c, "mode")
        } yield Kafka(topic, mode)
      }
    )
  )

  /** The body of `POST /conversion/route`. */
  implicit val routeDecoder: Decoder[Route] = fields("input", "output", "storage", "save-mode") { c =>
    for {
      input <- required[Input & Output](c, "input")
      output <- required[Input & Output](c, "output")
      storage <- optional[Storage](c, "storage")
      saveMode <- optional[Consistency](c, "save-mode")
    } yield Route(input, output, storage, saveMode)
  }

  // ---------------------------------------------------------------- admin operations

  /** The body of `POST /conversion/query`: one Kafka topic or Elasticsearch index operation. */
  implicit val queryDecoder: Decoder[Query] = choice[Query](
    "operation",
    plain = Map.empty,
    options = Map(
      "topic-creation" -> fields("topic", "brokers", "partitions", "replication-factor") { c =>
        for {
          topic <- required[String](c, "topic")
          brokers <- required[String](c, "brokers")
          partitions <- required[Int](c, "partitions")
          replication <- required[Short](c, "replication-factor")
        } yield KafkaOps(TopicCreation(topic, brokers, partitions, replication))
      },
      "topic-deletion" -> fields("topic", "brokers") { c =>
        for {
          topic <- required[String](c, "topic")
          brokers <- required[String](c, "brokers")
        } yield KafkaOps(TopicDeletion(topic, brokers))
      },
      "topics-list" -> single[String, Query]("brokers")(b => KafkaOps(TopicsList(b))),
      "index-creation" -> fields("index", "mapping") { c =>
        for {
          index <- required[String](c, "index")
          mapping <- optional[String](c, "mapping")(using jsonText)
        } yield ElasticOps(IndexCreation(index, mapping))
      },
      "index-mapping" -> fields("index", "mapping") { c =>
        for {
          index <- required[String](c, "index")
          mapping <- required[String](c, "mapping")(using jsonText)
        } yield ElasticOps(IndexMapping(index, mapping))
      },
      "index-deletion" -> single[String, Query]("index")(i => ElasticOps(IndexDeletion(i)))
    )
  )

  // ---------------------------------------------------------------- responses

  implicit val successEncoder: Encoder[DataHighwaySuccessResponse] = Encoder.instance {
    case DataHighwaySuccess(input, output) => Json.obj("input" -> Json.fromString(input), "output" -> Json.fromString(output))
    case DataHighwayElasticResponse(index, description) =>
      Json.obj("index" -> Json.fromString(index), "description" -> Json.fromString(description))
    case DataHighwayKafkaResponse(topic, description) =>
      Json.obj("topic" -> Json.fromString(topic), "description" -> Json.fromString(description))
    case DataHighwayKafkaTopicsListResponse(topics, description) =>
      Json.obj("topics" -> Json.fromValues(topics.map(Json.fromString)), "description" -> Json.fromString(description))
  }

  /** Every error body is `{"error": "...", "cause": "..."}` (`cause` only when there is one). */
  def errorJson(message: String, cause: String = ""): Json =
    Json.fromFields(
      ("error" -> Json.fromString(message)) :: (if (cause.isEmpty) Nil else List("cause" -> Json.fromString(cause)))
    )

  implicit val errorEncoder: Encoder[DataHighwayErrorResponse] = Encoder.instance {
    case DataHighwayError(message, cause, _) => errorJson(message, cause)
  }
}
