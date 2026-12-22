package gn.oss.data.highway.algebras

import cats.effect.{Async, Resource, Sync}
import cats.syntax.all.*
import com.sksamuel.elastic4s.ElasticDsl.*
import com.sksamuel.elastic4s.http.JavaClient
import com.sksamuel.elastic4s.requests.common.RefreshPolicy
import com.sksamuel.elastic4s.requests.searches.queries.{Query, MoreLikeThisQuery as EsMoreLikeThisQuery, RangeQuery as EsRangeQuery}
import com.sksamuel.elastic4s.requests.searches.{SearchHit, SearchRequest, SearchResponse}
import com.fasterxml.jackson.module.scala.JavaTypeable
import com.sksamuel.elastic4s.{ElasticClient, ElasticError, ElasticProperties, Handler}
import gn.oss.data.highway.configs.ElasticConfigs
import gn.oss.data.highway.models.*

/** An Elasticsearch cluster. */
trait Elastic[F[_]] {

  /** @return Whether the cluster acknowledged it */
  def createIndex(index: String): F[Boolean]

  /** @return Whether the cluster acknowledged it */
  def putMapping(index: String, mapping: String): F[Boolean]

  /** @return Whether the cluster acknowledged it */
  def deleteIndex(index: String): F[Boolean]

  /** Indexes one JSON document, visible to searches on return. */
  def index(index: String, document: String): F[Unit]

  /** Indexes JSON documents in one bulk request, visible to searches on return. */
  def bulkIndex(index: String, documents: List[String]): F[Unit]

  /** Every document matching a query (scrolling through all pages). */
  def search(index: String, query: SearchQuery): F[List[SearchHit]]
}

object Elastic {

  /** The Elasticsearch client, closed when released. */
  def client[F[_]: Sync](conf: ElasticConfigs): Resource[F, ElasticClient] =
    Resource.make(Sync[F].delay(ElasticClient(JavaClient(ElasticProperties(s"${conf.host}:${conf.port}")))))(client =>
      Sync[F].blocking(client.close())
    )

  def make[F[_]: Async](client: ElasticClient): Elastic[F] = new Elastic[F] {
    private val F = Async[F]
    private val keepAlive = "1m"

    /** Runs a request; an error response fails the effect, with the kind its type and status say. */
    private def run[T, U](request: T)(using Handler[T, U], JavaTypeable[U]): F[U] =
      F.fromFuture(F.delay(client.execute(request))).flatMap {
        case response if response.isError => F.raiseError(failure(response.error, response.status))
        case response                     => F.pure(response.result)
      }

    def createIndex(index: String): F[Boolean] = run(com.sksamuel.elastic4s.ElasticDsl.createIndex(index)).map(_.acknowledged)

    def putMapping(index: String, mapping: String): F[Boolean] =
      run(com.sksamuel.elastic4s.ElasticDsl.putMapping(index).rawSource(mapping)).map(_.acknowledged)

    def deleteIndex(index: String): F[Boolean] = run(com.sksamuel.elastic4s.ElasticDsl.deleteIndex(index)).map(_.acknowledged)

    def index(index: String, document: String): F[Unit] =
      run(indexInto(index).doc(document).refresh(RefreshPolicy.IMMEDIATE)).void

    // A bulk request succeeds as a whole even when Elasticsearch rejects some of its documents: check each one.
    def bulkIndex(index: String, documents: List[String]): F[Unit] =
      run(bulk(documents.map(document => indexInto(index).doc(document))).refresh(RefreshPolicy.Immediate)).flatMap {
        response =>
          val rejected = response.failures.flatMap(_.error)
          F.raiseWhen(response.errors)(
            DataHighwayError(
              s"Elasticsearch rejected ${response.failures.size} of ${response.items.size} documents for the index '$index'.",
              rejected.headOption.fold("")(error => s"First rejection: ${error.`type`} ${error.reason}"),
              rejected.headOption.fold(ErrorKind.Rejected)(error => kind(error.`type`, status = 400))
            )
          )
      }

    def search(index: String, query: SearchQuery): F[List[SearchHit]] =
      query match {
        // One search per value, without scrolling: at most 10 000 hits each.
        case MultiMatchQuery(values) =>
          // A failed search in a multi-search is not an error response: fail on it rather than drop its hits.
          run(multi(values.map(value => com.sksamuel.elastic4s.ElasticDsl.search(index).query(value).size(10000))))
            .flatMap { response =>
              response.failures.headOption.fold(F.pure(response.successes.toList.flatMap(_.hits.hits)))(error =>
                F.raiseError(failure(error, status = 400)) // a search of the request that Elasticsearch refused
              )
            }
        case other => scrollAll(com.sksamuel.elastic4s.ElasticDsl.search(index).query(toQuery(other)).scroll(keepAlive))
      }

    // Follows the scroll from the first page until a page comes back empty.
    private def scrollAll(request: SearchRequest): F[List[SearchHit]] =
      run(request).flatMap { (first: SearchResponse) =>
        first.scrollId match {
          case scala.None => F.pure(Nil)
          case Some(scrollId) =>
            (scrollId, first.hits.hits.toList).tailRecM { (id, hits) =>
              run(searchScroll(id).keepAlive(keepAlive)).map { page =>
                if (page.hits.hits.isEmpty) Right(hits)
                else page.scrollId.fold(Right(hits))(next => Left((next, hits ::: page.hits.hits.toList)))
              }
            }
        }
      }
  }

  /** An Elasticsearch error response, as an error of the kind its type, or else its HTTP status, says. */
  private[algebras] def failure(error: ElasticError, status: Int): DataHighwayError =
    DataHighwayError(s"${error.`type`} ${error.reason}", error.causedBy.fold("")(_.toString), kind(error.`type`, status))

  private[algebras] def kind(errorType: String, status: Int): ErrorKind =
    errorType match {
      case "index_not_found_exception"                                   => ErrorKind.NotFound
      case "resource_already_exists_exception"                           => ErrorKind.Conflict
      case "invalid_index_name_exception" | "parsing_exception" | "x_content_parse_exception" | "query_shard_exception" |
          "search_phase_execution_exception" | "illegal_argument_exception" =>
        ErrorKind.InvalidRequest
      case "mapper_parsing_exception" | "document_parsing_exception" | "strict_dynamic_mapping_exception" =>
        ErrorKind.Rejected
      case _ =>
        status match {
          case 404                     => ErrorKind.NotFound
          case 409                     => ErrorKind.Conflict
          case 429                     => ErrorKind.Unavailable
          case s if s >= 500           => ErrorKind.Unavailable
          case s if s >= 400           => ErrorKind.Rejected
          case _                       => ErrorKind.Failed
        }
    }

  /** The elastic4s query for every kind but `MultiMatchQuery`, which is a multi-search. */
  private[algebras] def toQuery(query: SearchQuery): Query =
    query match {
      case MatchAllQuery               => matchAllQuery()
      case MatchQuery(field)           => matchQuery(field.name, field.value)
      case TermQuery(field)            => termQuery(field.name, field.value)
      case TermsQuery(fieldValues)     => termsQuery(fieldValues.name, fieldValues.values)
      case CommonTermsQuery(field)     => matchQuery(field.name, field.value) // `common` is gone since ES 8
      case QueryStringQuery(strQuery)  => queryStringQuery(strQuery)
      case SimpleStringQuery(strQuery) => simpleStringQuery(strQuery)
      case PrefixQuery(prefix)         => prefixQuery(prefix.fieldName, prefix.value)
      case MoreLikeThisQuery(likeFields) =>
        EsMoreLikeThisQuery(likeFields.fields, likeFields.likeTexts).minTermFreq(1).maxQueryTerms(12)
      case RangeQuery(range) =>
        val field = GenericRangeField.computeTypedRangeField(range)
        EsRangeQuery(field.name, lte = field.lte, gte = field.gte)
      case ExistsQuery(fieldName) => existsQuery(fieldName)
      case WildcardQuery(field)   => wildcardQuery(field.name, field.value)
      case RegexQuery(field)      => regexQuery(field.name, field.value)
      case FuzzyQuery(field)      => fuzzyQuery(field.name, field.value)
      case IdsQuery(ids)          => idsQuery(ids)
      case BoolMatchPhraseQuery(filter, fields) =>
        val phrases = fields.map(field => boolQuery().must(matchPhraseQuery(field.name, field.value)))
        filter match {
          case Must    => bool(phrases, Nil, Nil)
          case MustNot => bool(Nil, Nil, phrases)
          case Should  => bool(Nil, phrases, Nil)
        }
      case MultiMatchQuery(_) => throw new IllegalArgumentException("A multi-match query is a multi-search")
    }
}
