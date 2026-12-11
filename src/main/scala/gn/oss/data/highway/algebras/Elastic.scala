package gn.oss.data.highway.algebras

import cats.effect.{Async, Resource, Sync}
import cats.syntax.all.*
import com.sksamuel.elastic4s.ElasticDsl.*
import com.sksamuel.elastic4s.http.JavaClient
import com.sksamuel.elastic4s.requests.common.RefreshPolicy
import com.sksamuel.elastic4s.requests.searches.queries.{Query, MoreLikeThisQuery as EsMoreLikeThisQuery, RangeQuery as EsRangeQuery}
import com.sksamuel.elastic4s.requests.searches.{SearchHit, SearchRequest, SearchResponse}
import com.fasterxml.jackson.module.scala.JavaTypeable
import com.sksamuel.elastic4s.{ElasticClient, ElasticProperties, Handler}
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

    /** Runs a request; an error response fails the effect. */
    private def run[T, U](request: T)(using Handler[T, U], JavaTypeable[U]): F[U] =
      F.fromFuture(F.delay(client.execute(request))).flatMap {
        case response if response.isError => F.raiseError(response.error.asException)
        case response                     => F.pure(response.result)
      }

    def createIndex(index: String): F[Boolean] = run(com.sksamuel.elastic4s.ElasticDsl.createIndex(index)).map(_.acknowledged)

    def putMapping(index: String, mapping: String): F[Boolean] =
      run(com.sksamuel.elastic4s.ElasticDsl.putMapping(index).rawSource(mapping)).map(_.acknowledged)

    def deleteIndex(index: String): F[Boolean] = run(com.sksamuel.elastic4s.ElasticDsl.deleteIndex(index)).map(_.acknowledged)

    def index(index: String, document: String): F[Unit] =
      run(indexInto(index).doc(document).refresh(RefreshPolicy.IMMEDIATE)).void

    def bulkIndex(index: String, documents: List[String]): F[Unit] =
      run(bulk(documents.map(document => indexInto(index).doc(document))).refresh(RefreshPolicy.Immediate)).void

    def search(index: String, query: SearchQuery): F[List[SearchHit]] =
      query match {
        // One search per value, without scrolling: at most 10 000 hits each.
        case MultiMatchQuery(values) =>
          run(multi(values.map(value => com.sksamuel.elastic4s.ElasticDsl.search(index).query(value).size(10000))))
            .map(_.successes.toList.flatMap(_.hits.hits))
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
