/*
 * Copyright 2026 whiskers contributors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package whiskers.http4s.auth

import cats.Applicative
import cats.data.OptionT
import cats.effect.Async
import cats.syntax.all._
import io.circe.syntax._
import io.circe.{Json, JsonObject}
import org.http4s.{
  BasicCredentials,
  Headers,
  HttpRoutes,
  MediaType,
  Method,
  Request,
  Response,
  Status,
  Uri,
  UrlForm
}
import org.http4s.circe._
import org.http4s.client.Client
import org.http4s.headers.{`Content-Type`, Accept, Authorization}
import org.typelevel.ci.CIString
import whiskers.JsonRpcMessage
import whiskers.server.AuthInfo

/**
 * The OAuth 2.1 resource-server side of an MCP server on Streamable HTTP (2026-07-28 "Authorization").
 *
 * Attach it with `McpRoutes(server, config, Some(auth))` (or `WhiskersEmber.server(..., auth = Some(auth))`).
 * The routes then:
 *   - serve the Protected Resource Metadata (RFC 9728) at `/.well-known/oauth-protected-resource<path>` and
 *     at the root, naming the authorization servers;
 *   - answer a request without a valid token with `401` and `WWW-Authenticate: Bearer resource_metadata=…`;
 *   - answer a request whose token lacks the scopes [[requiredScopes]] asks for with `403` and
 *     `error="insufficient_scope"`, which is how a client knows to step up;
 *   - hand the validated [[whiskers.server.AuthInfo]] to handlers as `ctx.auth`.
 *
 * Authorization is for HTTP only; the spec says stdio servers take credentials from their environment.
 *
 * @param requiredScopes
 *   the scopes one request needs beyond any valid token (for example per tool, see
 *   [[ResourceAuth.scopesByTool]])
 */
final class ResourceAuth[F[_]](
    val resource: ProtectedResource,
    val validator: TokenValidator[F],
    val requiredScopes: JsonRpcMessage.Request => Set[String] = (_: JsonRpcMessage.Request) =>
      Set.empty[String]
) {

  /** Where the metadata lives: the well-known URI with the resource's path inserted. */
  def metadataUri: Uri = ResourceAuth.metadataUri(resource.resource)

  /** `WWW-Authenticate` for a request with no usable token. */
  def unauthorized(tokenPresented: Boolean): String =
    Challenge.render(
      List("resource_metadata" -> metadataUri.renderString) ++
        Option
          .when(resource.scopesSupported.nonEmpty)("scope" -> resource.scopesSupported.mkString(" "))
          .toList ++
        Option.when(tokenPresented)("error" -> "invalid_token").toList
    )

  /** `WWW-Authenticate` for a valid token without enough scope. */
  def insufficientScope(required: Set[String]): String =
    Challenge.render(
      List(
        "error"             -> "insufficient_scope",
        "scope"             -> required.toList.sorted.mkString(" "),
        "resource_metadata" -> metadataUri.renderString
      )
    )

  /** GET routes for the Protected Resource Metadata document. */
  def metadataRoutes(implicit F: Async[F]): HttpRoutes[F] = {
    val paths = Set(metadataUri.path.renderString, ResourceAuth.WellKnown)
    HttpRoutes[F] { req =>
      if (req.method == Method.GET && paths.contains(req.uri.path.renderString))
        OptionT.pure(
          Response[F](Status.Ok)
            .withEntity(resource.asJson.noSpaces)
            .withContentType(`Content-Type`(MediaType.application.json))
            .putHeaders("Cache-Control" -> "max-age=3600")
        )
      else OptionT.none
    }
  }

  /** The bearer token of a request, if it carries one (never from the query string). */
  def bearer(headers: Headers): Option[String] =
    headers.get(CIString("Authorization")).map(_.head.value.trim).collect {
      case v if v.regionMatches(true, 0, "Bearer ", 0, 7) => v.drop(7).trim
    }
}

object ResourceAuth {
  val WellKnown: String = "/.well-known/oauth-protected-resource"

  def metadataUri(resource: Uri): Uri = {
    val path = resource.path.renderString.stripSuffix("/")
    resource
      .withPath(Uri.Path.unsafeFromString(WellKnown + path))
      .copy(query = org.http4s.Query.empty, fragment = None)
  }

  /** Scopes per tool name for `tools/call`; every other request needs none beyond a valid token. */
  def scopesByTool(scopes: Map[String, Set[String]]): JsonRpcMessage.Request => Set[String] = r =>
    if (r.method == whiskers.Protocol.Method.ToolsCall)
      r.params("name").flatMap(_.asString).flatMap(scopes.get).getOrElse(Set.empty)
    else Set.empty
}

/**
 * The Protected Resource Metadata (RFC 9728) of an MCP server.
 *
 * @param resource
 *   the canonical URI of the MCP server (`https://mcp.example.com/mcp`), which tokens must be issued for
 * @param scopesSupported
 *   the minimal scopes for basic use; ask for more per operation through `insufficient_scope`
 */
final case class ProtectedResource(
    resource: Uri,
    authorizationServers: List[String],
    scopesSupported: List[String] = Nil,
    resourceName: Option[String] = None
) {
  require(authorizationServers.nonEmpty, "the metadata must name at least one authorization server")
}

object ProtectedResource {
  implicit val encoder: io.circe.Encoder[ProtectedResource] = io.circe.Encoder.instance { p =>
    Json.fromJsonObject(
      JsonObject(
        "resource"                 -> p.resource.renderString.asJson,
        "authorization_servers"    -> p.authorizationServers.asJson,
        "bearer_methods_supported" -> List("header").asJson
      ).deepMerge(
        JsonObject.fromIterable(
          Option.when(p.scopesSupported.nonEmpty)("scopes_supported" -> p.scopesSupported.asJson)
        )
      ).deepMerge(JsonObject.fromIterable(p.resourceName.map(n => "resource_name" -> n.asJson)))
    )
  }
}

/**
 * Turns a bearer token into an [[whiskers.server.AuthInfo]], or `None` when it is invalid, expired, or not
 * issued for this server (the spec requires checking the audience, RFC 8707). `None` becomes a `401`.
 */
trait TokenValidator[F[_]] {
  def validate(token: String): F[Option[AuthInfo]]
}

object TokenValidator {

  def apply[F[_]](f: String => F[Option[AuthInfo]]): TokenValidator[F] = new TokenValidator[F] {
    def validate(token: String): F[Option[AuthInfo]] = f(token)
  }

  /** Fixed tokens, for development and tests. */
  def static[F[_]: Applicative](tokens: Map[String, AuthInfo]): TokenValidator[F] =
    apply(t => Applicative[F].pure(tokens.get(t)))

  /**
   * OAuth 2.0 Token Introspection (RFC 7662) against the authorization server. A token is accepted when it is
   * `active`, not past `exp`, and its `aud` names `resource`.
   *
   * @param credentials
   *   how this server authenticates to the introspection endpoint, if it must
   */
  def introspection[F[_]](
      client: Client[F],
      endpoint: Uri,
      resource: Uri,
      credentials: Option[BasicCredentials] = None
  )(implicit F: Async[F]): TokenValidator[F] =
    apply { token =>
      val req = Request[F](Method.POST, endpoint)
        .withEntity(UrlForm("token" -> token, "token_type_hint" -> "access_token"))
        .putHeaders(Accept(MediaType.application.json))
        .putHeaders(credentials.map(c => Authorization(c)).toList)
      (client.expect[Json](req), F.realTime.map(_.toSeconds)).tupled.attempt.map {
        case Left(_)            => None
        case Right((json, now)) =>
          val c        = json.hcursor
          val active   = c.get[Boolean]("active").getOrElse(false)
          val exp      = c.get[Long]("exp").toOption
          val audience = c.get[List[String]]("aud").orElse(c.get[String]("aud").map(List(_))).getOrElse(Nil)
          val ok = active && exp.forall(_ > now) && audience.exists(Canonical.same(_, resource.renderString))
          Option.when(ok)(
            AuthInfo(
              subject = c.get[String]("sub").toOption,
              clientId = c.get[String]("client_id").toOption,
              scopes = c
                .get[String]("scope")
                .toOption
                .fold(Set.empty[String])(_.split(' ').filter(_.nonEmpty).toSet),
              expiresAtEpochSeconds = exp,
              claims = json.asObject.getOrElse(JsonObject.empty)
            )
          )
      }
    }
}

/**
 * Canonical server URIs (RFC 8707): scheme and host compare case-insensitively, a trailing slash is ignored.
 */
private[auth] object Canonical {
  def same(a: String, b: String): Boolean =
    (Uri.fromString(a).toOption, Uri.fromString(b).toOption) match {
      case (Some(x), Some(y)) =>
        x.scheme.map(_.value.toLowerCase) == y.scheme.map(_.value.toLowerCase) &&
        x.host.map(_.value.toLowerCase) == y.host.map(_.value.toLowerCase) &&
        x.port == y.port &&
        x.path.renderString.stripSuffix("/") == y.path.renderString.stripSuffix("/")
      case _ => a == b
    }
}

/** `WWW-Authenticate: Bearer …` challenges (RFC 6750). */
object Challenge {

  /** The parameters of the `Bearer` challenge in a `WWW-Authenticate` value, keys lower-cased. */
  def parse(value: String): Map[String, String] = {
    val at = value.toLowerCase.indexOf("bearer")
    if (at < 0) Map.empty
    else
      Param
        .findAllMatchIn(value.substring(at + "bearer".length))
        .map { m =>
          val v = Option(m.group(3)).map(_.replaceAll("""\\(.)""", "$1")).getOrElse(m.group(2))
          m.group(1).toLowerCase -> v
        }
        .toMap
  }

  def fromHeaders(headers: Headers): Map[String, String] =
    headers
      .get(CIString("WWW-Authenticate"))
      .map(_.toList.map(_.value))
      .getOrElse(Nil)
      .map(parse)
      .foldLeft(Map.empty[String, String])(_ ++ _)

  def render(params: List[(String, String)]): String =
    "Bearer " + params
      .map { case (k, v) => s"""$k="${v.replace("\\", "\\\\").replace("\"", "\\\"")}"""" }
      .mkString(", ")

  private val Param = """([A-Za-z0-9_\-]+)\s*=\s*("((?:[^"\\]|\\.)*)"|[^\s,]+)""".r
}
