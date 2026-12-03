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

import cats.effect.std.Mutex
import cats.effect.{Async, Ref, Resource, Sync}
import cats.syntax.all._
import io.circe.syntax._
import io.circe.{Decoder, Json}
import org.http4s.{BasicCredentials, MediaType, Method, Request, Response, Status, Uri, UrlForm}
import org.http4s.circe._
import org.http4s.client.Client
import org.http4s.headers.{Accept, Authorization}

import java.nio.charset.StandardCharsets.US_ASCII
import java.security.{MessageDigest, SecureRandom}
import java.util.Base64

/** How this client identifies itself to an authorization server. */
final case class ClientCredentials(clientId: String, clientSecret: Option[String] = None)

/**
 * How an MCP client gets OAuth tokens.
 *
 * Registration follows the spec's order: credentials pre-registered for the authorization server's issuer,
 * then a Client ID Metadata Document (when the server advertises `client_id_metadata_document_supported`),
 * then Dynamic Client Registration (deprecated in 2026-07-28, kept for older servers).
 *
 * @param redirectUri
 *   where the authorization server sends the user back, e.g. [[Authorizer.loopbackRedirect]]
 * @param preregistered
 *   client credentials keyed by the issuer that issued them; never sent to another issuer
 * @param clientMetadataDocument
 *   the HTTPS URL of this client's metadata document, used as its `client_id`
 * @param scopes
 *   scopes to request instead of the server's challenge or `scopes_supported`
 * @param maxAttempts
 *   authorization attempts per request (first login, then step-ups) before giving up
 */
final case class OAuthConfig(
    redirectUri: Uri,
    clientName: String,
    preregistered: Map[String, ClientCredentials] = Map.empty,
    clientMetadataDocument: Option[Uri] = None,
    dynamicRegistration: Boolean = true,
    applicationType: String = "native",
    scopes: Option[Set[String]] = None,
    requestOfflineAccess: Boolean = true,
    maxAttempts: Int = 3
)

/** Sends the user to the authorization page and returns the query parameters of the redirect back. */
trait Authorizer[F[_]] {
  def authorize(url: Uri): F[Map[String, String]]
}

object Authorizer {

  def apply[F[_]](f: Uri => F[Map[String, String]]): Authorizer[F] = new Authorizer[F] {
    def authorize(url: Uri): F[Map[String, String]] = f(url)
  }

  /** The redirect URI [[loopback]] listens on: `http://127.0.0.1:<port>/callback`. */
  def loopbackRedirect(port: com.comcast.ip4s.Port): Uri =
    Uri.unsafeFromString(s"http://127.0.0.1:${port.value}/callback")

  /**
   * For CLI and desktop clients: listens on [[loopbackRedirect]] for the one redirect, while `open` shows the
   * user the authorization page (by default it is printed to stderr and opened in the browser when the
   * platform allows).
   */
  def loopback[F[_]](port: com.comcast.ip4s.Port, open: Option[Uri => F[Unit]] = None)(implicit
      F: Async[F],
      network: fs2.io.net.Network[F]
  ): Authorizer[F] =
    apply { url =>
      cats.effect.Deferred[F, Map[String, String]].flatMap { done =>
        val app = org.http4s.HttpApp[F] { req =>
          if (req.uri.path.renderString == "/callback")
            done
              .complete(req.uri.query.params)
              .as(
                Response[F](Status.Ok)
                  .withEntity("<html><body><p>Signed in. You can close this tab.</p></body></html>")
                  .withContentType(org.http4s.headers.`Content-Type`(MediaType.text.html))
              )
          else F.pure(Response[F](Status.NotFound))
        }
        org.http4s.ember.server.EmberServerBuilder
          .default[F]
          .withHost(com.comcast.ip4s.Host.fromString("127.0.0.1").get)
          .withPort(port)
          .withHttpApp(app)
          .build
          .use(_ => open.getOrElse((u: Uri) => openInBrowser[F](u))(url) *> done.get)
      }
    }

  /** Prints the URL to stderr and asks the desktop to open it, if there is one. */
  def openInBrowser[F[_]](url: Uri)(implicit F: Sync[F]): F[Unit] =
    F.blocking {
      System.err.println(s"Open this page to sign in: ${url.renderString}")
      try
        if (
          java.awt.Desktop.isDesktopSupported && java.awt.Desktop.getDesktop.isSupported(
            java.awt.Desktop.Action.BROWSE
          )
        )
          java.awt.Desktop.getDesktop.browse(new java.net.URI(url.renderString))
      catch { case _: Throwable => () }
    }
}

/** The tokens for one MCP server, with what is needed to refresh them. */
final case class TokenSet(
    accessToken: String,
    refreshToken: Option[String],
    expiresAtEpochSeconds: Option[Long],
    scopes: Set[String],
    issuer: String,
    tokenEndpoint: Uri,
    client: ClientCredentials
)

/**
 * Where tokens live between requests (and, with your own implementation, between runs). Keyed by resource.
 */
trait TokenStore[F[_]] {
  def load(resource: String): F[Option[TokenSet]]
  def save(resource: String, tokens: TokenSet): F[Unit]
}

object TokenStore {
  def inMemory[F[_]: Sync]: F[TokenStore[F]] =
    Ref.of[F, Map[String, TokenSet]](Map.empty).map { ref =>
      new TokenStore[F] {
        def load(resource: String): F[Option[TokenSet]]       = ref.get.map(_.get(resource))
        def save(resource: String, tokens: TokenSet): F[Unit] = ref.update(_ + (resource -> tokens))
      }
    }
}

/** Something went wrong while getting a token; the message says what, never the secret. */
final case class OAuthException(message: String)
    extends RuntimeException(message)
    with whiskers.client.ClientTransport.Fatal

/**
 * The client side of MCP authorization: an http4s [[org.http4s.client.Client]] middleware that adds
 * `Authorization: Bearer` to every request to the MCP server and, when the server answers `401` or
 * `403 insufficient_scope`, runs the OAuth 2.1 flow the 2026-07-28 spec prescribes, then retries:
 *
 *   1. Protected Resource Metadata from the challenge's `resource_metadata`, else the well-known URIs;
 *   1. authorization server metadata (RFC 8414 / OIDC discovery, in the spec's order), rejected unless its
 *      `issuer` is exactly the one asked for;
 *   1. registration (pre-registered, Client ID Metadata Document, or dynamic);
 *   1. authorization code with PKCE `S256` and `resource` (RFC 8707) through the [[Authorizer]], with the
 *      response's `iss` checked against the recorded issuer (RFC 9207) before the code goes anywhere;
 *   1. token exchange, refresh when the access token expires, step-up with the union of scopes.
 *
 * {{{
 *   EmberClientBuilder.default[IO].build.evalMap { http =>
 *     OAuthClient(http, uri"https://mcp.example.com/mcp", config, Authorizer.loopback(port"8976"))
 *       .flatMap(authed => McpClient(HttpClientTransport(authed, uri"https://mcp.example.com/mcp"), info))
 *   }
 * }}}
 *
 * Wrap only the client you use for the MCP endpoint: tokens must not reach any other server.
 */
object OAuthClient {

  def apply[F[_]](
      http: Client[F],
      resource: Uri,
      config: OAuthConfig,
      authorizer: Authorizer[F],
      store: Option[TokenStore[F]] = None
  )(implicit F: Async[F]): F[Client[F]] =
    (
      store.fold(TokenStore.inMemory[F])(F.pure),
      Mutex[F],
      Ref.of[F, Map[String, ClientCredentials]](Map.empty)
    )
      .mapN((s, lock, registered) =>
        new Flow[F](http, resource, config, authorizer, s, lock, registered).client
      )

  final private class Flow[F[_]](
      http: Client[F],
      resource: Uri,
      config: OAuthConfig,
      authorizer: Authorizer[F],
      store: TokenStore[F],
      lock: Mutex[F],
      registered: Ref[F, Map[String, ClientCredentials]]
  )(implicit F: Async[F]) {

    private val key = resource.renderString

    val client: Client[F] = Client[F] { req =>
      Resource
        .eval(lock.lock.surround(store.load(key).flatMap(_.traverse(fresh))))
        .flatMap(send(req, _, config.maxAttempts))
    }

    private def send(req: Request[F], tokens: Option[TokenSet], attempts: Int): Resource[F, Response[F]] =
      Resource.eval(http.run(withBearer(req, tokens)).allocated).flatMap { case (resp, release) =>
        lazy val challenge             = Challenge.fromHeaders(resp.headers)
        val retry: Option[F[TokenSet]] = resp.status match {
          case Status.Unauthorized if attempts > 0 => Some(recover(tokens, challenge))
          case Status.Forbidden if attempts > 0 && challenge.get("error").contains("insufficient_scope") =>
            // Step-up: keep what was granted, add what this operation needs.
            Some(lock.lock.surround(authorize(challenge, tokens.fold(Set.empty[String])(_.scopes))))
          case _ => None
        }
        retry match {
          case None      => Resource.make(F.pure(resp))(_ => release)
          case Some(get) => Resource.eval(release *> get).flatMap(t => send(req, Some(t), attempts - 1))
        }
      }

    private def withBearer(req: Request[F], tokens: Option[TokenSet]): Request[F] =
      tokens.fold(req)(t =>
        req.putHeaders(
          Authorization(org.http4s.Credentials.Token(org.http4s.AuthScheme.Bearer, t.accessToken))
        )
      )

    /** After a 401: another request may already have fixed it; else refresh; else log in again. */
    private def recover(used: Option[TokenSet], challenge: Map[String, String]): F[TokenSet] =
      lock.lock.surround {
        store.load(key).flatMap {
          case Some(latest) if !used.exists(_.accessToken == latest.accessToken) => F.pure(latest)
          case Some(latest) if latest.refreshToken.isDefined                     =>
            refresh(latest).handleErrorWith(_ => authorize(challenge, latest.scopes))
          case _ => authorize(challenge, Set.empty)
        }
      }

    /** Refreshes ahead of time when the access token has expired (with a little slack). */
    private def fresh(t: TokenSet): F[TokenSet] =
      F.realTime.map(_.toSeconds).flatMap { now =>
        if (t.expiresAtEpochSeconds.exists(_ <= now + 30) && t.refreshToken.isDefined)
          refresh(t).handleError(_ => t)
        else F.pure(t)
      }

    private def refresh(t: TokenSet): F[TokenSet] =
      tokenRequest(
        t.tokenEndpoint,
        t.client,
        List(
          "grant_type"    -> "refresh_token",
          "refresh_token" -> t.refreshToken.getOrElse(""),
          "resource"      -> key
        ),
        t.issuer,
        t.scopes
      ).map(n => n.copy(refreshToken = n.refreshToken.orElse(t.refreshToken))).flatTap(store.save(key, _))

    // ---- the full flow ------------------------------------------------------------------------------

    private def authorize(challenge: Map[String, String], granted: Set[String]): F[TokenSet] =
      for {
        prm    <- protectedResource(challenge.get("resource_metadata"))
        issuer <- prm.authorizationServers.headOption
          .liftTo[F](OAuthException("no authorization_servers in the metadata"))
        as <- serverMetadata(issuer)
        _  <- F.raiseUnless(as.codeChallengeMethods.contains("S256"))(
          OAuthException(
            s"$issuer does not advertise PKCE S256 (code_challenge_methods_supported); refusing to continue"
          )
        )
        creds    <- credentials(issuer, as)
        verifier <- random(32)
        state    <- random(16)
        scopes = selectScopes(challenge, prm, as) ++ granted
        url    = withParams(
          as.authorizationEndpoint,
          List(
            "response_type"         -> "code",
            "client_id"             -> creds.clientId,
            "redirect_uri"          -> config.redirectUri.renderString,
            "state"                 -> state,
            "code_challenge"        -> challengeOf(verifier),
            "code_challenge_method" -> "S256",
            "resource"              -> key
          ) ++ Option.when(scopes.nonEmpty)("scope" -> scopes.toList.sorted.mkString(" ")).toList
        )
        callback <- authorizer.authorize(url)
        code     <- validateCallback(callback, issuer, as.issParameterSupported, state)
        tokens   <- tokenRequest(
          as.tokenEndpoint,
          creds,
          List(
            "grant_type"    -> "authorization_code",
            "code"          -> code,
            "redirect_uri"  -> config.redirectUri.renderString,
            "code_verifier" -> verifier,
            "resource"      -> key
          ),
          issuer,
          scopes
        )
        _ <- store.save(key, tokens)
      } yield tokens

    /** RFC 9207 as the spec's table puts it, then `state`, then any error; only then is the code used. */
    private def validateCallback(
        params: Map[String, String],
        issuer: String,
        issAdvertised: Boolean,
        state: String
    ): F[String] =
      (params.get("iss"), issAdvertised) match {
        case (None, true) =>
          F.raiseError(
            OAuthException("the authorization response has no iss, though the server advertises it")
          )
        // Simple string comparison, no normalization; on mismatch, error fields must not be shown either.
        case (Some(iss), _) if iss != issuer =>
          F.raiseError(OAuthException(s"the authorization response came from issuer '$iss', not '$issuer'"))
        case _ if !params.get("state").contains(state) =>
          F.raiseError(OAuthException("the authorization response has the wrong state"))
        case _ =>
          params.get("error") match {
            case Some(e) =>
              F.raiseError(
                OAuthException(s"authorization failed: $e ${params.getOrElse("error_description", "")}".trim)
              )
            case None =>
              params.get("code").liftTo[F](OAuthException("the authorization response has no code"))
          }
      }

    private def selectScopes(
        challenge: Map[String, String],
        prm: ResourceMeta,
        as: ServerMeta
    ): Set[String] = {
      val base = config.scopes
        .orElse(challenge.get("scope").map(_.split(' ').filter(_.nonEmpty).toSet))
        .getOrElse(prm.scopesSupported.toSet)
      if (config.requestOfflineAccess && as.scopesSupported.contains("offline_access") && base.nonEmpty)
        base + "offline_access"
      else base
    }

    // ---- discovery ----------------------------------------------------------------------------------

    private def protectedResource(fromChallenge: Option[String]): F[ResourceMeta] = {
      val wellKnown = List(
        ResourceAuth.metadataUri(resource),
        resource.withPath(Uri.Path.unsafeFromString(ResourceAuth.WellKnown))
      )
      val candidates = fromChallenge.flatMap(Uri.fromString(_).toOption).toList ++ wellKnown
      firstJson(candidates.distinct)
        .flatMap { case (_, json) =>
          F.fromEither(
            json
              .as[ResourceMeta]
              .leftMap(e => OAuthException(s"invalid protected resource metadata: ${e.getMessage}"))
          )
        }
        .flatTap { m =>
          // RFC 9728: the metadata must be about the server we are talking to.
          F.raiseUnless(Canonical.same(m.resource, key))(
            OAuthException(s"the protected resource metadata is for '${m.resource}', not '$key'")
          )
        }
    }

    private def serverMetadata(issuer: String): F[ServerMeta] =
      Uri.fromString(issuer).leftMap(_ => OAuthException(s"invalid issuer $issuer")).liftTo[F].flatMap {
        iss =>
          val path          = iss.path.renderString.stripSuffix("/")
          def at(p: String) = iss.withPath(Uri.Path.unsafeFromString(p)).copy(query = org.http4s.Query.empty)
          val candidates    =
            if (path.isEmpty)
              List(at("/.well-known/oauth-authorization-server"), at("/.well-known/openid-configuration"))
            else
              List(
                at(s"/.well-known/oauth-authorization-server$path"),
                at(s"/.well-known/openid-configuration$path"),
                at(s"$path/.well-known/openid-configuration")
              )
          firstJson(candidates).flatMap { case (from, json) =>
            F.fromEither(
              json
                .as[ServerMeta]
                .leftMap(e => OAuthException(s"invalid authorization server metadata: ${e.getMessage}"))
            ).flatTap { m =>
              // RFC 8414 §3.3: an issuer that differs from the one we asked about is an attack, not a typo.
              F.raiseUnless(m.issuer == issuer)(
                OAuthException(s"metadata at $from claims issuer '${m.issuer}', expected '$issuer'")
              )
            }
          }
      }

    /** The first URL, in order, that answers with JSON. */
    private def firstJson(urls: List[Uri]): F[(Uri, Json)] =
      urls
        .collectFirstSomeM { url =>
          http
            .run(Request[F](Method.GET, url).putHeaders(Accept(MediaType.application.json)))
            .use(r =>
              if (r.status.isSuccess) r.as[Json].map(j => Option(url -> j))
              else F.pure(Option.empty[(Uri, Json)])
            )
            .handleError(_ => None)
        }
        .flatMap(_.liftTo[F](OAuthException(s"no metadata found at ${urls.mkString(", ")}")))

    // ---- registration -------------------------------------------------------------------------------

    private def credentials(issuer: String, as: ServerMeta): F[ClientCredentials] =
      config.preregistered.get(issuer) match {
        case Some(c) => F.pure(c)
        case None    =>
          config.clientMetadataDocument.filter(_ => as.clientIdMetadataDocumentSupported) match {
            case Some(doc) => F.pure(ClientCredentials(doc.renderString))
            case None      =>
              registered.get.map(_.get(issuer)).flatMap {
                case Some(c) => F.pure(c)
                case None    =>
                  as.registrationEndpoint.filter(_ => config.dynamicRegistration) match {
                    case Some(endpoint) =>
                      register(endpoint).flatTap(c => registered.update(_ + (issuer -> c)))
                    case None if config.preregistered.nonEmpty =>
                      F.raiseError(
                        OAuthException(
                          s"the client is registered with ${config.preregistered.keys.mkString(", ")}, not with $issuer"
                        )
                      )
                    case None => F.raiseError(OAuthException(s"no way to register with $issuer"))
                  }
              }
          }
      }

    private def register(endpoint: Uri): F[ClientCredentials] = {
      val body = Json.obj(
        "client_name"                -> config.clientName.asJson,
        "redirect_uris"              -> List(config.redirectUri.renderString).asJson,
        "grant_types"                -> List("authorization_code", "refresh_token").asJson,
        "response_types"             -> List("code").asJson,
        "token_endpoint_auth_method" -> "none".asJson,
        "application_type"           -> config.applicationType.asJson
      )
      http.run(Request[F](Method.POST, endpoint).withEntity(body)).use { r =>
        if (!r.status.isSuccess)
          r.bodyText.compile.string.flatMap(b =>
            F.raiseError(OAuthException(s"registration failed (${r.status.code}): ${b.take(200)}"))
          )
        else
          r.as[Json].flatMap { j =>
            val c = j.hcursor
            c.get[String]("client_id")
              .map(ClientCredentials(_, c.get[String]("client_secret").toOption))
              .leftMap(_ => OAuthException("registration response has no client_id"))
              .liftTo[F]
          }
      }
    }

    // ---- tokens -------------------------------------------------------------------------------------

    private def tokenRequest(
        endpoint: Uri,
        creds: ClientCredentials,
        form: List[(String, String)],
        issuer: String,
        requested: Set[String]
    ): F[TokenSet] = {
      val withClient = if (creds.clientSecret.isEmpty) form :+ ("client_id" -> creds.clientId) else form
      val req        = Request[F](Method.POST, endpoint)
        .withEntity(UrlForm(withClient: _*))
        .putHeaders(Accept(MediaType.application.json))
        .putHeaders(creds.clientSecret.map(s => Authorization(BasicCredentials(creds.clientId, s))).toList)
      (
        http.run(req).use { r =>
          r.as[Json].map(r.status -> _)
        },
        F.realTime.map(_.toSeconds)
      ).tupled.flatMap { case ((status, json), now) =>
        val c = json.hcursor
        if (!status.isSuccess)
          F.raiseError(
            OAuthException(s"token request failed: ${c.get[String]("error").getOrElse(status.code.toString)}")
          )
        else
          c.get[String]("access_token")
            .leftMap(_ => OAuthException("token response has no access_token"))
            .liftTo[F]
            .map { access =>
              TokenSet(
                accessToken = access,
                refreshToken = c.get[String]("refresh_token").toOption,
                expiresAtEpochSeconds = c.get[Long]("expires_in").toOption.map(now + _),
                scopes =
                  c.get[String]("scope").toOption.fold(requested)(_.split(' ').filter(_.nonEmpty).toSet),
                issuer = issuer,
                tokenEndpoint = endpoint,
                client = creds
              )
            }
      }
    }

    private def withParams(base: Uri, params: List[(String, String)]): Uri =
      params.foldLeft(base) { case (u, (k, v)) => u.withQueryParam(k, v) }

    private val rng = new SecureRandom()

    private def random(bytes: Int): F[String] =
      F.delay {
        val b = new Array[Byte](bytes)
        rng.nextBytes(b)
        Base64.getUrlEncoder.withoutPadding.encodeToString(b)
      }

    private def challengeOf(verifier: String): String =
      Base64.getUrlEncoder.withoutPadding.encodeToString(
        MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(US_ASCII))
      )
  }

  final private case class ResourceMeta(
      resource: String,
      authorizationServers: List[String],
      scopesSupported: List[String]
  )

  private object ResourceMeta {
    implicit val decoder: Decoder[ResourceMeta] = Decoder.instance { c =>
      for {
        r  <- c.get[String]("resource")
        as <- c.get[List[String]]("authorization_servers")
        s  <- c.get[Option[List[String]]]("scopes_supported")
      } yield ResourceMeta(r, as, s.getOrElse(Nil))
    }
  }

  final private case class ServerMeta(
      issuer: String,
      authorizationEndpoint: Uri,
      tokenEndpoint: Uri,
      registrationEndpoint: Option[Uri],
      scopesSupported: List[String],
      codeChallengeMethods: List[String],
      issParameterSupported: Boolean,
      clientIdMetadataDocumentSupported: Boolean
  )

  private object ServerMeta {
    implicit val decoder: Decoder[ServerMeta] = Decoder.instance { c =>
      for {
        issuer <- c.get[String]("issuer")
        authz  <- c.get[Uri]("authorization_endpoint")
        token  <- c.get[Uri]("token_endpoint")
        reg    <- c.get[Option[Uri]]("registration_endpoint")
        scopes <- c.get[Option[List[String]]]("scopes_supported")
        pkce   <- c.get[Option[List[String]]]("code_challenge_methods_supported")
        iss    <- c.get[Option[Boolean]]("authorization_response_iss_parameter_supported")
        cimd   <- c.get[Option[Boolean]]("client_id_metadata_document_supported")
      } yield ServerMeta(
        issuer,
        authz,
        token,
        reg,
        scopes.getOrElse(Nil),
        pkce.getOrElse(Nil),
        iss.getOrElse(false),
        cimd.getOrElse(false)
      )
    }
  }
}
