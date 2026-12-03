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

package whiskers.http4s

import cats.effect.{IO, Ref}
import com.comcast.ip4s._
import io.circe.syntax._
import io.circe.Json
import munit.CatsEffectSuite
import org.http4s.circe._
import org.http4s.client.Client
import org.http4s.headers.Location
import org.http4s.implicits._
import org.http4s.{HttpApp, Method, Request, Response, Status, Uri, UrlForm}
import org.typelevel.ci.CIString
import whiskers._
import whiskers.client.McpClient
import whiskers.http4s.auth._
import whiskers.server._

import java.nio.charset.StandardCharsets.US_ASCII
import java.security.MessageDigest
import java.util.Base64

/** Knobs to make the authorization server misbehave in the ways the spec guards against. */
final case class AsOptions(
    cimd: Boolean = false,
    issInResponse: Option[String] = Some("http://auth.test"),
    metadataIssuer: String = "http://auth.test",
    expiresIn: Long = 3600
)

/** OAuth 2.1 end to end: a protected whiskers server, a fake authorization server, the client middleware. */
class AuthSuite extends CatsEffectSuite {

  private val Issuer   = "http://auth.test"
  private val Resource = uri"http://mcp.test/mcp"

  final class World(
      val app: HttpApp[IO],
      val authorizeCalls: Ref[IO, List[Map[String, String]]],
      val tokenCalls: Ref[IO, List[Map[String, String]]],
      val registrations: Ref[IO, Int]
  ) {
    val http: Client[IO] = Client.fromHttpApp(app)

    /** Plays the user: follows the authorization URL and reads the redirect, as a browser would. */
    val authorizer: Authorizer[IO] = Authorizer { url =>
      http.run(Request[IO](Method.GET, url)).use { r =>
        IO.fromOption(r.headers.get[Location])(new RuntimeException(s"no redirect: ${r.status}"))
          .map(_.uri.query.params)
      }
    }

    def client(
        config: OAuthConfig = OAuthConfig(Authorizer.loopbackRedirect(port"8976"), "auth-test")
    ): IO[McpClient[IO]] =
      OAuthClient(http, Resource, config, authorizer).flatMap { authed =>
        McpClient(HttpClientTransport(authed, Resource), Implementation("auth-test", "1"))
      }
  }

  private def world(as: AsOptions = AsOptions()): IO[World] =
    for {
      authorizeCalls <- Ref.of[IO, List[Map[String, String]]](Nil)
      tokenCalls     <- Ref.of[IO, List[Map[String, String]]](Nil)
      registrations  <- Ref.of[IO, Int](0)
      codes          <- Ref.of[IO, Map[String, (String, String)]](Map.empty)   // code -> (challenge, scope)
      tokens         <- Ref.of[IO, Map[String, (AuthInfo, String)]](Map.empty) // token -> (info, audience)
      counter        <- Ref.of[IO, Int](0)
    } yield {
      def json(j: Json): Response[IO] = Response[IO](Status.Ok).withEntity(j)

      def issue(scope: String): IO[Json] =
        counter.updateAndGet(_ + 1).flatMap { n =>
          val info = AuthInfo(Some("alice"), Some("client"), scope.split(' ').filter(_.nonEmpty).toSet)
          tokens
            .update(_ + (s"at-$n" -> (info -> Resource.renderString)))
            .as(
              Json.obj(
                "access_token"  -> s"at-$n".asJson,
                "token_type"    -> "Bearer".asJson,
                "expires_in"    -> as.expiresIn.asJson,
                "refresh_token" -> s"rt-$n".asJson,
                "scope"         -> scope.asJson
              )
            )
        }

      val authServer = HttpApp[IO] { req =>
        req.uri.path.renderString match {
          case "/.well-known/oauth-authorization-server" =>
            IO.pure(
              json(
                Json.obj(
                  "issuer"                 -> as.metadataIssuer.asJson,
                  "authorization_endpoint" -> s"$Issuer/authorize".asJson,
                  "token_endpoint"         -> s"$Issuer/token".asJson,
                  "registration_endpoint"  -> s"$Issuer/register".asJson,
                  "introspection_endpoint" -> s"$Issuer/introspect".asJson,
                  "scopes_supported"       -> List("notes:read", "notes:write", "offline_access").asJson,
                  "code_challenge_methods_supported"               -> List("S256").asJson,
                  "authorization_response_iss_parameter_supported" -> true.asJson,
                  "client_id_metadata_document_supported"          -> as.cimd.asJson
                )
              )
            )
          case "/register"  => registrations.update(_ + 1).as(json(Json.obj("client_id" -> "dyn-1".asJson)))
          case "/authorize" =>
            val p = req.uri.query.params
            for {
              _ <- authorizeCalls.update(_ :+ p)
              n <- counter.updateAndGet(_ + 1)
              _ <- codes.update(
                _ + (s"code-$n" -> (p.getOrElse("code_challenge", "") -> p.getOrElse("scope", "")))
              )
            } yield {
              val back = Uri
                .unsafeFromString(p("redirect_uri"))
                .withQueryParam("code", s"code-$n")
                .withQueryParam("state", p.getOrElse("state", ""))
              val withIss = as.issInResponse.fold(back)(i => back.withQueryParam("iss", i))
              Response[IO](Status.Found).putHeaders(Location(withIss))
            }
          case "/token" =>
            req.as[UrlForm].flatMap { form =>
              val f = form.values.view.mapValues(_.headOption.getOrElse("")).toMap
              tokenCalls.update(_ :+ f) *> (f.get("grant_type") match {
                case Some("authorization_code") =>
                  codes.get.map(_.get(f.getOrElse("code", ""))).flatMap {
                    case Some((challenge, scope))
                        if challenge == pkce(f.getOrElse("code_verifier", "")) && f
                          .get("resource")
                          .contains(Resource.renderString) =>
                      issue(scope).map(json)
                    case _ =>
                      IO.pure(
                        Response[IO](Status.BadRequest)
                          .withEntity(Json.obj("error" -> "invalid_grant".asJson))
                      )
                  }
                case Some("refresh_token") => issue("notes:read").map(json)
                case _                     => IO.pure(Response[IO](Status.BadRequest))
              })
            }
          case "/introspect" =>
            req.as[UrlForm].flatMap { form =>
              tokens.get.map(_.get(form.getFirstOrElse("token", ""))).map {
                case Some((info, aud)) =>
                  json(
                    Json.obj(
                      "active" -> true.asJson,
                      "sub"    -> info.subject.asJson,
                      "scope"  -> info.scopes.mkString(" ").asJson,
                      "aud"    -> aud.asJson
                    )
                  )
                case None => json(Json.obj("active" -> false.asJson))
              }
            }
          case _ => IO.pure(Response[IO](Status.NotFound))
        }
      }

      val mcp = McpServer
        .builder[IO](Implementation("protected", "1"))
        .tool(Tool("whoami", "Who is calling", Tool.NoArguments)) { (_, ctx) =>
          IO.pure(
            Reply.complete(
              CallToolResult.text(
                ctx.auth
                  .map(a => s"${a.subject.getOrElse("?")} ${a.scopes.toList.sorted.mkString(",")}")
                  .getOrElse("anonymous")
              )
            )
          )
        }
        .tool(Tool("write", "Needs notes:write", Tool.NoArguments))((_, _) =>
          IO.pure(Reply.complete(CallToolResult.text("written")))
        )
        .build

      val protection = new ResourceAuth[IO](
        ProtectedResource(Resource, List(Issuer), scopesSupported = List("notes:read")),
        TokenValidator(t =>
          tokens.get.map(_.get(t).collect { case (info, aud) if aud == Resource.renderString => info })
        ),
        ResourceAuth.scopesByTool(Map("write" -> Set("notes:write")))
      )
      val mcpApp = McpRoutes(mcp, auth = Some(protection)).orNotFound

      val app = HttpApp[IO](req =>
        if (req.uri.host.map(_.value).contains("auth.test")) authServer(req) else mcpApp(req)
      )
      new World(app, authorizeCalls, tokenCalls, registrations)
    }

  private def pkce(verifier: String): String =
    Base64.getUrlEncoder.withoutPadding.encodeToString(
      MessageDigest.getInstance("SHA-256").digest(verifier.getBytes(US_ASCII))
    )

  private def failure(io: IO[?]): IO[String] =
    io.attempt.map {
      case Left(e: OAuthException) => e.message
      case other                   => fail(s"expected an OAuthException, got $other")
    }

  // ---- server side --------------------------------------------------------------------------------------

  test("a request without a token gets 401 pointing at the protected resource metadata, which is served") {
    world().flatMap { w =>
      val post = Request[IO](Method.POST, Resource).withEntity("{}")
      for {
        www <- w.http
          .run(post)
          .use(r => IO.pure(r.status -> r.headers.get(CIString("WWW-Authenticate")).map(_.head.value)))
        prm <- w.http.expect[Json](
          Request[IO](Method.GET, uri"http://mcp.test/.well-known/oauth-protected-resource/mcp")
        )
        bad <- w.http
          .run(post.putHeaders("Authorization" -> "Bearer nope"))
          .use(r => IO.pure(r.headers.get(CIString("WWW-Authenticate")).map(_.head.value)))
      } yield {
        assertEquals(www._1, Status.Unauthorized)
        val challenge = Challenge.parse(www._2.getOrElse(""))
        assertEquals(
          challenge.get("resource_metadata"),
          Some("http://mcp.test/.well-known/oauth-protected-resource/mcp")
        )
        assertEquals(challenge.get("scope"), Some("notes:read"))
        assertEquals(prm.hcursor.get[String]("resource"), Right("http://mcp.test/mcp"))
        assertEquals(prm.hcursor.get[List[String]]("authorization_servers"), Right(List(Issuer)))
        assertEquals(bad.map(Challenge.parse).flatMap(_.get("error")), Some("invalid_token"))
      }
    }
  }

  // ---- the full flow ------------------------------------------------------------------------------------

  test(
    "the first request logs in: discovery, dynamic registration, PKCE with resource, then the call runs as alice"
  ) {
    world().flatMap { w =>
      for {
        c     <- w.client()
        who   <- c.callTool("whoami")
        again <- c.callTool("whoami")
        auths <- w.authorizeCalls.get
        regs  <- w.registrations.get
      } yield {
        assertEquals(who.text, "alice notes:read,offline_access")
        assertEquals(again.text, who.text)
        assertEquals(auths.size, 1) // the token is reused
        assertEquals(regs, 1)
        val p = auths.head
        assertEquals(p.get("client_id"), Some("dyn-1"))
        assertEquals(p.get("code_challenge_method"), Some("S256"))
        assertEquals(p.get("resource"), Some("http://mcp.test/mcp"))
        assertEquals(p.get("scope"), Some("notes:read offline_access"))
      }
    }
  }

  test("403 insufficient_scope steps up with the union of old and new scopes") {
    world().flatMap { w =>
      for {
        c     <- w.client()
        _     <- c.callTool("whoami")
        out   <- c.callTool("write")
        auths <- w.authorizeCalls.get
      } yield {
        assertEquals(out.text, "written")
        assertEquals(auths.size, 2)
        assertEquals(auths(1).get("scope"), Some("notes:read notes:write offline_access"))
      }
    }
  }

  test("a Client ID Metadata Document is used when the server supports it, with no registration") {
    world(AsOptions(cimd = true)).flatMap { w =>
      val config = OAuthConfig(
        Authorizer.loopbackRedirect(port"8976"),
        "auth-test",
        clientMetadataDocument = Some(uri"https://client.test/oauth/metadata.json")
      )
      for {
        c     <- w.client(config)
        _     <- c.callTool("whoami")
        auths <- w.authorizeCalls.get
        regs  <- w.registrations.get
      } yield {
        assertEquals(auths.head.get("client_id"), Some("https://client.test/oauth/metadata.json"))
        assertEquals(regs, 0)
      }
    }
  }

  test("credentials pre-registered with another issuer are never used") {
    world().flatMap { w =>
      val config = OAuthConfig(
        Authorizer.loopbackRedirect(port"8976"),
        "auth-test",
        preregistered = Map("http://other.test" -> ClientCredentials("other-client")),
        dynamicRegistration = false
      )
      failure(w.client(config).flatMap(_.callTool("whoami"))).map(m =>
        assert(m.contains("registered with http://other.test"), m)
      )
    }
  }

  test(
    "an authorization response from the wrong issuer is rejected before the code reaches the token endpoint"
  ) {
    world(AsOptions(issInResponse = Some("http://evil.test"))).flatMap { w =>
      for {
        msg    <- failure(w.client().flatMap(_.callTool("whoami")))
        tokens <- w.tokenCalls.get
      } yield {
        assert(msg.contains("http://evil.test"), msg)
        assertEquals(tokens, Nil)
      }
    }
  }

  test("a missing iss is rejected when the server advertises it") {
    world(AsOptions(issInResponse = None)).flatMap { w =>
      failure(w.client().flatMap(_.callTool("whoami"))).map(m => assert(m.contains("no iss"), m))
    }
  }

  test("authorization server metadata claiming another issuer is rejected") {
    world(AsOptions(metadataIssuer = "http://honest.test")).flatMap { w =>
      for {
        msg   <- failure(w.client().flatMap(_.callTool("whoami")))
        auths <- w.authorizeCalls.get
      } yield {
        assert(msg.contains("claims issuer 'http://honest.test'"), msg)
        assertEquals(auths, Nil)
      }
    }
  }

  test("an expired access token is refreshed without asking the user again") {
    world(AsOptions(expiresIn = 0)).flatMap { w =>
      for {
        c      <- w.client()
        _      <- c.callTool("whoami")
        _      <- c.callTool("whoami")
        auths  <- w.authorizeCalls.get
        grants <- w.tokenCalls.get.map(_.flatMap(_.get("grant_type")))
      } yield {
        assertEquals(auths.size, 1)
        assert(grants.contains("refresh_token"), grants)
        assertEquals(grants.head, "authorization_code")
      }
    }
  }

  test("token introspection checks active and audience") {
    world().flatMap { w =>
      val introspect = (resource: Uri) =>
        TokenValidator.introspection[IO](w.http, uri"http://auth.test/introspect", resource)
      for {
        c             <- w.client()
        _             <- c.callTool("whoami")
        ok            <- introspect(Resource).validate("at-2")
        wrongAudience <- introspect(uri"http://elsewhere.test/mcp").validate("at-2")
        unknown       <- introspect(Resource).validate("forged")
      } yield {
        assertEquals(ok.flatMap(_.subject), Some("alice"))
        assertEquals(wrongAudience, None)
        assertEquals(unknown, None)
      }
    }
  }

  test("WWW-Authenticate parsing handles quoting and several parameters") {
    val p = Challenge.parse(
      """Bearer error="insufficient_scope", scope="a b", resource_metadata="https://x/y", error_description="say \"hi\"" """
    )
    assertEquals(p.get("scope"), Some("a b"))
    assertEquals(p.get("error_description"), Some("""say "hi""""))
    assertEquals(
      Challenge.parse(Challenge.render(List("scope" -> "x y", "error" -> "e"))),
      Map("scope" -> "x y", "error" -> "e")
    )
  }
}
