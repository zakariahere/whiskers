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

import cats.data.OptionT
import cats.effect.Async
import cats.effect.std.Queue
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.Stream
import io.circe.JsonObject
import org.http4s.{Headers, HttpRoutes, MediaType, Method, ServerSentEvent, Status, Uri}
import org.http4s.{Request => HttpRequest, Response => HttpResponse}
import org.http4s.headers.{`Content-Type`, Allow}
import org.typelevel.ci.CIString

import scala.concurrent.duration._
import whiskers.{JsonRpcMessage, McpError, McpHeaders, Protocol}
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Response}
import whiskers.http4s.auth.ResourceAuth
import whiskers.server.{AuthInfo, McpServer}

/**
 * The server side of Streamable HTTP (2026-07-28): one endpoint, one POST per message, no sessions, no GET
 * stream. Requests are checked against their mirrored headers (`MCP-Protocol-Version`, `Mcp-Method`,
 * `Mcp-Name`, `Mcp-Param-*`) before the body is trusted.
 *
 * A request is answered with plain JSON unless the handler emits a notification (progress) before it
 * finishes; only then is the response upgraded to an SSE stream. Closing that stream cancels the request.
 * `subscriptions/listen` is always an SSE stream, kept open with comment lines while it is quiet.
 */
object McpRoutes {

  /**
   * @param keepAlive
   *   how often an idle SSE stream gets a `:` comment line, so proxies and client timeouts leave long
   *   `subscriptions/listen` streams open; `None` disables it
   */
  final case class Config(
      path: String = "mcp",
      allowOrigin: Option[String] => Boolean = Config.localOrigins,
      keepAlive: Option[FiniteDuration] = Some(15.seconds)
  )

  object Config {

    /** No `Origin` (non-browser clients), or a loopback origin. Blocks DNS-rebinding attacks. */
    val localOrigins: Option[String] => Boolean = {
      case None    => true
      case Some(o) =>
        Uri
          .fromString(o)
          .toOption
          .flatMap(_.host)
          .map(_.value.toLowerCase)
          .exists(h => h == "localhost" || h == "127.0.0.1" || h == "[::1]" || h == "::1")
    }

    val anyOrigin: Option[String] => Boolean = _ => true
  }

  /**
   * @param auth
   *   OAuth protection: Protected Resource Metadata, bearer token validation, scope challenges. Without it
   *   the endpoint is open, which is right for a server bound to loopback.
   */
  def apply[F[_]: Async](
      server: McpServer[F],
      config: Config = Config(),
      auth: Option[ResourceAuth[F]] = None
  ): HttpRoutes[F] = {
    val segments = config.path.split('/').filter(_.nonEmpty).toVector
    val mcp      = HttpRoutes[F] { req =>
      if (req.uri.path.segments.map(_.decoded()) != segments) OptionT.none
      else
        OptionT.liftF(req.method match {
          case Method.POST => authorize(auth, req)(caller => post(server, config, req, auth, caller))
          // Sessions (DELETE) and the standalone GET stream do not exist in this revision.
          case _ => Async[F].pure(HttpResponse[F](Status.MethodNotAllowed).putHeaders(Allow(Method.POST)))
        })
    }
    auth.fold(mcp)(a => a.metadataRoutes <+> mcp)
  }

  /** Every POST must carry a valid token when the server is protected; the spec says 401 otherwise. */
  private def authorize[F[_]](auth: Option[ResourceAuth[F]], req: HttpRequest[F])(
      next: Option[AuthInfo] => F[HttpResponse[F]]
  )(implicit F: Async[F]): F[HttpResponse[F]] =
    auth match {
      case None    => next(None)
      case Some(a) =>
        val denied = (presented: Boolean) =>
          jsonResponse[F](Status.Unauthorized, Failure(None, McpError.invalidRequest("Unauthorized")))
            .putHeaders("WWW-Authenticate" -> a.unauthorized(presented))
        a.bearer(req.headers) match {
          case None        => F.pure(denied(false))
          case Some(token) =>
            a.validator.validate(token).flatMap(_.fold(F.pure(denied(true)))(i => next(Some(i))))
        }
    }

  private val SseHeaders = Headers("X-Accel-Buffering" -> "no", "Cache-Control" -> "no-cache")

  private def post[F[_]](
      server: McpServer[F],
      config: Config,
      req: HttpRequest[F],
      auth: Option[ResourceAuth[F]],
      caller: Option[AuthInfo]
  )(implicit F: Async[F]): F[HttpResponse[F]] = {
    val origin = req.headers.get(CIString("Origin")).map(_.head.value)
    if (!config.allowOrigin(origin))
      F.pure(jsonResponse(Status.Forbidden, Failure(None, McpError.invalidRequest("Origin not allowed"))))
    else
      req.bodyText.compile.string.flatMap { body =>
        JsonRpcMessage.parse(body) match {
          case Left(err)              => F.pure(jsonResponse(Status.BadRequest, Failure(None, err)))
          case Right(_: Notification) => F.pure(HttpResponse[F](Status.Accepted))
          case Right(_: JsonRpcMessage.Response) =>
            F.pure(
              jsonResponse(
                Status.BadRequest,
                Failure(None, McpError.invalidRequest("clients must not send responses"))
              )
            )
          case Right(r: Request) =>
            validate(server, req.headers, r).flatMap {
              case Left(err) => F.pure(jsonResponse(statusOf(err), Failure(Some(r.id), err)))
              case Right(()) if r.method == Protocol.Method.SubscriptionsListen && !acceptsSse(req.headers) =>
                // A listen stream only exists as SSE; a JSON-only client would wait forever.
                val err = McpError.invalidRequest("subscriptions/listen needs Accept: text/event-stream")
                F.pure(jsonResponse(Status.NotAcceptable, Failure(Some(r.id), err)))
              case Right(()) =>
                val missing = auth.fold(Set.empty[String])(_.requiredScopes(r)) -- caller.fold(
                  Set.empty[String]
                )(_.scopes)
                auth.filter(_ => missing.nonEmpty) match {
                  case Some(a) =>
                    // Step-up: the token is fine but too narrow. Name every scope this operation needs at once.
                    val needed = a.requiredScopes(r)
                    F.pure(
                      jsonResponse[F](
                        Status.Forbidden,
                        Failure(Some(r.id), McpError.invalidRequest("insufficient_scope"))
                      )
                        .putHeaders("WWW-Authenticate" -> a.insufficientScope(needed))
                    )
                  case None => respond(server, config, r, acceptsSse(req.headers), caller)
                }
            }
        }
      }
  }

  private def respond[F[_]](
      server: McpServer[F],
      config: Config,
      r: Request,
      sse: Boolean,
      caller: Option[AuthInfo]
  )(implicit F: Async[F]): F[HttpResponse[F]] =
    Queue.unbounded[F, Either[Notification, Response]].flatMap { q =>
      server.handle(r, n => q.offer(Left(n)), caller).flatMap(resp => q.offer(Right(resp))).start.flatMap {
        fiber =>
          q.take.flatMap {
            case Right(resp)        => F.pure(jsonResponse(statusOf(resp), resp))
            case Left(first) if sse =>
              val messages =
                (Stream.emit(Left(first)) ++ Stream.fromQueueUnterminated(q).takeThrough(_.isLeft))
                  .map(m => ServerSentEvent(data = Some(JsonRpcMessage.render(m.merge))))
              val events = config.keepAlive
                .fold(messages)(every =>
                  messages.mergeHaltL(Stream.awakeEvery[F](every).as(ServerSentEvent(comment = Some(""))))
                )
                .onFinalize(fiber.cancel) // client hung up: that is the cancellation signal
              F.pure(HttpResponse[F](Status.Ok).withEntity(events).putHeaders(SseHeaders))
            case Left(_) =>
              // The client cannot take a stream: drop the notifications, wait for the answer.
              def last: F[Response] = q.take.flatMap(_.fold(_ => last, F.pure))
              last.map(resp => jsonResponse(statusOf(resp), resp))
          }
      }
    }

  private def acceptsSse(h: Headers): Boolean =
    h.get(CIString("Accept")).exists(_.toList.exists(_.value.toLowerCase.contains("text/event-stream")))

  private def jsonResponse[F[_]](status: Status, m: JsonRpcMessage): HttpResponse[F] =
    HttpResponse[F](status)
      .withEntity(JsonRpcMessage.render(m))
      .withContentType(`Content-Type`(MediaType.application.json))

  private def statusOf(resp: Response): Status = resp match {
    case Failure(_, e) => statusOf(e)
    case _             => Status.Ok
  }

  private def statusOf(e: McpError): Status = e.code match {
    case McpError.HeaderMismatch | McpError.UnsupportedProtocolVersion |
        McpError.MissingRequiredClientCapability =>
      Status.BadRequest
    case McpError.MethodNotFound                       => Status.NotFound
    case McpError.ParseError | McpError.InvalidRequest => Status.BadRequest
    case _                                             => Status.Ok
  }

  /**
   * Header/body agreement. Routing layers decide on the headers and the server acts on the body; if the two
   * could differ, a gateway's policy could be bypassed. So any disagreement is a 400 (-32020).
   */
  private[http4s] def validate[F[_]](
      server: McpServer[F],
      headers: Headers,
      r: Request
  )(implicit F: cats.Monad[F]): F[Either[McpError, Unit]] = {
    def header(name: String): Option[String] = headers.get(CIString(name)).map(_.head.value)
    def mismatch(msg: String)                = McpError.headerMismatch(msg)

    val bodyVersion =
      r.params("_meta").flatMap(_.asObject).flatMap(_(Protocol.Meta.ProtocolVersion)).flatMap(_.asString)

    val version: Either[McpError, Unit] = header(Protocol.Header.ProtocolVersion) match {
      case None => Left(mismatch(s"missing ${Protocol.Header.ProtocolVersion} header"))
      case Some(h) if bodyVersion.exists(_ != h) =>
        Left(
          mismatch(s"${Protocol.Header.ProtocolVersion} header '$h' does not match body '${bodyVersion.get}'")
        )
      case Some(h) if !Protocol.SupportedVersions.contains(h) =>
        Left(McpError.unsupportedProtocolVersion(h, Protocol.SupportedVersions))
      case Some(_) => Right(())
    }

    val method: Either[McpError, Unit] = header(Protocol.Header.Method) match {
      case Some(m) if m == r.method => Right(())
      case Some(m) => Left(mismatch(s"Mcp-Method header '$m' does not match body '${r.method}'"))
      case None    => Left(mismatch("missing Mcp-Method header"))
    }

    val bodyName                     = Protocol.nameOf(r.method, r.params)
    val name: Either[McpError, Unit] =
      if (!Protocol.NamedMethods.contains(r.method) && !Protocol.TaskMethods.contains(r.method)) Right(())
      else
        header(Protocol.Header.Name) match {
          case None      => Left(mismatch("missing Mcp-Name header"))
          case Some(raw) =>
            McpHeaders.decode(raw).leftMap(mismatch).flatMap { h =>
              if (bodyName.contains(h)) Right(())
              else Left(mismatch(s"Mcp-Name header '$h' does not match body '${bodyName.getOrElse("")}'"))
            }
        }

    def params(tool: Option[whiskers.Tool]): Either[McpError, Unit] =
      if (r.method != Protocol.Method.ToolsCall) Right(())
      else {
        val args      = r.params("arguments").flatMap(_.asObject).getOrElse(JsonObject.empty)
        val annotated =
          tool.toList.flatMap(t => McpHeaders.paramHeaders(t.inputSchema).toOption.toList.flatten)
        annotated.traverse_ { h =>
          (McpHeaders.argumentValue(args, h.path), header(h.headerName)) match {
            case (None, None)            => Right(())
            case (Some(_), None)         => Left(mismatch(s"missing ${h.headerName} header"))
            case (None, Some(_))         => Left(mismatch(s"${h.headerName} header has no matching argument"))
            case (Some(body), Some(raw)) =>
              McpHeaders.decode(raw).leftMap(mismatch).flatMap { v =>
                if (McpHeaders.sameValue(v, body)) Right(())
                else Left(mismatch(s"${h.headerName} does not match the argument"))
              }
          }
        }
      }

    (version *> method *> name) match {
      case Left(e)   => F.pure(Left(e))
      case Right(()) =>
        bodyName.filter(_ => r.method == Protocol.Method.ToolsCall).flatTraverse(server.tool).map(params)
    }
  }
}
