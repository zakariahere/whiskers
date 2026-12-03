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

import cats.effect.Async
import cats.effect.syntax.all._
import cats.syntax.all._
import org.http4s.{Header, Headers, MediaType, Method, ServerSentEvent, Status, Uri}
import org.http4s.{Request => HttpRequest, Response => HttpResponse}
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import org.typelevel.ci.CIString
import whiskers.{JsonRpcMessage, McpError, McpException, McpHeaders, Protocol}
import whiskers.JsonRpcMessage.{Notification, Request, Response}
import whiskers.client.ClientTransport

import java.util.concurrent.atomic.AtomicReference

/**
 * The client side of Streamable HTTP. Every request is its own POST carrying the mirrored headers; the answer
 * is read as JSON or as an SSE stream, whichever the server chose. Cancelling the call closes the connection,
 * which the server treats as cancellation.
 *
 * `headers` are added to every request: put your `Authorization` header here.
 *
 * For legacy (2025) servers it also keeps the `Mcp-Session-Id` the server assigns, and answers the requests
 * such a server sends on an SSE stream by POSTing the response back.
 */
object HttpClientTransport {

  /** Header of the legacy (2025-03-26 to 2025-11-25) session; unused by 2026-07-28 servers. */
  val SessionHeader: String = "Mcp-Session-Id"

  def apply[F[_]](client: Client[F], endpoint: Uri, headers: Headers = Headers.empty)(implicit
      F: Async[F]
  ): ClientTransport[F] =
    new ClientTransport[F] {
      override val usesParamHeaders: Boolean = true

      private val session = new AtomicReference[Option[String]](None)
      private val handler = new AtomicReference[Request => F[Response]](ClientTransport.refuse[F])

      def notify(n: Notification, extra: List[(String, String)]): F[Unit] = {
        val (versionOverride, others) =
          extra.partition(_._1.equalsIgnoreCase(Protocol.Header.ProtocolVersion))
        val version = versionOverride.headOption.map(_._2).getOrElse(Protocol.Version)
        client.run(post(n, None, version, others)).use(resp => remember(resp))
      }

      def onServerRequest(h: Request => F[Response]): F[Unit] = F.delay(handler.set(h))

      def request(
          r: Request,
          paramHeaders: List[(String, String)],
          onNotification: Notification => F[Unit]
      ) = {
        val bodyVersion =
          r.params("_meta").flatMap(_.asObject).flatMap(_(Protocol.Meta.ProtocolVersion)).flatMap(_.asString)
        // A legacy session pins its negotiated version through this header instead of `_meta`.
        val (versionOverride, others) =
          paramHeaders.partition(_._1.equalsIgnoreCase(Protocol.Header.ProtocolVersion))
        val version = versionOverride.headOption.map(_._2).orElse(bodyVersion).getOrElse(Protocol.Version)

        client.run(post(r, Some(r), version, others)).use { resp =>
          remember(resp) *> {
            val isSse = resp.contentType.exists(_.mediaType == MediaType.`text/event-stream`)
            if (isSse)
              resp.body
                .through(ServerSentEvent.decoder[F])
                .collect { case ServerSentEvent(Some(data), _, _, _, _) => data }
                .evalMap(data => F.fromEither(JsonRpcMessage.parse(data).leftMap(McpException(_))))
                .evalTap {
                  case n: Notification => onNotification(n)
                  case q: Request      => answer(q, version).start.void // legacy: never block the stream
                  case _               => F.unit
                }
                .collectFirst { case answer: JsonRpcMessage.Response => answer }
                .compile
                .last
                .flatMap(
                  _.liftTo[F](McpException(McpError.internal("the SSE stream ended without a response")))
                )
            else
              resp.bodyText.compile.string.flatMap { body =>
                JsonRpcMessage.parse(body) match {
                  case Right(m: JsonRpcMessage.Response) => F.pure(m)
                  case _ => F.raiseError[JsonRpcMessage.Response](HttpStatusException(resp.status, body))
                }
              }
          }
        }
      }

      /** Answers a request a legacy server sent, by POSTing the response. */
      private def answer(q: Request, version: String): F[Unit] =
        F.delay(handler.get)
          .flatMap(_(q))
          .flatMap(resp => client.run(post(resp, None, version, Nil)).use(_ => F.unit))
          .handleError(_ => ())

      private def remember(resp: HttpResponse[F]): F[Unit] =
        resp.headers
          .get(CIString(SessionHeader))
          .map(_.head.value)
          .traverse_(id => F.delay(session.set(Some(id))))

      private def post(
          m: JsonRpcMessage,
          request: Option[Request],
          version: String,
          extra: List[(String, String)]
      ): HttpRequest[F] = {
        val method                         = request.map(_.method)
        val name                           = request.flatMap(r => Protocol.nameOf(r.method, r.params))
        val mcpHeaders: List[Header.ToRaw] =
          List[Header.ToRaw](
            "Accept"                        -> "application/json, text/event-stream",
            Protocol.Header.ProtocolVersion -> version
          ) ++ (method
            .orElse(m match {
              case n: Notification => Some(n.method)
              case _               => None
            })
            .map(v => (Protocol.Header.Method -> v): Header.ToRaw))
            .toList ++
            name.map(n => (Protocol.Header.Name -> McpHeaders.encode(n)): Header.ToRaw).toList ++
            session.get.map(id => (SessionHeader -> id): Header.ToRaw).toList ++
            extra.map(h => h: Header.ToRaw)

        HttpRequest[F](Method.POST, endpoint)
          .withEntity(JsonRpcMessage.render(m))
          .withContentType(`Content-Type`(MediaType.application.json))
          .putHeaders(mcpHeaders: _*)
          .putHeaders(headers)
      }
    }
}

/**
 * The endpoint answered with something that is not a JSON-RPC response: a proxy error page, a 404, a legacy
 * server's plain-text refusal. A client probing a server's era treats it as "not a 2026-07-28 server".
 */
final case class HttpStatusException(status: Status, body: String)
    extends RuntimeException(s"HTTP ${status.code} from MCP endpoint: ${body.take(200)}")
