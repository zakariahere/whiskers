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
import cats.syntax.all._
import org.http4s.{Header, Headers, MediaType, Method, ServerSentEvent, Uri}
import org.http4s.{Request => HttpRequest}
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import whiskers.{JsonRpcMessage, McpError, McpException, McpHeaders, Protocol}
import whiskers.JsonRpcMessage.{Notification, Request}
import whiskers.client.ClientTransport

/**
 * The client side of Streamable HTTP. Every request is its own POST carrying the mirrored headers; the answer
 * is read as JSON or as an SSE stream, whichever the server chose. Cancelling the call closes the connection,
 * which the server treats as cancellation.
 *
 * `headers` are added to every request: put your `Authorization` header here.
 */
object HttpClientTransport {

  def apply[F[_]](client: Client[F], endpoint: Uri, headers: Headers = Headers.empty)(implicit
      F: Async[F]
  ): ClientTransport[F] =
    new ClientTransport[F] {
      override val usesParamHeaders: Boolean = true

      def request(
          r: Request,
          paramHeaders: List[(String, String)],
          onNotification: Notification => F[Unit]
      ) = {
        val version =
          r.params("_meta").flatMap(_.asObject).flatMap(_(Protocol.Meta.ProtocolVersion)).flatMap(_.asString)
        val name = r.method match {
          case Protocol.Method.ResourcesRead          => r.params("uri").flatMap(_.asString)
          case m if Protocol.NamedMethods.contains(m) => r.params("name").flatMap(_.asString)
          case _                                      => None
        }
        val mcpHeaders: List[Header.ToRaw] =
          List[Header.ToRaw](
            "Accept"                        -> "application/json, text/event-stream",
            Protocol.Header.ProtocolVersion -> version.getOrElse(Protocol.Version),
            Protocol.Header.Method          -> r.method
          ) ++ name.map(n => (Protocol.Header.Name -> McpHeaders.encode(n)): Header.ToRaw).toList ++
            paramHeaders.map(h => h: Header.ToRaw)

        val req = HttpRequest[F](Method.POST, endpoint)
          .withEntity(JsonRpcMessage.render(r))
          .withContentType(`Content-Type`(MediaType.application.json))
          .putHeaders(mcpHeaders: _*)
          .putHeaders(headers)

        client.run(req).use { resp =>
          val isSse = resp.contentType.exists(_.mediaType == MediaType.`text/event-stream`)
          if (isSse)
            resp.body
              .through(ServerSentEvent.decoder[F])
              .collect { case ServerSentEvent(Some(data), _, _, _, _) => data }
              .evalMap(data => F.fromEither(JsonRpcMessage.parse(data).leftMap(McpException(_))))
              .evalTap {
                case n: Notification => onNotification(n)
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
                case _                                 =>
                  F.raiseError[JsonRpcMessage.Response](
                    McpException(
                      McpError.internal(s"HTTP ${resp.status.code} from MCP endpoint: ${body.take(200)}")
                    )
                  )
              }
            }
        }
      }
    }
}
