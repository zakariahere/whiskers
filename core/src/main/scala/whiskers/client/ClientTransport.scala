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

package whiskers.client

import cats.effect.Async
import cats.syntax.all._
import io.circe.syntax._
import whiskers._
import whiskers.JsonRpcMessage.{Notification, Request, Response}
import whiskers.server.McpServer

/**
 * Moves one request to a server and its response back. Cancelling the fiber that waits on [[request]] cancels
 * the request: stdio sends `notifications/cancelled`, HTTP closes the response stream.
 */
trait ClientTransport[F[_]] {

  /**
   * @param paramHeaders
   *   `Mcp-Param-*` headers for `tools/call` (HTTP only; other transports ignore them)
   * @param onNotification
   *   request-scoped notifications (progress) that arrive before the response
   */
  def request(
      request: Request,
      paramHeaders: List[(String, String)],
      onNotification: Notification => F[Unit]
  ): F[Response]

  /**
   * Sends a notification and returns once it is handed over. Only legacy (2025) servers need any
   * (`notifications/initialized`); cancellation goes through the transport's own mechanism.
   */
  def notify(notification: Notification, headers: List[(String, String)]): F[Unit]

  /**
   * Installs the handler for requests the server sends on its own. Servers on 2026-07-28 never do (they use
   * `input_required` results instead); legacy servers send `sampling/createMessage`, `elicitation/create`,
   * `roots/list` and `ping`, which [[McpClient]] answers with its [[InputHandler]].
   */
  def onServerRequest(handler: Request => F[Response]): F[Unit]

  /** True when the transport sends `Mcp-Param-*` headers, so the client must know tool schemas first. */
  def usesParamHeaders: Boolean = false
}

object ClientTransport {

  /**
   * A failure that says nothing about which protocol the server speaks, such as an authorization failure. The
   * era probe rethrows these instead of falling back to the 2025 handshake.
   */
  trait Fatal extends Throwable

  /**
   * Talks to a server in the same JVM. Every message still goes through JSON text, so this exercises the same
   * codecs as a real transport; it is what tests and in-process embedding should use.
   */
  def local[F[_]: Async](server: McpServer[F]): ClientTransport[F] = new ClientTransport[F] {
    def request(req: Request, paramHeaders: List[(String, String)], onNotification: Notification => F[Unit]) =
      for {
        wire <- Async[F].fromEither(roundTrip[Request](req))
        resp <- server.handle(
          wire,
          n => Async[F].fromEither(roundTrip[Notification](n)).flatMap(onNotification)
        )
        back <- Async[F].fromEither(roundTrip[Response](resp))
      } yield back

    // A 2026-07-28 server neither needs client notifications nor sends requests.
    def notify(notification: Notification, headers: List[(String, String)]): F[Unit] = Async[F].unit
    def onServerRequest(handler: Request => F[Response]): F[Unit]                    = Async[F].unit
  }

  /** The handler a transport starts with: answers every server request with "method not found". */
  def refuse[F[_]](implicit F: cats.Applicative[F]): Request => F[Response] =
    r => F.pure(JsonRpcMessage.Failure(Some(r.id), McpError.methodNotFound(r.method)))

  private def roundTrip[A <: JsonRpcMessage](
      m: A
  )(implicit ct: scala.reflect.ClassTag[A]): Either[McpException, A] =
    JsonRpcMessage.parse(JsonRpcMessage.render(m)).leftMap(McpException(_)).flatMap {
      case a: A  => Right(a)
      case other =>
        Left(
          McpException(
            McpError.internal(s"codec round trip changed the message kind: ${other.asJson.noSpaces}")
          )
        )
    }
}
