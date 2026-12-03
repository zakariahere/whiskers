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

package whiskers.stdio

import cats.effect.std.{Mutex, Supervisor}
import cats.effect.{Async, Deferred, Ref, Resource}
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.{text, Stream}
import io.circe.JsonObject
import io.circe.syntax._
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Response, Success}
import whiskers.client.ClientTransport

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

/** The client side of stdio: launch a server process, or talk over any pair of line streams. */
object StdioClient {

  /**
   * Launches `command args...` and speaks MCP over its stdin/stdout. The server's stderr is passed through.
   * Releasing the resource closes the server's stdin (its shutdown signal), waits briefly, then kills it.
   */
  def process[F[_]](command: String, args: List[String] = Nil)(implicit
      F: Async[F]
  ): Resource[F, ClientTransport[F]] =
    Resource
      .make(
        F.blocking(
          new ProcessBuilder((command :: args).asJava).redirectError(ProcessBuilder.Redirect.INHERIT).start()
        )
      ) { p =>
        F.blocking {
          p.getOutputStream.close()
          if (!p.waitFor(3, TimeUnit.SECONDS)) { p.destroyForcibly(); () }
        }
      }
      .flatMap { p =>
        val in = fs2.io
          .readInputStream(F.delay(p.getInputStream), 8192, closeAfterUse = false)
          .through(text.utf8.decode)
          .through(text.lines)
        val stdin = p.getOutputStream
        val out   = (line: String) =>
          F.blocking {
            stdin.write((line + "\n").getBytes(UTF_8))
            stdin.flush()
          }
        fromStreams(in, out)
      }

  /** A transport over a line channel. Lines from `in` are read on a background fiber. */
  def fromStreams[F[_]](in: Stream[F, String], out: String => F[Unit])(implicit
      F: Async[F]
  ): Resource[F, ClientTransport[F]] = {
    type Pending = Map[RequestId, (Deferred[F, Either[Throwable, Response]], Notification => F[Unit])]

    for {
      pending    <- Resource.eval(Ref.of[F, Pending](Map.empty))
      lock       <- Resource.eval(Mutex[F])
      supervisor <- Supervisor[F](await = false)
      handler    <- Resource.eval(Ref.of[F, Request => F[Response]](ClientTransport.refuse[F]))
      write  = (m: JsonRpcMessage) => lock.lock.surround(out(JsonRpcMessage.render(m)))
      closed = McpException(McpError.internal("the server closed the connection"))
      ended  = McpException(McpError.internal("the server ended the subscription"))
      reader = in
        .filter(_.trim.nonEmpty)
        .evalMap { line =>
          JsonRpcMessage.parse(line) match {
            case Right(r @ Success(id, _))                              => complete(pending, id, r)
            case Right(r @ Failure(Some(id), _))                        => complete(pending, id, r)
            case Right(Notification(Protocol.Method.Cancelled, params)) =>
              // On stdio a server sends this only to end a subscriptions/listen stream it opened.
              params.flatMap(_("requestId")).flatMap(_.as[RequestId].toOption).traverse_ { id =>
                pending.modify(m => (m - id, m.get(id))).flatMap(_.traverse_(_._1.complete(Left(ended)).void))
              }
            case Right(n: Notification) =>
              // One channel for everything: progress carries the request id as its token (that is what
              // McpClient sends), and listen notifications carry their subscription id in `_meta`.
              val target = n.params
                .flatMap(_(Protocol.Meta.ProgressToken))
                .flatMap(_.as[RequestId].toOption)
                .orElse(ChangeEvent.subscriptionOf(n))
              target.fold(F.unit)(id => pending.get.flatMap(_.get(id).traverse_(_._2(n))))
            case Right(r: Request) =>
              // Only legacy (2025) servers send requests; answer each on its own fiber so a slow user or
              // model does not stall the channel.
              supervisor
                .supervise(
                  handler.get.flatMap(_(r)).flatMap(resp => write(resp)).handleErrorWith(_ => F.unit)
                )
                .void
            case _ => F.unit // unparseable lines are dropped
          }
        }
        .onFinalize(
          pending.getAndSet(Map.empty).flatMap(_.values.toList.traverse_(_._1.complete(Left(closed)).void))
        )
      _ <- reader.compile.drain.background
    } yield new ClientTransport[F] {
      def request(
          req: Request,
          paramHeaders: List[(String, String)],
          onNotification: Notification => F[Unit]
      ) =
        Deferred[F, Either[Throwable, Response]].flatMap { done =>
          val cancelled =
            Notification(Protocol.Method.Cancelled, Some(JsonObject("requestId" -> req.id.asJson)))
          (pending.update(_ + (req.id -> (done -> onNotification))) *> write(req) *> done.get.rethrow)
            .onCancel(pending.update(_ - req.id) *> write(cancelled).attempt.void)
        }

      def notify(notification: Notification, headers: List[(String, String)]): F[Unit] = write(notification)

      def onServerRequest(h: Request => F[Response]): F[Unit] = handler.set(h)
    }
  }

  private def complete[F[_]: Async](
      pending: Ref[F, Map[RequestId, (Deferred[F, Either[Throwable, Response]], Notification => F[Unit])]],
      id: RequestId,
      r: Response
  ): F[Unit] =
    pending.modify(m => (m - id, m.get(id))).flatMap(_.traverse_(_._1.complete(Right(r)).void))
}
