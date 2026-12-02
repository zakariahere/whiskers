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
import cats.effect.{Async, Deferred, Fiber, Ref, Sync}
import cats.effect.syntax.all._
import cats.syntax.all._
import fs2.{text, Stream}
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Response}
import whiskers.server.McpServer

import java.nio.charset.StandardCharsets.UTF_8

/**
 * Serves an [[whiskers.server.McpServer]] over newline-delimited JSON-RPC: the stdio transport. Each request
 * runs on its own fiber, so a slow tool does not block the others, and `notifications/cancelled` cancels it.
 *
 * Nothing but protocol messages may reach stdout: log to stderr.
 */
object StdioServer {

  /** Reads stdin, writes stdout, and returns when stdin closes (the client's shutdown signal). */
  def run[F[_]: Async](server: McpServer[F]): F[Unit] =
    serve(server, fs2.io.stdinUtf8[F](8192).through(text.lines), stdoutLine[F])

  /** The same loop over any line channel: a socket, a pipe, a test harness. */
  def serve[F[_]](server: McpServer[F], in: Stream[F, String], out: String => F[Unit])(implicit
      F: Async[F]
  ): F[Unit] =
    (Supervisor[F](await = true), cats.effect.Resource.eval(Mutex[F])).tupled.use { case (supervisor, lock) =>
      Ref.of[F, Map[RequestId, Fiber[F, Throwable, Unit]]](Map.empty).flatMap { inflight =>
        def write(m: JsonRpcMessage): F[Unit] = lock.lock.surround(out(JsonRpcMessage.render(m)))

        def start(req: Request): F[Unit] =
          for {
            gate <- Deferred[F, Unit]
            work = server
              .handle(req, n => write(n))
              .flatMap(resp => write(resp))
              .guarantee(inflight.update(_ - req.id))
            fiber <- supervisor.supervise(gate.get *> work)
            _     <- inflight.update(_ + (req.id -> fiber))
            _     <- gate.complete(())
          } yield ()

        def cancel(params: Option[io.circe.JsonObject]): F[Unit] =
          params.flatMap(_("requestId")).flatMap(_.as[RequestId].toOption).traverse_ { id =>
            inflight.get.flatMap(_.get(id).traverse_(_.cancel))
          }

        in.filter(_.trim.nonEmpty)
          .evalMap { line =>
            JsonRpcMessage.parse(line) match {
              case Right(req: Request)                                    => start(req)
              case Right(Notification(Protocol.Method.Cancelled, params)) => cancel(params)
              case Right(_: Notification) => F.unit // nothing else is defined client-to-server
              case Right(_: Response)     => F.unit // clients must not send responses; ignore
              case Left(err)              => write(Failure(idOf(line), err))
            }
          }
          .compile
          .drain
      }
    }

  /** Best effort: report a parse error against the request id if the line has one. */
  private def idOf(line: String): Option[RequestId] =
    io.circe.parser
      .parse(line)
      .toOption
      .flatMap(_.hcursor.downField("id").focus)
      .flatMap(_.as[RequestId].toOption)

  private def stdoutLine[F[_]](line: String)(implicit F: Sync[F]): F[Unit] =
    F.blocking {
      System.out.write((line + "\n").getBytes(UTF_8))
      System.out.flush()
    }
}
