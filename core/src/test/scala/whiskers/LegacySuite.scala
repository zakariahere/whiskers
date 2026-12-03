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

package whiskers

import cats.effect.std.Queue
import cats.effect.{Deferred, IO, Ref, Resource}
import cats.syntax.all._
import fs2.Stream
import io.circe.{Json, JsonObject}
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Success}
import whiskers.client.{InputHandler, McpClient}
import whiskers.stdio.{StdioClient, StdioServer}

import scala.concurrent.duration._

/** A whiskers client against `initialize`-era (2025) servers. */
class LegacySuite extends CatsEffectSuite {

  /**
   * A 2025-06-18 server over stdio, as the reference SDKs behave: it refuses (or ignores) anything before
   * `initialize`, needs `notifications/initialized`, and asks for input with its own `elicitation/create`.
   */
  final class FakeLegacyServer(answerBeforeInit: Boolean, out: String => IO[Unit]) {
    val initializeCalls: Ref[IO, Int]                           = Ref.unsafe(0)
    private val initialized: Ref[IO, Boolean]                   = Ref.unsafe(false)
    private val asked: Ref[IO, Map[String, Deferred[IO, Json]]] = Ref.unsafe(Map.empty)

    private def send(m: JsonRpcMessage): IO[Unit] = out(JsonRpcMessage.render(m))

    def serve(in: Stream[IO, String]): IO[Unit] =
      in.evalMap(line => handle(line).start.void).compile.drain

    private def handle(line: String): IO[Unit] =
      JsonRpcMessage.parse(line) match {
        case Right(r: Request)                                   => request(r)
        case Right(Notification(Protocol.Method.Initialized, _)) => initialized.set(true)
        case Right(Success(RequestId.Str(id), result))           =>
          asked.get.flatMap(_.get(id).traverse_(_.complete(Json.fromJsonObject(result))))
        case _ => IO.unit
      }

    private def request(r: Request): IO[Unit] =
      r.method match {
        case Protocol.Method.Initialize =>
          initializeCalls.update(_ + 1) *> send(
            Success(
              r.id,
              JsonObject(
                "protocolVersion" -> "2025-06-18".asJson,
                "capabilities"    -> Json.obj("tools" -> Json.obj("listChanged" -> true.asJson)),
                "serverInfo"      -> Json.obj("name" -> "legacy".asJson, "version" -> "0.9".asJson),
                "instructions"    -> "An old server.".asJson
              )
            )
          )
        case _ =>
          initialized.get.flatMap {
            case false if answerBeforeInit =>
              send(Failure(Some(r.id), McpError(-32600, "Server not initialized")))
            case false => IO.unit // some servers simply never answer
            case true
                if r.params("_meta").flatMap(_.asObject).exists(_.contains(Protocol.Meta.ProtocolVersion)) =>
              send(Failure(Some(r.id), McpError(-32602, "unexpected modern _meta")))
            case true => afterInit(r)
          }
      }

    private def afterInit(r: Request): IO[Unit] =
      r.method match {
        case Protocol.Method.ToolsList =>
          send(
            Success(
              r.id,
              JsonObject(
                "tools" -> Json.arr(Tool("ask", "Asks the user their name", Tool.NoArguments).asJson)
              )
            )
          )
        case Protocol.Method.ToolsCall =>
          // The 2025 way to ask for input: a request from server to client, in the middle of the call.
          for {
            answer <- Deferred[IO, Json]
            _      <- asked.update(_ + ("q1" -> answer))
            _      <- send(
              Request(
                RequestId("q1"),
                Protocol.Method.ElicitationCreate,
                InputRequest.confirm("Name?").params
              )
            )
            a <- answer.get
            action = a.hcursor.get[String]("action").getOrElse("?")
            _ <- send(Success(r.id, CallToolResult.text(s"user said $action").asJson.asObject.get))
          } yield ()
        case other => send(Failure(Some(r.id), McpError.methodNotFound(other)))
      }
  }

  private val accept =
    InputHandler.elicitation[IO]()(_ => IO.pure(ElicitResult.Accept(JsonObject.empty): ElicitResult))

  private def legacy(answerBeforeInit: Boolean): Resource[IO, (McpClient[IO], FakeLegacyServer)] =
    for {
      toServer <- Resource.eval(Queue.unbounded[IO, Option[String]])
      toClient <- Resource.eval(Queue.unbounded[IO, Option[String]])
      fake = new FakeLegacyServer(answerBeforeInit, l => toClient.offer(Some(l)))
      _         <- fake.serve(Stream.fromQueueNoneTerminated(toServer)).background
      transport <- StdioClient
        .fromStreams[IO](Stream.fromQueueNoneTerminated(toClient), l => toServer.offer(Some(l)))
      client <- Resource.eval(McpClient(transport, Implementation("legacy-test", "1")))
    } yield (client.withEraProbeTimeout(300.millis).withInputHandler(accept), fake)

  test("a server that refuses server/discover is legacy: initialize once, then the usual API") {
    legacy(answerBeforeInit = true).use { case (client, fake) =>
      for {
        tools <- client.listTools
        era   <- client.protocolEra
        d     <- client.discover
        n     <- fake.initializeCalls.get
      } yield {
        assertEquals(tools.map(_.name), List("ask"))
        assertEquals(
          era match { case McpClient.Era.Legacy(v, _) => v; case other => other.toString },
          "2025-06-18"
        )
        assertEquals(d.supportedVersions, List("2025-06-18"))
        assertEquals(d.serverInfo.map(_.name), Some("legacy"))
        assertEquals(d.instructions, Some("An old server."))
        assert(d.capabilities.tools.isDefined)
        assertEquals(n, 1)
      }
    }
  }

  test("a server that never answers server/discover is legacy after the probe timeout") {
    legacy(answerBeforeInit = false).use { case (client, _) =>
      client.protocolEra.map {
        case McpClient.Era.Legacy(v, _) => assertEquals(v, "2025-06-18")
        case other                      => fail(s"expected legacy, got $other")
      }
    }
  }

  test("a legacy server's own elicitation/create is answered by the InputHandler") {
    legacy(answerBeforeInit = true).use { case (client, _) =>
      client.callTool("ask").map(r => assertEquals(r.text, "user said accept"))
    }
  }

  test("the era is probed once, however many requests race for it") {
    legacy(answerBeforeInit = true)
      .use { case (client, fake) =>
        (1 to 10).toList.parTraverse_(_ => client.listTools) *> fake.initializeCalls.get
      }
      .assertEquals(1)
  }

  test("subscriptions/listen against a legacy server fails clearly") {
    legacy(answerBeforeInit = true).use { case (client, _) =>
      client.listen(SubscriptionFilter.everything()).use_.attempt.map {
        case Left(McpException(e)) => assertEquals(e.code, McpError.MethodNotFound)
        case other                 => fail(s"expected -32601, got $other")
      }
    }
  }

  test("a modern server is detected as modern and never sees initialize") {
    Deferred[IO, Unit]
      .flatMap { c =>
        val server = Fixtures.server(c)
        val pipes  = for {
          toServer <- Resource.eval(Queue.unbounded[IO, Option[String]])
          toClient <- Resource.eval(Queue.unbounded[IO, Option[String]])
          seen     <- Resource.eval(Ref.of[IO, List[String]](Nil))
          _        <- StdioServer
            .serve(
              server,
              Stream.fromQueueNoneTerminated(toServer).evalTap(l => seen.update(_ :+ l)),
              l => toClient.offer(Some(l))
            )
            .background
          t <- StdioClient.fromStreams[IO](
            Stream.fromQueueNoneTerminated(toClient),
            l => toServer.offer(Some(l))
          )
          client <- Resource.eval(McpClient(t, Implementation("modern-test", "1")))
        } yield (client, seen)
        pipes.use { case (client, seen) =>
          (client.listTools *> client.protocolEra, seen.get).tupled
        }
      }
      .map { case (era, lines) =>
        assertEquals(era, McpClient.Era.Modern)
        assert(!lines.exists(_.contains("\"initialize\"")))
        assert(lines.head.contains("server/discover"))
      }
  }
}
