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

import cats.effect.{Deferred, IO, Ref}
import fs2.Stream
import io.circe.{Json, JsonObject}
import io.circe.syntax._
import munit.CatsEffectSuite
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import org.http4s.implicits._
import org.http4s.{HttpApp, MediaType, Response, ServerSentEvent, Status}
import org.typelevel.ci.CIString
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Success}
import whiskers.client.{InputHandler, McpClient}

/**
 * A 2025-06-18 Streamable HTTP server, shaped like the reference SDKs: sessions in `Mcp-Session-Id`, a 400
 * for anything without one, and server requests sent on the SSE stream of the POST they belong to.
 */
class LegacyHttpSuite extends CatsEffectSuite {

  private val endpoint = uri"http://localhost/mcp"
  private val Session  = "sess-1"

  final class Fake(seen: Ref[IO, List[String]], answer: Deferred[IO, Json]) {
    private def json(status: Status, m: JsonRpcMessage, session: Boolean = false): Response[IO] = {
      val r = Response[IO](status)
        .withEntity(JsonRpcMessage.render(m))
        .withContentType(`Content-Type`(MediaType.application.json))
      if (session) r.putHeaders("Mcp-Session-Id" -> Session) else r
    }

    val app: HttpApp[IO] = HttpApp[IO] { req =>
      val session = req.headers.get(CIString("Mcp-Session-Id")).map(_.head.value)
      val version = req.headers.get(CIString("MCP-Protocol-Version")).map(_.head.value)
      req.bodyText.compile.string.flatMap { body =>
        seen.update(_ :+ s"${session.getOrElse("-")} ${version.getOrElse("-")} $body") *> {
          JsonRpcMessage.parse(body) match {
            case Right(r: Request) if r.method == Protocol.Method.Initialize =>
              IO.pure(
                json(
                  Status.Ok,
                  Success(
                    r.id,
                    JsonObject(
                      "protocolVersion" -> "2025-06-18".asJson,
                      "capabilities"    -> Json.obj("tools" -> Json.obj()),
                      "serverInfo"      -> Json.obj("name" -> "legacy-http".asJson, "version" -> "1".asJson)
                    )
                  ),
                  session = true
                )
              )
            case Right(r: Request) if !session.contains(Session) =>
              IO.pure(
                json(
                  Status.BadRequest,
                  Failure(Some(r.id), McpError(-32000, "Bad Request: No valid session ID"))
                )
              )
            case Right(r: Request) if !version.contains("2025-06-18") =>
              IO.pure(json(Status.BadRequest, Failure(Some(r.id), McpError(-32000, "Bad protocol version"))))
            case Right(r: Request) if r.method == Protocol.Method.ToolsList =>
              IO.pure(
                json(
                  Status.Ok,
                  Success(r.id, JsonObject("tools" -> Json.arr(Tool("ask", "Asks", Tool.NoArguments).asJson)))
                )
              )
            case Right(r: Request) if r.method == Protocol.Method.ToolsCall =>
              // Ask the user on this call's own SSE stream, then wait for the answer POSTed back.
              val ask = Request(
                RequestId("q1"),
                Protocol.Method.ElicitationCreate,
                InputRequest.confirm("Ok?").params
              )
              val events = Stream.emit(ask: JsonRpcMessage) ++ Stream.eval(answer.get).map { a =>
                val action = a.hcursor.get[String]("action").getOrElse("?")
                Success(r.id, CallToolResult.text(s"user said $action").asJson.asObject.get): JsonRpcMessage
              }
              IO.pure(
                Response[IO](Status.Ok)
                  .withEntity(events.map(m => ServerSentEvent(data = Some(JsonRpcMessage.render(m)))))
              )
            case Right(Success(RequestId.Str("q1"), result)) if session.contains(Session) =>
              answer.complete(Json.fromJsonObject(result)).as(Response[IO](Status.Accepted))
            case Right(_: Notification) if session.contains(Session) => IO.pure(Response[IO](Status.Accepted))
            case _ => IO.pure(Response[IO](Status.BadRequest))
          }
        }
      }
    }
  }

  private def setup: IO[(McpClient[IO], Ref[IO, List[String]])] =
    for {
      seen   <- Ref.of[IO, List[String]](Nil)
      answer <- Deferred[IO, Json]
      fake = new Fake(seen, answer)
      client <- McpClient(
        HttpClientTransport(Client.fromHttpApp(fake.app), endpoint),
        Implementation("t", "1")
      )
    } yield (
      client.withInputHandler(
        InputHandler.elicitation[IO]()(_ => IO.pure(ElicitResult.Accept(JsonObject.empty): ElicitResult))
      ),
      seen
    )

  test("falls back to initialize, keeps the session, and pins the negotiated version") {
    setup.flatMap { case (client, seen) =>
      for {
        tools <- client.listTools
        era   <- client.protocolEra
        log   <- seen.get
      } yield {
        assertEquals(tools.map(_.name), List("ask"))
        assertEquals(era match { case McpClient.Era.Legacy(v, _) => v; case o => o.toString }, "2025-06-18")
        // probe (no session) -> initialize -> initialized (session) -> tools/list (session, legacy version)
        assert(log(0).startsWith("- 2026-07-28") && log(0).contains("server/discover"), log(0))
        assert(log(1).contains("\"initialize\""), log(1))
        assert(
          log(2).startsWith(s"$Session 2025-06-18") && log(2).contains("notifications/initialized"),
          log(2)
        )
        assert(log(3).startsWith(s"$Session 2025-06-18") && log(3).contains("tools/list"), log(3))
      }
    }
  }

  test("a server request on the SSE stream is answered with a POST, and the call completes") {
    setup.flatMap { case (client, seen) =>
      client.callTool("ask").flatMap { r =>
        seen.get.map { log =>
          assertEquals(r.text, "user said accept")
          assert(
            log.exists(l => l.startsWith(Session) && l.contains("\"id\":\"q1\"") && l.contains("result"))
          )
        }
      }
    }
  }
}
