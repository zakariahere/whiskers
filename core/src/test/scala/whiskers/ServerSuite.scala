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

import cats.effect.{Deferred, IO, Ref}
import io.circe.JsonObject
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.{ClientTransport, InputHandler, McpClient}
import whiskers.server.{McpServer, RequestState}

class ServerSuite extends CatsEffectSuite {

  private val info = Implementation("test-client", "0.0.1")

  private def setup(state: RequestState = RequestState.unsigned): IO[(McpServer[IO], McpClient[IO])] =
    Deferred[IO, Unit].flatMap { c =>
      val server = Fixtures.server(c, state)
      McpClient(ClientTransport.local(server), info).map(server -> _)
    }

  private def errorCode(io: IO[?]): IO[Int] =
    io.attempt.map {
      case Left(McpException(e)) => e.code
      case other                 => fail(s"expected an McpException, got $other")
    }

  /** Sends a hand-built request, bypassing the client's `_meta`. */
  private def raw(server: McpServer[IO], method: String, params: JsonObject): IO[JsonRpcMessage.Response] =
    server.handle(JsonRpcMessage.Request(RequestId(99L), method, params), _ => IO.unit)

  test("server/discover replaces initialize") {
    setup().flatMap(_._2.discover).map { d =>
      assertEquals(d.supportedVersions, List("2026-07-28"))
      assert(
        d.capabilities.tools.isDefined && d.capabilities.resources.isDefined && d.capabilities.prompts.isDefined
      )
      assertEquals(d.instructions, Some("Test server."))
      assertEquals(d.serverInfo.map(_.name), Some("fixture"))
      assertEquals(d.cache, CachePolicy.publicFor(60000))
    }
  }

  test("tools/list is in registration order and carries cache hints") {
    setup()
      .flatMap(_._2.listTools)
      .map(ts =>
        assertEquals(ts.map(_.name), List("add", "boom", "transfer", "progressive", "slow", "query", "café"))
      )
  }

  test("tools/call with decoded arguments") {
    setup()
      .flatMap(_._2.callTool("add", JsonObject("a" -> 2.asJson, "b" -> 40.asJson)))
      .map(r => assertEquals(r.text, "42"))
  }

  test("bad arguments and thrown exceptions are tool errors, not protocol errors") {
    setup().flatMap { case (_, client) =>
      for {
        bad  <- client.callTool("add", JsonObject("a" -> "two".asJson))
        boom <- client.callTool("boom")
      } yield {
        assert(bad.isError)
        assert(boom.isError)
        assertEquals(boom.text, "kaboom")
      }
    }
  }

  test("an unknown tool is invalid params (-32602)") {
    setup().flatMap(s => errorCode(s._2.callTool("nope"))).assertEquals(McpError.InvalidParams)
  }

  test("MRTR: two elicitations in a row, earlier answers carried in requestState") {
    setup().flatMap { case (_, client) =>
      Ref.of[IO, List[String]](Nil).flatMap { asked =>
        val handler = InputHandler.elicitation[IO]() { req =>
          val msg = req.params("message").flatMap(_.asString).getOrElse("")
          asked.update(_ :+ msg).as(ElicitResult.Accept(JsonObject("confirm" -> true.asJson)))
        }
        client.withInputHandler(handler).callTool("transfer").flatMap { r =>
          asked.get.map { qs =>
            assertEquals(r.text, "first=true second=true")
            assertEquals(qs, List("Really?", "Really really?"))
          }
        }
      }
    }
  }

  test("MRTR: one round at a time, by hand") {
    setup().flatMap { case (_, client) =>
      val yes = (ElicitResult.Accept(JsonObject("confirm" -> true.asJson)): ElicitResult).asJson
      for {
        r1 <- client
          .withCapabilities(ClientCapabilities.empty.withElicitation())
          .callToolOnce("transfer", JsonObject.empty, InputAnswers.none)
        ir1 = r1.fold(identity, _ => fail("expected input_required"))
        r2 <- client
          .withCapabilities(ClientCapabilities.empty.withElicitation())
          .callToolOnce("transfer", JsonObject.empty, InputAnswers(Vector("first" -> yes), ir1.requestState))
        ir2 = r2.fold(identity, _ => fail("expected a second input_required"))
      } yield {
        assertEquals(ir1.inputRequests.map(_._1), Vector("first"))
        assertEquals(ir2.inputRequests.map(_._1), Vector("second"))
        assert(ir2.requestState.isDefined)
      }
    }
  }

  test("MRTR without the elicitation capability is -32021") {
    setup()
      .flatMap(s => errorCode(s._2.callTool("transfer")))
      .assertEquals(McpError.MissingRequiredClientCapability)
  }

  test("signed requestState: forged or moved state is rejected") {
    val state = RequestState.signed(Array.fill(32)(7.toByte))
    setup(state).flatMap { case (_, client) =>
      val c = client.withCapabilities(ClientCapabilities.empty.withElicitation())
      for {
        r1 <- c.callToolOnce("transfer", JsonObject.empty, InputAnswers.none)
        st = r1.fold(_.requestState.get, _ => fail("expected input_required"))
        forged <- errorCode(
          c.callToolOnce("transfer", JsonObject.empty, InputAnswers(Vector.empty, Some(st.reverse)))
        )
        // State minted for tools/call:transfer cannot be replayed against another tool.
        moved <- errorCode(
          c.callToolOnce(
            "add",
            JsonObject("a" -> 1.asJson, "b" -> 1.asJson),
            InputAnswers(Vector.empty, Some(st))
          )
        )
      } yield {
        assertEquals(forged, McpError.InvalidParams)
        assertEquals(moved, McpError.InvalidParams)
      }
    }
  }

  test("progress notifications reach the client") {
    setup().flatMap { case (_, client) =>
      Ref.of[IO, List[Double]](Nil).flatMap { seen =>
        client
          .withNotificationHandler(n =>
            seen.update(_ ++ n.params.flatMap(_("progress")).flatMap(_.asNumber).map(_.toDouble))
          )
          .callTool("progressive")
          .flatMap(r => seen.get.map(ps => (r.text, ps)))
          .assertEquals(("done", List(1.0, 2.0)))
      }
    }
  }

  test("protocol checks: version, _meta, legacy initialize") {
    setup().flatMap { case (server, _) =>
      val oldMeta = JsonObject(
        "_meta" -> RequestMeta("2025-11-25", ClientCapabilities.empty).asJson
      )
      for {
        old  <- raw(server, "tools/list", oldMeta)
        none <- raw(server, "tools/list", JsonObject.empty)
        init <- raw(server, "initialize", JsonObject.empty)
        disc <- raw(server, "server/discover", JsonObject.empty) // a bare probe is answered
      } yield {
        def code(r: JsonRpcMessage.Response) = r match {
          case JsonRpcMessage.Failure(_, e) => e.code
          case _                            => 0
        }
        assertEquals(code(old), McpError.UnsupportedProtocolVersion)
        assertEquals(code(none), McpError.InvalidParams)
        assertEquals(code(init), McpError.MethodNotFound)
        assertEquals(code(disc), 0)
      }
    }
  }

  test("resources: fixed, templated, not found") {
    setup().flatMap { case (_, client) =>
      for {
        list  <- client.listResources
        index <- client.readResource("notes://index")
        note  <- client.readResource("notes://42")
        miss  <- errorCode(client.readResource("other://x"))
      } yield {
        assertEquals(list.map(_.uri), List("notes://index"))
        assertEquals(index, List(ResourceContents.Text("notes://index", "1, 2", Some("text/plain"))))
        assertEquals(note.collect { case ResourceContents.Text(_, t, _, _) => t }, List("note 42"))
        assertEquals(miss, McpError.InvalidParams)
      }
    }
  }

  test("prompts: required arguments are enforced") {
    setup().flatMap { case (_, client) =>
      for {
        ok      <- client.getPrompt("greet", Map("name" -> "Zak"))
        missing <- errorCode(client.getPrompt("greet"))
      } yield {
        assertEquals(ok.messages, List(PromptMessage.user("Say hi to Zak")))
        assertEquals(missing, McpError.InvalidParams)
      }
    }
  }

  test("a server without prompts does not answer prompts/list (-32601)") {
    val bare = McpServer.builder[IO](Implementation("bare", "1")).build
    McpClient(ClientTransport.local(bare), info)
      .flatMap(c => errorCode(c.listPrompts))
      .assertEquals(McpError.MethodNotFound)
  }
}
