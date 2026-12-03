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

import cats.effect.{Deferred, IO}
import io.circe.parser.parse
import io.circe.{Decoder, JsonObject}
import whiskers.server._

object Fixtures {

  def schema(s: String): JsonObject = parse(s).toOption.flatMap(_.asObject).get

  final case class AddArgs(a: Int, b: Int)
  object AddArgs {
    implicit val decoder: Decoder[AddArgs] = Decoder.forProduct2("a", "b")(AddArgs.apply)
  }

  val addTool: Tool = Tool(
    "add",
    "Adds two integers",
    schema(
      """{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}},"required":["a","b"]}"""
    )
  )

  /** A server exercising every feature the tests touch. `cancelled` completes when `slow` is cancelled. */
  def server(cancelled: Deferred[IO, Unit], state: RequestState = RequestState.unsigned): McpServer[IO] =
    McpServer
      .builder[IO](Implementation("fixture", "1.0.0"))
      .withInstructions("Test server.")
      .withRequestState(state)
      .withListCache(CachePolicy.publicFor(60000))
      .withTool(
        ServerTool.simple[IO, AddArgs](addTool)(a => IO.pure(CallToolResult.text((a.a + a.b).toString)))
      )
      .tool(Tool("boom", "Always throws", Tool.NoArguments)) { (_, _) =>
        IO.raiseError(new RuntimeException("kaboom"))
      }
      // Two questions in a row: the second round must still know the first answer (carried in requestState).
      .tool(Tool("transfer", "Moves money after two confirmations", Tool.NoArguments)) { (_, ctx) =>
        ctx.confirm("first", "Really?") { ok1 =>
          ctx.confirm("second", "Really really?") { ok2 =>
            IO.pure(Reply.complete(CallToolResult.text(s"first=$ok1 second=$ok2")))
          }
        }
      }
      .tool(Tool("progressive", "Reports progress", Tool.NoArguments)) { (_, ctx) =>
        ctx.progress(1, Some(2), Some("halfway")) *> ctx.progress(2, Some(2)) *>
          IO.pure(Reply.complete(CallToolResult.text("done")))
      }
      .tool(Tool("slow", "Never finishes", Tool.NoArguments)) { (_, _) =>
        IO.never[Reply[CallToolResult]].onCancel(cancelled.complete(()).void)
      }
      .tool(
        Tool(
          "query",
          "Routes on region",
          schema(
            """{"type":"object","properties":{"region":{"type":"string","x-mcp-header":"Region"},"sql":{"type":"string"}},"required":["region","sql"]}"""
          )
        )
      )((args, _) =>
        IO.pure(
          Reply.complete(CallToolResult.text(s"ran in ${args("region").flatMap(_.asString).getOrElse("?")}"))
        )
      )
      .tool(Tool("café", "A non-ASCII name", Tool.NoArguments))((_, _) =>
        IO.pure(Reply.complete(CallToolResult.text("☕")))
      )
      .withResource(
        ServerResource.text[IO](Resource("notes://index", "index").withMimeType("text/plain"))(
          IO.pure("1, 2")
        )
      )
      .withResourceTemplate(ServerResourceTemplate[IO](ResourceTemplate("notes://{id}", "note")) {
        (uri, vars, _) =>
          IO.pure(Reply.complete(List(ResourceContents.text(uri, s"note ${vars("id")}"))))
      })
      .withPrompt(
        ServerPrompt.simple[IO](Prompt("greet").withArgument(PromptArgument("name", required = true))) { args =>
          IO.pure(GetPromptResult(List(PromptMessage.user(s"Say hi to ${args("name")}"))))
        }
      )
      .build

  /** A small server with a notifier, for `subscriptions/listen` over each transport. */
  def liveServer(notifier: ServerNotifier[IO]): McpServer[IO] =
    McpServer
      .builder[IO](Implementation("live-fixture", "1.0.0"))
      .withNotifier(notifier)
      .withTool(
        ServerTool.simple[IO, AddArgs](addTool)(a => IO.pure(CallToolResult.text((a.a + a.b).toString)))
      )
      .withResourceTemplate(ServerResourceTemplate[IO](ResourceTemplate("notes://{id}", "note")) {
        (uri, vars, _) =>
          IO.pure(Reply.complete(List(ResourceContents.text(uri, s"note ${vars("id")}"))))
      })
      .build
}
