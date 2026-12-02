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

package whiskers.examples

// The README's quick start, kept here so the build proves it compiles.

import cats.effect.{IO, IOApp}
import io.circe.syntax._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._
import whiskers.server._
import whiskers.stdio.StdioServer

object Hello extends IOApp.Simple {

  final case class Greet(name: String)
  implicit val greetDecoder: Decoder[Greet] = Decoder.forProduct1("name")(Greet.apply)

  val greet: Tool = Tool(
    "greet",
    "Says hello to someone",
    JsonObject(
      "type"       -> "object".asJson,
      "properties" -> Json.obj("name" -> Json.obj("type" -> "string".asJson)),
      "required"   -> List("name").asJson
    )
  )

  val server: McpServer[IO] = McpServer
    .builder[IO](Implementation("hello", "1.0.0"))
    .withInstructions("Greets people. Ask before resetting.")
    .withTool(ServerTool.simple[IO, Greet](greet)(g => IO.pure(CallToolResult.text(s"Hello, ${g.name}!"))))
    // Multi Round-Trip: ask the user first. Nothing is held in memory between the two requests.
    .tool(Tool("reset", "Forgets everyone", Tool.NoArguments)) { (_, ctx) =>
      ctx.confirm("sure", "Really forget everyone?") {
        case true  => IO.pure(Reply.complete(CallToolResult.text("Done. Who are you again?")))
        case false => IO.pure(Reply.complete(CallToolResult.text("Kept everyone.")))
      }
    }
    .build

  def run: IO[Unit] = StdioServer.run(server)
}
