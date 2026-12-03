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

import cats.effect.{IO, IOApp, Ref}
import cats.syntax.all._
import com.comcast.ip4s._
import io.circe.JsonObject
import io.circe.syntax._
import org.http4s.implicits._
import whiskers._
import whiskers.client.InputHandler
import whiskers.http4s.WhiskersEmber

/**
 * Starts [[NotesServer]] on a local port and drives it with a whiskers client over real HTTP: discover, list,
 * call, and a delete that the server confirms through Multi Round-Trip Requests.
 *
 * {{{sbt "examples/runMain whiskers.examples.NotesClient"}}}
 */
object NotesClient extends IOApp.Simple {

  // Stands in for a UI: says yes to every confirmation, and shows what it was asked.
  private val autoYes = InputHandler.elicitation[IO]() { req =>
    IO.println(s"  [server asks] ${req.params("message").flatMap(_.asString).getOrElse("?")} -> yes")
      .as(ElicitResult.Accept(JsonObject("confirm" -> true.asJson)))
  }

  def run: IO[Unit] =
    Ref.of[IO, Map[Int, (String, String)]](Map.empty).flatMap { notes =>
      val stack = for {
        _      <- WhiskersEmber.server(NotesServer.server(notes), port = port"8765")
        client <- WhiskersEmber
          .client[IO](uri"http://127.0.0.1:8765/mcp", Implementation("notes-client", "0.1.0"))
      } yield client.withInputHandler(autoYes)

      stack.use { client =>
        for {
          d <- client.discover
          _ <- IO.println(
            s"server/discover: ${d.serverInfo.map(_.name).orEmpty} speaks ${d.supportedVersions.mkString(", ")}, cache ${d.cache}"
          )
          tools <- client.listTools
          _     <- IO.println(s"tools: ${tools.map(_.name).mkString(", ")}")
          _     <- client
            .callTool(
              "add_note",
              JsonObject("title" -> "MRTR".asJson, "body" -> "No more server-to-client calls.".asJson)
            )
            .flatMap(r => IO.println(s"add_note -> ${r.text}"))
          _ <- client.callTool("list_notes").flatMap(r => IO.println(s"list_notes ->\n${r.text}"))
          _ <- client
            .readResource("notes://1")
            .flatMap(cs =>
              IO.println(
                s"notes://1 -> ${cs.collect { case ResourceContents.Text(_, t, _, _) => t }.mkString}"
              )
            )
          _ <- client
            .callTool("delete_note", JsonObject("id" -> 1.asJson))
            .flatMap(r => IO.println(s"delete_note -> ${r.text}"))
          _ <- client.callTool("list_notes").flatMap(r => IO.println(s"list_notes -> ${r.text}"))
        } yield ()
      }
    }
}
