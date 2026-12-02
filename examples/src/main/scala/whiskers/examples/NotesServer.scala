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

import cats.effect.{ExitCode, IO, IOApp, Ref}
import com.comcast.ip4s._
import io.circe.parser.parse
import io.circe.{Decoder, JsonObject}
import whiskers._
import whiskers.http4s.WhiskersEmber
import whiskers.server._
import whiskers.stdio.StdioServer

/**
 * A small notes server. Run it over stdio (what Claude Code launches) or over Streamable HTTP:
 *
 * {{{
 *   sbt "examples/runMain whiskers.examples.NotesServer"            # stdio
 *   sbt "examples/runMain whiskers.examples.NotesServer http 8080"  # http://127.0.0.1:8080/mcp
 * }}}
 */
object NotesServer extends IOApp {

  final case class AddNote(title: String, body: String)
  object AddNote { implicit val d: Decoder[AddNote] = Decoder.forProduct2("title", "body")(AddNote.apply) }

  final case class NoteId(id: Int)
  object NoteId { implicit val d: Decoder[NoteId] = Decoder.forProduct1("id")(NoteId.apply) }

  private def schema(s: String): JsonObject = parse(s).toOption.flatMap(_.asObject).get

  def server(notes: Ref[IO, Map[Int, (String, String)]]): McpServer[IO] =
    McpServer
      .builder[IO](Implementation("whiskers-notes", "0.1.0").withTitle("Notes (whiskers demo)"))
      .withInstructions(
        "Keeps short notes. Use add_note to save, list_notes to browse, delete_note to remove."
      )
      .withListCache(CachePolicy.publicFor(5 * 60 * 1000L))
      .withTool(
        ServerTool.simple[IO, AddNote](
          Tool(
            "add_note",
            "Saves a note and returns its id",
            schema(
              """{"type":"object","properties":{"title":{"type":"string"},"body":{"type":"string"}},"required":["title","body"]}"""
            )
          )
        ) { n =>
          notes.modify { m =>
            val id = if (m.isEmpty) 1 else m.keys.max + 1
            (m + (id -> (n.title -> n.body)), CallToolResult.text(s"Saved note $id"))
          }
        }
      )
      .withTool(
        ServerTool.simple[IO, JsonObject](
          Tool("list_notes", "Lists every note", Tool.NoArguments).withAnnotations(
            ToolAnnotations(readOnlyHint = Some(true))
          )
        ) { _ =>
          notes.get.map { m =>
            if (m.isEmpty) CallToolResult.text("No notes yet.")
            else
              CallToolResult.text(
                m.toList.sortBy(_._1).map { case (id, (t, _)) => s"$id. $t" }.mkString("\n")
              )
          }
        }
      )
      // Multi Round-Trip: the server asks the user to confirm, without holding any state between rounds.
      .withTool(
        ServerTool.typed[IO, NoteId](
          Tool(
            "delete_note",
            "Deletes a note after asking the user",
            schema("""{"type":"object","properties":{"id":{"type":"integer"}},"required":["id"]}""")
          )
            .withAnnotations(ToolAnnotations(destructiveHint = Some(true)))
        ) { (n, ctx) =>
          ctx.confirm("confirm_delete", s"Delete note ${n.id}?") {
            case true =>
              notes.update(_ - n.id).as(Reply.complete(CallToolResult.text(s"Deleted note ${n.id}")))
            case false => IO.pure(Reply.complete(CallToolResult.text("Kept it.")))
          }
        }
      )
      .withResourceTemplate(
        ServerResourceTemplate[IO](ResourceTemplate("notes://{id}", "note").withMimeType("text/plain")) {
          (uri, vars, _) =>
            notes.get.flatMap { m =>
              vars("id").toIntOption.flatMap(m.get) match {
                case Some((t, b)) => IO.pure(Reply.complete(List(ResourceContents.text(uri, s"# $t\n\n$b"))))
                case None => IO.raiseError(McpException(McpError.invalidParams(s"Resource not found: $uri")))
              }
            }
        }
      )
      .withPrompt(ServerPrompt.simple[IO](Prompt("summarize_notes").withDescription("Summarize all notes")) {
        _ =>
          notes.get.map(m =>
            GetPromptResult(
              List(PromptMessage.user("Summarize these notes:\n" + m.values.map(_._2).mkString("\n---\n")))
            )
          )
      })
      .build

  def run(args: List[String]): IO[ExitCode] =
    Ref
      .of[IO, Map[Int, (String, String)]](Map(1 -> ("Welcome" -> "whiskers speaks MCP 2026-07-28.")))
      .flatMap { notes =>
        args match {
          case "http" :: rest =>
            val port = rest.headOption.flatMap(Port.fromString).getOrElse(port"8080")
            WhiskersEmber.server(server(notes), port = port).use { s =>
              IO.consoleForIO.errorln(s"whiskers-notes on ${s.baseUri}mcp") *> IO.never
            }
          case _ => StdioServer.run(server(notes)).as(ExitCode.Success)
        }
      }
}
