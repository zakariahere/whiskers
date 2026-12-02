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

// The README's client snippet, kept here so the build proves it compiles.
// Run `Hello` with `WhiskersEmber.server(server).useForever` first.

import cats.effect.{IO, IOApp}
import io.circe.JsonObject
import io.circe.syntax._
import org.http4s.implicits._
import whiskers._
import whiskers.client.InputHandler
import whiskers.http4s.WhiskersEmber

object HelloClient extends IOApp.Simple {

  // How your app answers the server's questions: show a dialog, open a URL, ...
  val ui: InputHandler[IO] = InputHandler.elicitation[IO]() { _ =>
    IO.pure(ElicitResult.Accept(JsonObject("confirm" -> true.asJson)))
  }

  def run: IO[Unit] =
    WhiskersEmber.client[IO](uri"http://127.0.0.1:8080/mcp", Implementation("my-app", "1.0.0")).use { mcp =>
      val client = mcp.withInputHandler(ui)
      for {
        _     <- client.discover          // optional: versions, capabilities, instructions
        _     <- client.listTools         // cached for the server's ttlMs
        hello <- client.callTool("greet", JsonObject("name" -> "Zak".asJson))
        reset <- client.callTool("reset") // the confirmation round trip happens inside
        _     <- IO.println(s"${hello.text} / ${reset.text}")
      } yield ()
    }
}
