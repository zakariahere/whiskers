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

package whiskers.client

import cats.MonadThrow
import cats.syntax.all._
import io.circe.Json
import io.circe.syntax._
import whiskers._

/**
 * How a client answers a server's `input_required` result: show a form to the user, open a URL, call a model.
 * The capabilities it declares are sent on every request, so servers know what they may ask.
 */
trait InputHandler[F[_]] {
  def capabilities(base: ClientCapabilities): ClientCapabilities
  def answer(request: InputRequest): F[Json]
}

object InputHandler {

  /** Declares nothing; a server that still asks gets a clear error instead of a silent hang. */
  def none[F[_]](implicit F: MonadThrow[F]): InputHandler[F] = new InputHandler[F] {
    def capabilities(base: ClientCapabilities): ClientCapabilities = base
    def answer(request: InputRequest): F[Json]                     =
      F.raiseError(
        McpException(
          McpError.internal(s"server asked for ${request.method} but no InputHandler is configured")
        )
      )
  }

  /** Answers elicitations (form mode, and URL mode if `urlMode`); anything else is an error. */
  def elicitation[F[_]](urlMode: Boolean = false)(f: InputRequest => F[ElicitResult])(implicit
      F: MonadThrow[F]
  ): InputHandler[F] = new InputHandler[F] {
    def capabilities(base: ClientCapabilities): ClientCapabilities =
      base.withElicitation(form = true, url = urlMode)
    def answer(request: InputRequest): F[Json] =
      if (request.method == Protocol.Method.ElicitationCreate) f(request).map(_.asJson)
      else none[F].answer(request)
  }
}
