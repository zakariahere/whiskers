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

package whiskers.server

import cats.effect.Sync
import cats.syntax.all._
import io.circe.syntax._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._

/**
 * Everything a handler knows about the request it is serving. Nothing survives between requests: what the
 * server needs again on a retry travels in `requestState`, which [[ask]] manages for you.
 *
 * @param answers
 *   answers to earlier MRTR rounds: this retry's `inputResponses` plus the answers carried in state
 */
final class RequestContext[F[_]] private[whiskers] (
    val requestId: RequestId,
    val method: String,
    val meta: RequestMeta,
    val answers: Vector[(String, Json)],
    private[whiskers] val binding: String,
    private[whiskers] val state: RequestState,
    emit: JsonRpcMessage.Notification => F[Unit],
    val auth: Option[AuthInfo] = None
)(implicit F: Sync[F]) {

  def clientCapabilities: ClientCapabilities = meta.clientCapabilities
  def clientInfo: Option[Implementation]     = meta.clientInfo

  def answer(key: String): Option[Json] = answers.collectFirst { case (k, v) if k == key => v }

  /**
   * Reports progress, if the client asked for it with a `progressToken`. On Streamable HTTP this turns the
   * response into an SSE stream; on stdio it is a notification line.
   */
  def progress(progress: Double, total: Option[Double] = None, message: Option[String] = None): F[Unit] =
    meta.progressToken.fold(F.unit) { token =>
      val params = JsonObject("progressToken" -> token, "progress" -> progress.asJson)
        .deepMerge(JsonObject.fromIterable(total.map(t => "total" -> t.asJson)))
        .deepMerge(JsonObject.fromIterable(message.map(m => "message" -> m.asJson)))
      emit(JsonRpcMessage.Notification(Protocol.Method.Progress, Some(params)))
    }

  /**
   * Multi Round-Trip in direct style. If the client already answered `key`, `continue` runs with the answer;
   * otherwise the request ends here with an `input_required` result, and the client's retry re-runs your
   * handler from the top, this time with the answer.
   *
   * Earlier answers ride along in `requestState`, so a handler can `ask` several questions in a row. Fails
   * with `MissingRequiredClientCapability` if the client did not declare what `request` needs.
   */
  def ask[A](key: String, request: InputRequest)(continue: Json => F[Reply[A]]): F[Reply[A]] =
    answer(key) match {
      case Some(json) => continue(json)
      case None       =>
        requireCapability(request) *> F.realTime.map { now =>
          val st = state.encode(answers, binding, now.toMillis)
          Reply.NeedsInput(InputRequired(Vector(key -> request), Some(st)))
        }
    }

  /** [[ask]] for an elicitation, with the answer decoded. */
  def elicit[A](key: String, request: InputRequest)(continue: ElicitResult => F[Reply[A]]): F[Reply[A]] =
    ask(key, request)(json => decodeOrFail[ElicitResult](key, json).flatMap(continue))

  /** A yes/no elicitation; `continue` gets `true` only if the user accepted and confirmed. */
  def confirm[A](key: String, message: String)(continue: Boolean => F[Reply[A]]): F[Reply[A]] =
    elicit(key, InputRequest.confirm(message))(r => continue(ElicitResult.confirmed(r)))

  private def decodeOrFail[A: Decoder](key: String, json: Json): F[A] =
    F.fromEither(
      json.as[A].leftMap(e => McpException(McpError.invalidParams(s"inputResponses.$key: ${e.getMessage}")))
    )

  private[server] def requireCapability(request: InputRequest): F[Unit] = {
    val caps         = meta.clientCapabilities
    val mode         = request.params("mode").flatMap(_.asString)
    val (ok, needed) = request.method match {
      case Protocol.Method.ElicitationCreate if mode.contains("url") =>
        caps.supportsElicitationUrl -> ClientCapabilities.empty.withElicitation(form = false, url = true)
      case Protocol.Method.ElicitationCreate =>
        caps.supportsElicitationForm -> ClientCapabilities.empty.withElicitation()
      case Protocol.Method.SamplingCreateMessage =>
        caps.supportsSampling -> ClientCapabilities.empty.withSampling
      case Protocol.Method.RootsList => caps.supportsRoots -> ClientCapabilities.empty.withRoots
      case _                         => true               -> ClientCapabilities.empty
    }
    F.raiseUnless(ok)(McpException(McpError.missingClientCapability(needed)))
  }
}
