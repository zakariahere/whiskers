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

import io.circe.syntax._
import io.circe.{Json, JsonObject}
import whiskers.McpError

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.Base64
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

/**
 * How whiskers carries earlier MRTR answers across retries in `requestState`.
 *
 * The spec makes `requestState` attacker-controlled input. With a key, the state is HMAC-SHA256 signed and
 * bound to the method, the tool/prompt/resource name and an expiry, so it cannot be forged, moved to another
 * request, or replayed later. Without a key it is only base64url JSON: fine while the carried answers are
 * things the client could have typed anyway, which is the case for elicitation answers.
 */
final class RequestState private (key: Option[Array[Byte]], ttlMs: Long) {

  private val enc = Base64.getUrlEncoder.withoutPadding
  private val dec = Base64.getUrlDecoder

  def signed: Boolean = key.isDefined

  def encode(answers: Vector[(String, Json)], binding: String, nowMs: Long): String = {
    val payload = JsonObject(
      "a" -> Json.fromJsonObject(JsonObject.fromIterable(answers)),
      "b" -> binding.asJson,
      "e" -> (nowMs + ttlMs).asJson
    )
    val body = enc.encodeToString(Json.fromJsonObject(payload).noSpaces.getBytes(UTF_8))
    key.fold(body)(k => body + "." + enc.encodeToString(hmac(k, body)))
  }

  /** The carried answers, or an error the server sends back as invalid params. */
  def decode(state: String, binding: String, nowMs: Long): Either[McpError, Vector[(String, Json)]] = {
    val invalid = McpError.invalidParams("requestState failed verification")
    val body    = key match {
      case None    => Right(state)
      case Some(k) =>
        state.split('.') match {
          case Array(b, sig) =>
            val ok =
              try MessageDigest.isEqual(dec.decode(sig), hmac(k, b))
              catch { case _: IllegalArgumentException => false }
            if (ok) Right(b) else Left(invalid)
          case _ => Left(invalid)
        }
    }
    for {
      b    <- body
      json <-
        (try io.circe.parser.parse(new String(dec.decode(b), UTF_8)).left.map(_ => invalid)
        catch { case _: IllegalArgumentException => Left(invalid) })
      c = json.hcursor
      answers <- c.get[JsonObject]("a").left.map(_ => invalid)
      bound   <- c.get[String]("b").left.map(_ => invalid)
      expiry  <- c.get[Long]("e").left.map(_ => invalid)
      _       <- if (bound == binding) Right(()) else Left(invalid)
      _       <-
        if (key.isEmpty || nowMs <= expiry) Right(())
        else Left(McpError.invalidParams("requestState expired"))
    } yield answers.toVector
  }

  private def hmac(k: Array[Byte], body: String): Array[Byte] = {
    val mac = Mac.getInstance("HmacSHA256")
    mac.init(new SecretKeySpec(k, "HmacSHA256"))
    mac.doFinal(body.getBytes(UTF_8))
  }
}

object RequestState {
  val DefaultTtlMs: Long = 10 * 60 * 1000L

  val unsigned: RequestState = new RequestState(None, DefaultTtlMs)

  /** Use at least 32 random bytes, shared by every instance behind the load balancer. */
  def signed(key: Array[Byte], ttlMs: Long = DefaultTtlMs): RequestState = {
    require(key.length >= 32, "an HMAC-SHA256 key should be at least 32 bytes")
    new RequestState(Some(key.clone()), ttlMs)
  }
}
