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

import io.circe.{Json, JsonObject}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

/**
 * The header rules of the Streamable HTTP transport (SEP-2243), as pure functions shared by the client (which
 * must send the headers) and the server (which must check them against the body).
 */
object McpHeaders {

  private val Prefix = "=?base64?"
  private val Suffix = "?="

  /** A header value as sent: plain if it is header-safe ASCII, otherwise `=?base64?...?=`. */
  def encode(value: String): String =
    if (isPlainSafe(value) && !looksEncoded(value)) value
    else Prefix + Base64.getEncoder.encodeToString(value.getBytes(UTF_8)) + Suffix

  /** The original value of a received header, or why it is malformed. */
  def decode(header: String): Either[String, String] =
    if (looksEncoded(header)) {
      val body = header.substring(Prefix.length, header.length - Suffix.length)
      try Right(new String(Base64.getDecoder.decode(body), UTF_8))
      catch { case _: IllegalArgumentException => Left("invalid base64 in header value") }
    } else if (header.forall(isHeaderChar)) Right(header)
    else Left("header value contains invalid characters")

  private def looksEncoded(v: String): Boolean =
    v.startsWith(Prefix) && v.endsWith(Suffix) && v.length >= Prefix.length + Suffix.length

  private def isHeaderChar(c: Char): Boolean = (c >= 0x20 && c <= 0x7e) || c == '\t'

  private def isPlainSafe(v: String): Boolean =
    v.forall(isHeaderChar) && !v.headOption.exists(_.isWhitespace) && !v.lastOption.exists(_.isWhitespace)

  /** An `x-mcp-header` annotation: the header suffix and the `properties` path it mirrors. */
  final case class ParamHeader(name: String, path: List[String]) {
    def headerName: String = Protocol.Header.ParamPrefix + name
  }

  private val Annotation = "x-mcp-header"
  // RFC 9110 tchar
  private def isTChar(c: Char): Boolean =
    c.isLetterOrDigit && c < 128 || "!#$%&'*+-.^_`|~".indexOf(c.toInt) >= 0

  /**
   * Every `x-mcp-header` in a tool's input schema, or why the definition is invalid. Clients must drop
   * invalid tools from `tools/list` rather than fail the whole list.
   */
  def paramHeaders(inputSchema: JsonObject): Either[String, List[ParamHeader]] = {
    def walk(schema: JsonObject, path: List[String]): List[(ParamHeader, JsonObject)] =
      schema("properties").flatMap(_.asObject).toList.flatMap { props =>
        props.toList.flatMap { case (key, sub) =>
          sub.asObject.toList.flatMap { s =>
            val here = s(Annotation).flatMap(_.asString).map(n => ParamHeader(n, path :+ key) -> s).toList
            here ++ walk(s, path :+ key)
          }
        }
      }

    def countAll(j: Json): Int =
      j.fold(
        0,
        _ => 0,
        _ => 0,
        _ => 0,
        arr => arr.map(countAll).sum,
        obj => obj.toList.map { case (k, v) => (if (k == Annotation) 1 else 0) + countAll(v) }.sum
      )

    val found = walk(inputSchema, Nil)
    val names = found.map(_._1.name.toLowerCase)
    val bad   = found.collectFirst {
      case (h, _) if h.name.isEmpty || !h.name.forall(isTChar) =>
        s"x-mcp-header '${h.name}' is not a valid header token"
      case (h, s) if !s("type").flatMap(_.asString).exists(Set("string", "integer", "boolean")) =>
        s"x-mcp-header '${h.name}' is on a property that is not a string, integer or boolean"
    }
    if (bad.isDefined) Left(bad.get)
    else if (names.distinct.size != names.size) Left("x-mcp-header values must be case-insensitively unique")
    else if (countAll(Json.fromJsonObject(inputSchema)) != found.size)
      Left("x-mcp-header may only annotate properties reachable through `properties` alone")
    else Right(found.map(_._1))
  }

  /** The plain (unencoded) header value for a primitive argument, if present and not null. */
  def argumentValue(arguments: JsonObject, path: List[String]): Option[String] = {
    val value = path.foldLeft(Option(Json.fromJsonObject(arguments))) { (j, k) =>
      j.flatMap(_.asObject).flatMap(_(k))
    }
    value.filterNot(_.isNull).flatMap { v =>
      v.asString
        .orElse(v.asBoolean.map(_.toString))
        .orElse(v.asNumber.flatMap(_.toBigDecimal).map(_.bigDecimal.stripTrailingZeros.toPlainString))
    }
  }

  /** `Mcp-Param-*` headers a client must send for this call (names and encoded values). */
  def paramHeadersFor(tool: Tool, arguments: JsonObject): List[(String, String)] =
    paramHeaders(tool.inputSchema).toOption.toList.flatten.flatMap { h =>
      argumentValue(arguments, h.path).map(v => h.headerName -> encode(v))
    }

  /** Header and body agree? Integers compare numerically (`42.0` equals `42`). */
  def sameValue(header: String, body: String): Boolean =
    header == body || {
      try BigDecimal(header) == BigDecimal(body)
      catch { case _: NumberFormatException => false }
    }
}
