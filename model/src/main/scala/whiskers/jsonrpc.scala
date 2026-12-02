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

import cats.Eq
import io.circe.syntax._
import io.circe.{Decoder, DecodingFailure, Encoder, Json, JsonObject}

/** A JSON-RPC request id: a string or an integer. */
sealed trait RequestId extends Product with Serializable {
  def render: String = this match {
    case RequestId.Str(s) => s
    case RequestId.Num(n) => n.toString
  }
}

object RequestId {
  final case class Str(value: String) extends RequestId
  final case class Num(value: Long)   extends RequestId

  def apply(n: Long): RequestId   = Num(n)
  def apply(s: String): RequestId = Str(s)

  implicit val eq: Eq[RequestId] = Eq.fromUniversalEquals

  implicit val encoder: Encoder[RequestId] = Encoder.instance {
    case Str(s) => Json.fromString(s)
    case Num(n) => Json.fromLong(n)
  }

  implicit val decoder: Decoder[RequestId] = Decoder.instance { c =>
    c.value.asString match {
      case Some(s) => Right(Str(s))
      case None    =>
        c.as[Long].map(Num(_)).left.map(_ => DecodingFailure("id must be a string or integer", c.history))
    }
  }
}

/**
 * A JSON-RPC error object. The companion holds the codes the 2026-07-28 revision defines, including the
 * MCP-reserved range that starts at `-32020`.
 */
final case class McpError(code: Int, message: String, data: Option[Json] = None) {
  def withData(d: Json): McpError = copy(data = Some(d))
}

object McpError {
  val ParseError: Int     = -32700
  val InvalidRequest: Int = -32600
  val MethodNotFound: Int = -32601
  val InvalidParams: Int  = -32602
  val InternalError: Int  = -32603

  /** HTTP headers disagree with the body, or a required header is missing. HTTP status 400. */
  val HeaderMismatch: Int = -32020

  /** The request needs a client capability the request did not declare. HTTP status 400. */
  val MissingRequiredClientCapability: Int = -32021

  /** The request's protocol version is not one the server implements. HTTP status 400. */
  val UnsupportedProtocolVersion: Int = -32022

  def parseError(msg: String): McpError        = McpError(ParseError, msg)
  def invalidRequest(msg: String): McpError    = McpError(InvalidRequest, msg)
  def methodNotFound(method: String): McpError = McpError(MethodNotFound, s"Method not found: $method")
  def invalidParams(msg: String): McpError     = McpError(InvalidParams, msg)
  def internal(msg: String): McpError          = McpError(InternalError, msg)
  def headerMismatch(msg: String): McpError    = McpError(HeaderMismatch, s"Header mismatch: $msg")

  def unsupportedProtocolVersion(requested: String, supported: List[String]): McpError =
    McpError(UnsupportedProtocolVersion, s"Unsupported protocol version: $requested")
      .withData(Json.obj("supported" -> supported.asJson, "requested" -> requested.asJson))

  def missingClientCapability(required: ClientCapabilities): McpError =
    McpError(MissingRequiredClientCapability, "Missing required client capability")
      .withData(Json.obj("requiredCapabilities" -> required.asJson))

  implicit val encoder: Encoder[McpError] = Encoder.instance { e =>
    Json
      .obj("code" -> e.code.asJson, "message" -> e.message.asJson)
      .deepMerge(
        e.data.fold(Json.obj())(d => Json.obj("data" -> d))
      )
  }

  implicit val decoder: Decoder[McpError] = Decoder.instance { c =>
    for {
      code    <- c.get[Int]("code")
      message <- c.get[String]("message")
      data    <- c.get[Option[Json]]("data")
    } yield McpError(code, message, data)
  }
}

/** An [[McpError]] raised in `F`. Servers turn it into a JSON-RPC error; clients raise it on one. */
final case class McpException(error: McpError) extends RuntimeException(s"${error.message} (${error.code})")

/** One message on the wire. */
sealed trait JsonRpcMessage extends Product with Serializable

object JsonRpcMessage {

  final case class Request(id: RequestId, method: String, params: JsonObject) extends JsonRpcMessage

  final case class Notification(method: String, params: Option[JsonObject]) extends JsonRpcMessage

  sealed trait Response extends JsonRpcMessage

  final case class Success(id: RequestId, result: JsonObject) extends Response

  /** `id` is absent only when the request could not even be parsed far enough to read it. */
  final case class Failure(id: Option[RequestId], error: McpError) extends Response

  private val version = "jsonrpc" -> Json.fromString("2.0")

  implicit val encoder: Encoder[JsonRpcMessage] = Encoder.instance {
    case Request(id, method, params) =>
      Json.obj(version, "id" -> id.asJson, "method" -> method.asJson, "params" -> params.asJson)
    case Notification(method, params) =>
      Json
        .obj(version, "method" -> method.asJson)
        .deepMerge(
          params.fold(Json.obj())(p => Json.obj("params" -> p.asJson))
        )
    case Success(id, result) => Json.obj(version, "id" -> id.asJson, "result" -> result.asJson)
    case Failure(id, error)  =>
      Json
        .obj(version)
        .deepMerge(id.fold(Json.obj())(i => Json.obj("id" -> i.asJson)))
        .deepMerge(Json.obj("error" -> error.asJson))
  }

  implicit val decoder: Decoder[JsonRpcMessage] = Decoder.instance { c =>
    c.get[String]("jsonrpc").flatMap {
      case "2.0" =>
        val method = c.get[Option[String]]("method")
        val id     = c.get[Option[RequestId]]("id")
        (method, id) match {
          case (Right(Some(m)), Right(Some(i))) =>
            c.get[Option[JsonObject]]("params").map(p => Request(i, m, p.getOrElse(JsonObject.empty)))
          case (Right(Some(m)), Right(None)) =>
            c.get[Option[JsonObject]]("params").map(p => Notification(m, p))
          case (Right(None), Right(i)) =>
            if (c.downField("error").succeeded) c.get[McpError]("error").map(Failure(i, _))
            else
              i match {
                case Some(rid) => c.get[JsonObject]("result").map(Success(rid, _))
                case None      => Left(DecodingFailure("a response needs an id", c.history))
              }
          case (Left(e), _) => Left(e)
          case (_, Left(e)) => Left(e)
        }
      case other => Left(DecodingFailure(s"unsupported jsonrpc version $other", c.history))
    }
  }

  implicit val requestEncoder: Encoder[Request]   = encoder.contramap(identity)
  implicit val responseEncoder: Encoder[Response] = encoder.contramap(identity)

  def parse(s: String): Either[McpError, JsonRpcMessage] =
    io.circe.parser.parse(s) match {
      case Left(e)     => Left(McpError.parseError(e.message))
      case Right(json) =>
        json.as[JsonRpcMessage].left.map(e => McpError.invalidRequest(e.getMessage))
    }

  /** One line of the stdio transport: compact JSON, never an embedded newline. */
  def render(m: JsonRpcMessage): String = m.asJson.noSpaces
}
