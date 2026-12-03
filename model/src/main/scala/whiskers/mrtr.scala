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

import cats.{Applicative, Eval, Traverse}
import whiskers.internal.Wire
import io.circe.syntax._
import io.circe.{Decoder, DecodingFailure, Encoder, Json, JsonObject}

/**
 * Something the server needs from the client before it can finish a request (Multi Round-Trip Requests,
 * SEP-2322). In 2026-07-28 the server never calls the client; it returns these inside an `input_required`
 * result and the client retries the original request with the answers.
 */
final case class InputRequest(method: String, params: JsonObject)

object InputRequest {

  /** Ask the user to fill in a form. `requestedSchema` is a flat object schema of primitive fields. */
  def elicitForm(message: String, requestedSchema: JsonObject): InputRequest =
    InputRequest(
      Protocol.Method.ElicitationCreate,
      JsonObject(
        "mode"            -> "form".asJson,
        "message"         -> message.asJson,
        "requestedSchema" -> requestedSchema.asJson
      )
    )

  /** Send the user to a URL (an OAuth consent page, a payment page, ...). */
  def elicitUrl(message: String, url: String): InputRequest =
    InputRequest(
      Protocol.Method.ElicitationCreate,
      JsonObject("mode" -> "url".asJson, "message" -> message.asJson, "url" -> url.asJson)
    )

  /** A yes/no question: a form with one required boolean field named `confirm`. */
  def confirm(message: String): InputRequest =
    elicitForm(
      message,
      JsonObject(
        "type"       -> "object".asJson,
        "properties" -> Json.obj(
          "confirm" -> Json.obj("type" -> "boolean".asJson, "title" -> "Confirm".asJson)
        ),
        "required" -> List("confirm").asJson
      )
    )

  /** Ask the client's LLM for a completion. Deprecated by the spec (SEP-2577); prefer calling a model API. */
  def sampling(params: JsonObject): InputRequest = InputRequest(Protocol.Method.SamplingCreateMessage, params)

  /** Ask for the client's roots. Deprecated by the spec (SEP-2577); prefer tool parameters. */
  val listRoots: InputRequest = InputRequest(Protocol.Method.RootsList, JsonObject.empty)

  implicit val encoder: Encoder[InputRequest] = Encoder.instance { r =>
    Wire.writer.field("method", r.method).obj("params", r.params).toJson
  }
  implicit val decoder: Decoder[InputRequest] = Wire.decoder { r =>
    for {
      method <- r.required[String]("method")
      params <- r.optional[JsonObject]("params")
    } yield InputRequest(method, params.getOrElse(JsonObject.empty))
  }
}

/** The user's answer to an elicitation. */
sealed trait ElicitResult extends Product with Serializable

object ElicitResult {
  final case class Accept(content: JsonObject) extends ElicitResult
  case object Decline                          extends ElicitResult
  case object Cancel                           extends ElicitResult

  /** For [[InputRequest.confirm]]: true only if the user accepted and ticked the box. */
  def confirmed(r: ElicitResult): Boolean = r match {
    case Accept(c) => c("confirm").flatMap(_.asBoolean).getOrElse(false)
    case _         => false
  }

  implicit val encoder: Encoder[ElicitResult] = Encoder.instance {
    case Accept(c) => Json.obj("action" -> "accept".asJson, "content" -> c.asJson)
    case Decline   => Json.obj("action" -> "decline".asJson)
    case Cancel    => Json.obj("action" -> "cancel".asJson)
  }
  implicit val decoder: Decoder[ElicitResult] = Decoder.instance { c =>
    c.get[String]("action").flatMap {
      case "accept"  => c.get[Option[JsonObject]]("content").map(o => Accept(o.getOrElse(JsonObject.empty)))
      case "decline" => Right(Decline)
      case "cancel"  => Right(Cancel)
      case other     => Left(DecodingFailure(s"unknown elicitation action $other", c.history))
    }
  }
}

/**
 * An `input_required` result. Keys of `inputRequests` are server-chosen and come back in the client's
 * `inputResponses`. `requestState` is opaque to the client and attacker-controlled on the way back: servers
 * must integrity-protect it whenever it influences anything that matters.
 */
final case class InputRequired(inputRequests: Vector[(String, InputRequest)], requestState: Option[String]) {
  def withState(s: String): InputRequired = copy(requestState = Some(s))
}

object InputRequired {
  def apply(requests: (String, InputRequest)*): InputRequired = InputRequired(requests.toVector, None)

  implicit val encoder: Encoder[InputRequired] = Encoder.instance { i =>
    Wire.writer.map("inputRequests", i.inputRequests).optional("requestState", i.requestState).toJson
  }
  implicit val decoder: Decoder[InputRequired] = Wire.decoder { r =>
    for {
      reqs  <- r.map[InputRequest]("inputRequests")
      state <- r.optional[String]("requestState")
    } yield InputRequired(reqs, state)
  }
}

/** What the client sends back on the retry: answers keyed like the server's requests, plus its state. */
final case class InputAnswers(responses: Vector[(String, Json)], requestState: Option[String]) {
  def get(key: String): Option[Json] = responses.collectFirst { case (k, v) if k == key => v }
  def isEmpty: Boolean               = responses.isEmpty && requestState.isEmpty
}

object InputAnswers {
  val none: InputAnswers = InputAnswers(Vector.empty, None)

  /** Reads `inputResponses` and `requestState` from request params. */
  def from(params: JsonObject): Decoder.Result[InputAnswers] = {
    val c = Json.fromJsonObject(params).hcursor
    for {
      resp  <- c.get[Option[JsonObject]]("inputResponses")
      state <- c.get[Option[String]]("requestState")
    } yield InputAnswers(resp.map(_.toVector).getOrElse(Vector.empty), state)
  }

  def toParams(a: InputAnswers): JsonObject =
    Wire.writer
      .map("inputResponses", a.responses)
      .optional("requestState", a.requestState)
      .toJsonObject(JsonObject.empty)
}

/**
 * The outcome of one round of a request that supports MRTR (`tools/call`, `resources/read`, `prompts/get`):
 * either the final value or a request for more input.
 */
sealed trait Reply[+A] extends Product with Serializable {
  def fold[B](needsInput: InputRequired => B, complete: A => B): B = this match {
    case Reply.Complete(a)   => complete(a)
    case Reply.NeedsInput(i) => needsInput(i)
  }
}

object Reply {
  final case class Complete[+A](value: A)           extends Reply[A]
  final case class NeedsInput(input: InputRequired) extends Reply[Nothing]

  def complete[A](a: A): Reply[A]                                   = Complete(a)
  def needsInput(requests: (String, InputRequest)*): Reply[Nothing] = NeedsInput(InputRequired(requests: _*))

  implicit val traverse: Traverse[Reply] = new Traverse[Reply] {
    override def map[A, B](fa: Reply[A])(f: A => B): Reply[B] = fa match {
      case Complete(a)       => Complete(f(a))
      case n @ NeedsInput(_) => n
    }
    def traverse[G[_], A, B](fa: Reply[A])(f: A => G[B])(implicit G: Applicative[G]): G[Reply[B]] = fa match {
      case Complete(a)       => G.map(f(a))(Complete(_))
      case n @ NeedsInput(_) => G.pure(n)
    }
    def foldLeft[A, B](fa: Reply[A], b: B)(f: (B, A) => B): B = fa match {
      case Complete(a)   => f(b, a)
      case NeedsInput(_) => b
    }
    def foldRight[A, B](fa: Reply[A], lb: Eval[B])(f: (A, Eval[B]) => Eval[B]): Eval[B] = fa match {
      case Complete(a)   => f(a, lb)
      case NeedsInput(_) => lb
    }
  }
}

/** `ttlMs` and `cacheScope` from a cacheable result: how long the client may reuse it, and with whom. */
final case class CachePolicy(ttlMs: Long, scope: CachePolicy.Scope)

object CachePolicy {
  sealed abstract class Scope(val wire: String) extends Product with Serializable
  object Scope {
    case object Public  extends Scope("public")
    case object Private extends Scope("private")

    implicit val encoder: Encoder[Scope] = Encoder.encodeString.contramap(_.wire)
    implicit val decoder: Decoder[Scope] = Decoder.decodeString.emap {
      case "public"  => Right(Public)
      case "private" => Right(Private)
      case other     => Left(s"unknown cacheScope $other")
    }
  }

  /** "Re-fetch every time", the safe default. */
  val noCache: CachePolicy = CachePolicy(0L, Scope.Private)

  def publicFor(ttlMs: Long): CachePolicy  = CachePolicy(ttlMs, Scope.Public)
  def privateFor(ttlMs: Long): CachePolicy = CachePolicy(ttlMs, Scope.Private)

  def fields(p: CachePolicy): JsonObject =
    JsonObject("ttlMs" -> p.ttlMs.asJson, "cacheScope" -> p.scope.asJson)

  /** Lenient read: results from older servers have neither field. */
  def from(o: JsonObject): CachePolicy = {
    val c = Json.fromJsonObject(o).hcursor
    (c.get[Long]("ttlMs").toOption, c.get[Scope]("cacheScope").toOption) match {
      case (Some(t), s) => CachePolicy(t, s.getOrElse(Scope.Private))
      case _            => noCache
    }
  }
}

/** One page of a list result. */
final case class Page[A](items: List[A], nextCursor: Option[String], cache: CachePolicy)

/** The result of `server/discover`: the replacement for `initialize`. */
final case class DiscoverResult(
    supportedVersions: List[String],
    capabilities: ServerCapabilities,
    instructions: Option[String],
    serverInfo: Option[Implementation],
    cache: CachePolicy
)

object DiscoverResult {
  implicit val decoder: Decoder[DiscoverResult] = Decoder.instance { c =>
    for {
      versions <- c.get[List[String]]("supportedVersions")
      caps     <- c.get[ServerCapabilities]("capabilities")
      instr    <- c.get[Option[String]]("instructions")
      info <- c.downField("_meta").get[Option[Implementation]](Protocol.Meta.ServerInfo).orElse(Right(None))
      obj  <- c.as[JsonObject]
    } yield DiscoverResult(versions, caps, instr, info, CachePolicy.from(obj))
  }
}

/** The `resultType` discriminator every 2026-07-28 result carries. */
object ResultType {
  val Complete      = "complete"
  val InputRequired = "input_required"

  /** A task handle instead of the result (Tasks extension). Only `tools/call` may return it. */
  val Task = "task"

  /** Absent means "complete": that is how results from servers on earlier revisions must be read. */
  def of(result: JsonObject): String = result("resultType").flatMap(_.asString).getOrElse(Complete)
}
