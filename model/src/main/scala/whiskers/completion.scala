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

import whiskers.internal.Wire
import io.circe.syntax._
import io.circe.{Decoder, DecodingFailure, Encoder, Json}

/** What a `completion/complete` request is about: a prompt, or a resource template. */
sealed trait CompletionRef extends Product with Serializable

object CompletionRef {

  /** A prompt, by name. */
  final case class PromptRef(name: String) extends CompletionRef

  /** A resource template, by its URI template (e.g. `notes://{id}`). */
  final case class ResourceRef(uri: String) extends CompletionRef

  implicit val encoder: Encoder[CompletionRef] = Encoder.instance {
    case PromptRef(name)  => Wire.typed("ref/prompt").field("name", name).toJson
    case ResourceRef(uri) => Wire.typed("ref/resource").field("uri", uri).toJson
  }

  implicit val decoder: Decoder[CompletionRef] = Decoder.instance { c =>
    c.get[String]("type").flatMap {
      case "ref/prompt"   => c.get[String]("name").map(PromptRef(_))
      case "ref/resource" => c.get[String]("uri").map(ResourceRef(_))
      case other          => Left(DecodingFailure(s"unknown completion ref type $other", c.history))
    }
  }
}

/**
 * The parameters of one `completion/complete` request: which argument of which prompt or template the user is
 * typing, what they typed so far, and the arguments already filled in (`context`).
 */
final case class CompleteRequest(
    ref: CompletionRef,
    argument: String,
    value: String,
    context: Map[String, String] = Map.empty
)

object CompleteRequest {
  implicit val encoder: Encoder[CompleteRequest] = Encoder.instance { r =>
    Wire.writer
      .field("ref", r.ref)
      .field("argument", Json.obj("name" -> r.argument.asJson, "value" -> r.value.asJson))
      .optional("context", if (r.context.isEmpty) None else Some(Json.obj("arguments" -> r.context.asJson)))
      .toJson
  }

  implicit val decoder: Decoder[CompleteRequest] = Decoder.instance { c =>
    for {
      ref   <- c.get[CompletionRef]("ref")
      name  <- c.downField("argument").get[String]("name")
      value <- c.downField("argument").get[String]("value")
      ctx   <- c.downField("context").get[Option[Map[String, String]]]("arguments").orElse(Right(None))
    } yield CompleteRequest(ref, name, value, ctx.getOrElse(Map.empty))
  }
}

/**
 * Suggestions for one argument. The spec caps `values` at 100; [[Completion.of]] applies the cap and sets
 * `total` and `hasMore` for you.
 */
final case class Completion(values: List[String], total: Option[Int] = None, hasMore: Boolean = false)

object Completion {
  val MaxValues: Int = 100

  val empty: Completion = Completion(Nil)

  /** Every match, capped at 100 values; `total` and `hasMore` say how many were left out. */
  def of(values: Seq[String]): Completion =
    if (values.sizeIs <= MaxValues) Completion(values.toList, Some(values.size))
    else Completion(values.take(MaxValues).toList, Some(values.size), hasMore = true)

  /** The candidates that start with `typed`, ignoring case, in their given order. */
  def matching(candidates: Seq[String], typed: String): Completion = {
    val prefix = typed.toLowerCase
    of(candidates.filter(_.toLowerCase.startsWith(prefix)))
  }

  implicit val encoder: Encoder[Completion] = Encoder.instance { c =>
    Wire.writer
      .field("values", c.values.take(MaxValues))
      .optional("total", c.total)
      .optional("hasMore", if (c.hasMore) Some(true) else None)
      .toJson
  }

  implicit val decoder: Decoder[Completion] = Wire.decoder { r =>
    for {
      values  <- r.list[String]("values")
      total   <- r.optional[Int]("total")
      hasMore <- r.optional[Boolean]("hasMore")
    } yield Completion(values, total, hasMore.getOrElse(false))
  }
}
