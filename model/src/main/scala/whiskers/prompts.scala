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
import io.circe.{Decoder, Encoder, JsonObject}

final case class PromptArgument(
    name: String,
    description: Option[String] = None,
    required: Boolean = false,
    title: Option[String] = None
)

object PromptArgument {
  implicit val encoder: Encoder[PromptArgument] = Encoder.instance { a =>
    Wire.writer
      .field("name", a.name)
      .optional("title", a.title)
      .optional("description", a.description)
      .optional("required", if (a.required) Some(true) else None)
      .toJson
  }
  implicit val decoder: Decoder[PromptArgument] = Wire.decoder { r =>
    for {
      name  <- r.required[String]("name")
      desc  <- r.optional[String]("description")
      req   <- r.optional[Boolean]("required")
      title <- r.optional[String]("title")
    } yield PromptArgument(name, desc, req.getOrElse(false), title)
  }
}

/** A prompt template the server offers. */
final case class Prompt private (
    name: String,
    title: Option[String],
    description: Option[String],
    arguments: List[PromptArgument],
    extras: JsonObject
) {
  def withTitle(t: String): Prompt               = copy(title = Some(t))
  def withDescription(d: String): Prompt         = copy(description = Some(d))
  def withArgument(a: PromptArgument): Prompt    = copy(arguments = arguments :+ a)
  def withArguments(as: PromptArgument*): Prompt = copy(arguments = arguments ++ as)
}

object Prompt {
  def apply(name: String): Prompt = new Prompt(name, None, None, Nil, JsonObject.empty)

  implicit val encoder: Encoder[Prompt] = Encoder.instance { p =>
    Wire.writer
      .field("name", p.name)
      .optional("title", p.title)
      .optional("description", p.description)
      .list("arguments", p.arguments)
      .toJson(p.extras)
  }
  implicit val decoder: Decoder[Prompt] = Wire.decoder { r =>
    for {
      name  <- r.required[String]("name")
      title <- r.optional[String]("title")
      desc  <- r.optional[String]("description")
      args  <- r.list[PromptArgument]("arguments")
    } yield new Prompt(name, title, desc, args, r.extras)
  }
}

final case class PromptMessage(role: Role, content: Content)

object PromptMessage {
  def user(text: String): PromptMessage      = PromptMessage(Role.User, Content.Text(text))
  def assistant(text: String): PromptMessage = PromptMessage(Role.Assistant, Content.Text(text))

  implicit val encoder: Encoder[PromptMessage] = Encoder.instance { m =>
    Wire.writer.field("role", m.role).field("content", m.content).toJson
  }
  implicit val decoder: Decoder[PromptMessage] = Wire.decoder { r =>
    for {
      role    <- r.required[Role]("role")
      content <- r.required[Content]("content")
    } yield PromptMessage(role, content)
  }
}

final case class GetPromptResult(messages: List[PromptMessage], description: Option[String] = None)

object GetPromptResult {
  implicit val encoder: Encoder[GetPromptResult] = Encoder.instance { g =>
    Wire.writer.optional("description", g.description).field("messages", g.messages).toJson
  }
  implicit val decoder: Decoder[GetPromptResult] = Wire.decoder { r =>
    for {
      desc <- r.optional[String]("description")
      msgs <- r.list[PromptMessage]("messages")
    } yield GetPromptResult(msgs, desc)
  }
}
