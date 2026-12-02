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

/** Identifies a client or a server. Self-reported: for display and logs, never for security decisions. */
final case class Implementation private (
    name: String,
    version: String,
    title: Option[String],
    description: Option[String],
    websiteUrl: Option[String],
    extras: JsonObject
) {
  def withTitle(t: String): Implementation       = copy(title = Some(t))
  def withDescription(d: String): Implementation = copy(description = Some(d))
  def withWebsiteUrl(u: String): Implementation  = copy(websiteUrl = Some(u))
}

object Implementation {
  def apply(name: String, version: String): Implementation =
    new Implementation(name, version, None, None, None, JsonObject.empty)

  implicit val encoder: Encoder[Implementation] = Encoder.instance { i =>
    Wire.writer
      .field("name", i.name)
      .optional("title", i.title)
      .field("version", i.version)
      .optional("description", i.description)
      .optional("websiteUrl", i.websiteUrl)
      .toJson(i.extras)
  }

  implicit val decoder: Decoder[Implementation] = Wire.decoder { r =>
    for {
      name    <- r.required[String]("name")
      version <- r.required[String]("version")
      title   <- r.optional[String]("title")
      desc    <- r.optional[String]("description")
      url     <- r.optional[String]("websiteUrl")
    } yield new Implementation(name, version, title, desc, url, r.extras)
  }
}
