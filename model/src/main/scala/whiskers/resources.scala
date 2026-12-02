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

/** A resource the server can read, identified by its URI. */
final case class Resource private (
    uri: String,
    name: String,
    title: Option[String],
    description: Option[String],
    mimeType: Option[String],
    size: Option[Long],
    annotations: Option[Annotations],
    extras: JsonObject
) {
  def withTitle(t: String): Resource            = copy(title = Some(t))
  def withDescription(d: String): Resource      = copy(description = Some(d))
  def withMimeType(m: String): Resource         = copy(mimeType = Some(m))
  def withSize(bytes: Long): Resource           = copy(size = Some(bytes))
  def withAnnotations(a: Annotations): Resource = copy(annotations = Some(a))
}

object Resource {
  def apply(uri: String, name: String): Resource =
    new Resource(uri, name, None, None, None, None, None, JsonObject.empty)

  implicit val encoder: Encoder[Resource] = Encoder.instance { r =>
    Wire.writer
      .field("uri", r.uri)
      .field("name", r.name)
      .optional("title", r.title)
      .optional("description", r.description)
      .optional("mimeType", r.mimeType)
      .optional("size", r.size)
      .optional("annotations", r.annotations)
      .toJson(r.extras)
  }

  implicit val decoder: Decoder[Resource] = Wire.decoder { r =>
    for {
      uri   <- r.required[String]("uri")
      name  <- r.required[String]("name")
      title <- r.optional[String]("title")
      desc  <- r.optional[String]("description")
      mime  <- r.optional[String]("mimeType")
      size  <- r.optional[Long]("size")
      ann   <- r.optional[Annotations]("annotations")
    } yield new Resource(uri, name, title, desc, mime, size, ann, r.extras)
  }
}

/** A family of resources described by an RFC 6570 URI template, e.g. `notes://{id}`. */
final case class ResourceTemplate private (
    uriTemplate: String,
    name: String,
    title: Option[String],
    description: Option[String],
    mimeType: Option[String],
    extras: JsonObject
) {
  def withTitle(t: String): ResourceTemplate       = copy(title = Some(t))
  def withDescription(d: String): ResourceTemplate = copy(description = Some(d))
  def withMimeType(m: String): ResourceTemplate    = copy(mimeType = Some(m))
}

object ResourceTemplate {
  def apply(uriTemplate: String, name: String): ResourceTemplate =
    new ResourceTemplate(uriTemplate, name, None, None, None, JsonObject.empty)

  implicit val encoder: Encoder[ResourceTemplate] = Encoder.instance { t =>
    Wire.writer
      .field("uriTemplate", t.uriTemplate)
      .field("name", t.name)
      .optional("title", t.title)
      .optional("description", t.description)
      .optional("mimeType", t.mimeType)
      .toJson(t.extras)
  }

  implicit val decoder: Decoder[ResourceTemplate] = Wire.decoder { r =>
    for {
      tpl   <- r.required[String]("uriTemplate")
      name  <- r.required[String]("name")
      title <- r.optional[String]("title")
      desc  <- r.optional[String]("description")
      mime  <- r.optional[String]("mimeType")
    } yield new ResourceTemplate(tpl, name, title, desc, mime, r.extras)
  }
}
