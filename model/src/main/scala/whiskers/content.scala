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
import io.circe.{Decoder, DecodingFailure, Encoder, Json, JsonObject}

sealed abstract class Role(val wire: String) extends Product with Serializable

object Role {
  case object User      extends Role("user")
  case object Assistant extends Role("assistant")

  implicit val encoder: Encoder[Role] = Encoder.encodeString.contramap(_.wire)
  implicit val decoder: Decoder[Role] = Decoder.decodeString.emap {
    case "user"      => Right(User)
    case "assistant" => Right(Assistant)
    case other       => Left(s"unknown role $other")
  }
}

/** Hints for the client about how to use a piece of content. */
final case class Annotations(
    audience: List[Role] = Nil,
    priority: Option[Double] = None,
    lastModified: Option[String] = None
)

object Annotations {
  implicit val encoder: Encoder[Annotations] = Encoder.instance { a =>
    Wire.writer
      .list("audience", a.audience)
      .optional("priority", a.priority)
      .optional("lastModified", a.lastModified)
      .toJson
  }
  implicit val decoder: Decoder[Annotations] = Wire.decoder { r =>
    for {
      audience <- r.list[Role]("audience")
      priority <- r.optional[Double]("priority")
      modified <- r.optional[String]("lastModified")
    } yield Annotations(audience, priority, modified)
  }
}

/**
 * The body of a resource: text, or base64-encoded bytes. `meta` is the item's `_meta` (MCP Apps puts its
 * security settings there, under `ui`).
 */
sealed trait ResourceContents extends Product with Serializable {
  def uri: String
  def mimeType: Option[String]
  def meta: Option[JsonObject]
}

object ResourceContents {
  final case class Text(
      uri: String,
      text: String,
      mimeType: Option[String] = None,
      meta: Option[JsonObject] = None
  ) extends ResourceContents
  final case class Blob(
      uri: String,
      blob: String,
      mimeType: Option[String] = None,
      meta: Option[JsonObject] = None
  ) extends ResourceContents

  def text(uri: String, text: String, mimeType: String = "text/plain"): ResourceContents =
    Text(uri, text, Some(mimeType))

  implicit val encoder: Encoder[ResourceContents] = Encoder.instance {
    case Text(uri, text, mime, meta) =>
      Wire.writer
        .field("uri", uri)
        .optional("mimeType", mime)
        .field("text", text)
        .optional("_meta", meta)
        .toJson
    case Blob(uri, blob, mime, meta) =>
      Wire.writer
        .field("uri", uri)
        .optional("mimeType", mime)
        .field("blob", blob)
        .optional("_meta", meta)
        .toJson
  }

  implicit val decoder: Decoder[ResourceContents] = Decoder.instance { c =>
    for {
      uri  <- c.get[String]("uri")
      mime <- c.get[Option[String]]("mimeType")
      text <- c.get[Option[String]]("text")
      blob <- c.get[Option[String]]("blob")
      meta <- c.get[Option[JsonObject]]("_meta")
      out  <- (text, blob) match {
        case (Some(t), _)    => Right(Text(uri, t, mime, meta))
        case (None, Some(b)) => Right(Blob(uri, b, mime, meta))
        case _               => Left(DecodingFailure("resource contents need text or blob", c.history))
      }
    } yield out
  }
}

/** A content block in a tool result or a prompt message. */
sealed trait Content extends Product with Serializable

object Content {
  final case class Text(text: String, annotations: Option[Annotations] = None) extends Content
  final case class Image(data: String, mimeType: String, annotations: Option[Annotations] = None)
      extends Content
  final case class Audio(data: String, mimeType: String, annotations: Option[Annotations] = None)
      extends Content

  /** A pointer to a resource the client may read later with `resources/read`. */
  final case class ResourceLink(resource: Resource) extends Content

  /** A resource whose contents travel inline. */
  final case class EmbeddedResource(resource: ResourceContents, annotations: Option[Annotations] = None)
      extends Content

  /** A block type this version of whiskers does not know; kept as-is. */
  final case class Unknown(json: JsonObject) extends Content

  def text(s: String): Content = Text(s)

  implicit val encoder: Encoder[Content] = Encoder.instance {
    case Text(t, a)     => Wire.typed("text").field("text", t).optional("annotations", a).toJson
    case Image(d, m, a) =>
      Wire.typed("image").field("data", d).field("mimeType", m).optional("annotations", a).toJson
    case Audio(d, m, a) =>
      Wire.typed("audio").field("data", d).field("mimeType", m).optional("annotations", a).toJson
    case ResourceLink(r)        => Json.obj("type" -> "resource_link".asJson).deepMerge(r.asJson)
    case EmbeddedResource(r, a) =>
      Wire.typed("resource").field("resource", r).optional("annotations", a).toJson
    case Unknown(o) => Json.fromJsonObject(o)
  }

  implicit val decoder: Decoder[Content] = Decoder.instance { c =>
    c.get[String]("type").flatMap {
      case "text"  => (c.get[String]("text"), c.get[Option[Annotations]]("annotations")).mapN(Text(_, _))
      case "image" =>
        (c.get[String]("data"), c.get[String]("mimeType"), c.get[Option[Annotations]]("annotations"))
          .mapN(Image(_, _, _))
      case "audio" =>
        (c.get[String]("data"), c.get[String]("mimeType"), c.get[Option[Annotations]]("annotations"))
          .mapN(Audio(_, _, _))
      case "resource_link" =>
        c.as[JsonObject].flatMap(o => Json.fromJsonObject(o.remove("type")).as[Resource]).map(ResourceLink(_))
      case "resource" =>
        (c.get[ResourceContents]("resource"), c.get[Option[Annotations]]("annotations"))
          .mapN(EmbeddedResource(_, _))
      case _ => c.as[JsonObject].map(Unknown(_))
    }
  }

  implicit private class Tuple2Ops[A, B](t: (Decoder.Result[A], Decoder.Result[B])) {
    def mapN[C](f: (A, B) => C): Decoder.Result[C] = for { a <- t._1; b <- t._2 } yield f(a, b)
  }
  implicit private class Tuple3Ops[A, B, C](t: (Decoder.Result[A], Decoder.Result[B], Decoder.Result[C])) {
    def mapN[D](f: (A, B, C) => D): Decoder.Result[D] =
      for { a <- t._1; b <- t._2; c <- t._3 } yield f(a, b, c)
  }
}
