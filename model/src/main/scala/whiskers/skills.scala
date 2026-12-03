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

/**
 * The Skills extension (`io.modelcontextprotocol/skills`, SEP-2640): a server publishes Agent Skills as
 * resources (`skill://<skill-path>/<file>`), listed by `skills/list` and fetched by `skills/get`.
 */
object Skills {
  val ExtensionId = "io.modelcontextprotocol/skills"

  /** The `mimeType` of a directory resource (`resources/directory/read`). */
  val DirectoryMimeType = "inode/directory"

  /** The extension's settings: `directoryRead` says the server serves `resources/directory/read`. */
  def settings(directoryRead: Boolean): JsonObject =
    if (directoryRead) JsonObject("directoryRead" -> Json.True) else JsonObject.empty
}

/**
 * One file of a skill, with what a host needs to verify it before use.
 *
 * @param digest
 *   `sha256:<64 lowercase hex>` of the file's raw bytes
 * @param size
 *   the length of those bytes
 */
final case class SkillResource(uri: String, digest: String, size: Long)

object SkillResource {
  implicit val encoder: Encoder[SkillResource] = Encoder.instance(r =>
    Json.obj("uri" -> r.uri.asJson, "digest" -> r.digest.asJson, "size" -> r.size.asJson)
  )
  implicit val decoder: Decoder[SkillResource] = Decoder.instance(c =>
    for {
      uri    <- c.get[String]("uri")
      digest <- c.get[String]("digest")
      size   <- c.get[Long]("size")
    } yield SkillResource(uri, digest, size)
  )
}

/**
 * A skill entry, as `skills/list` and `skills/get` return it.
 *
 * @param uri
 *   the skill's `SKILL.md` (`skill://git-workflow/SKILL.md`)
 * @param frontmatter
 *   the `SKILL.md` YAML frontmatter as JSON, verbatim; always has `name` and `description`
 * @param resources
 *   every file of the skill (including `SKILL.md`) with digests, or `None` for a generated skill whose
 *   content has no stable digest (`"dynamic"` on the wire)
 */
final case class Skill(
    uri: String,
    frontmatter: JsonObject,
    resources: Option[List[SkillResource]],
    meta: Option[JsonObject] = None
) {
  def name: String        = frontmatter("name").flatMap(_.asString).getOrElse("")
  def description: String = frontmatter("description").flatMap(_.asString).getOrElse("")

  /** The skill directory: the `SKILL.md` URI without `/SKILL.md`. */
  def root: String = uri.stripSuffix("/SKILL.md")
}

object Skill {

  /** `sha256:<64 lowercase hex>` of raw bytes: the form a [[SkillResource]] digest takes. */
  def digest(bytes: Array[Byte]): String =
    "sha256:" + java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(bytes)
      .map(b => f"${b & 0xff}%02x")
      .mkString

  /**
   * Whether `contents` (from `resources/read`) is the file `entry` describes: same size, same digest. The
   * spec says a host must not use a skill file that fails this check.
   */
  def verify(entry: SkillResource, contents: ResourceContents): Boolean = {
    val bytes = contents match {
      case ResourceContents.Text(_, t, _, _) => Some(t.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      case ResourceContents.Blob(_, b, _, _) => scala.util.Try(java.util.Base64.getDecoder.decode(b)).toOption
    }
    contents.uri == entry.uri && bytes.exists(b => b.length.toLong == entry.size && digest(b) == entry.digest)
  }
  implicit val encoder: Encoder[Skill] = Encoder.instance { s =>
    Wire.writer
      .field("uri", s.uri)
      .field("frontmatter", s.frontmatter)
      .field("resources", s.resources.fold(Json.fromString("dynamic"))(_.asJson))
      .optional("_meta", s.meta)
      .toJson
  }

  implicit val decoder: Decoder[Skill] = Decoder.instance { c =>
    for {
      uri         <- c.get[String]("uri")
      frontmatter <- c.get[JsonObject]("frontmatter")
      raw         <- c.get[Json]("resources")
      resources   <- raw.asString match {
        case Some("dynamic") => Right(None)
        case Some(other)     =>
          Left(DecodingFailure(s"skill resources must be an array or \"dynamic\": $other", c.history))
        case None => raw.as[List[SkillResource]].map(Some(_))
      }
      meta <- c.get[Option[JsonObject]]("_meta")
    } yield Skill(uri, frontmatter, resources, meta)
  }
}
