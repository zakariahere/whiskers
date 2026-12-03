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

import cats.Applicative
import cats.effect.Sync
import cats.syntax.all._
import io.circe.{Json, JsonObject}
import org.snakeyaml.engine.v2.api.{Load, LoadSettings}
import whiskers._

import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, Path}
import java.util.Base64
import scala.jdk.CollectionConverters._

/**
 * The skills a server publishes (Skills extension). Attach with [[McpServer.Builder.withSkills]]: the server
 * then serves `skills/list`, `skills/get`, every skill file through `resources/read`, and (when
 * [[directoryRead]]) `resources/directory/read`.
 *
 * [[SkillRegistry.fromDirectory]] serves a folder of skills (each a directory with a `SKILL.md`), such as the
 * one your coding agent already uses; [[SkillRegistry.of]] builds one from files in memory. Implement the
 * trait yourself for generated skills (whose entries say `resources: "dynamic"`).
 */
trait SkillRegistry[F[_]] {

  /** Every skill, for `skills/list`. */
  def skills: F[Vector[Skill]]

  /** The skill whose `SKILL.md` is `uri`, for `skills/get`; also for skills left out of [[skills]]. */
  def skill(uri: String): F[Option[Skill]]

  /** The contents of one skill file, or `None` if `uri` is not one. */
  def read(uri: String): F[Option[ResourceContents]]

  /** The direct children of a directory resource, or `None` if `uri` is not a directory. */
  def directory(uri: String): F[Option[Vector[Resource]]]

  /** Whether [[directory]] is implemented, advertised as the extension's `directoryRead` setting. */
  def directoryRead: Boolean
}

object SkillRegistry {

  /** One file of a skill, at `path` relative to the skill directory (`/` separated). */
  final case class File(path: String, bytes: Array[Byte], mimeType: Option[String] = None)

  object File {
    def text(path: String, content: String): File = File(path, content.getBytes(StandardCharsets.UTF_8))
  }

  /**
   * A skill to publish: its path in the `skill://` namespace (`git-workflow`, `acme/billing/refunds`; the
   * last segment must equal the frontmatter `name`) and its files, which must include `SKILL.md`.
   */
  final case class Bundle(path: String, files: Vector[File])

  object Bundle {
    def apply(path: String)(files: File*): Bundle = Bundle(path, files.toVector)
  }

  /** Skills from files in memory. Fails if a skill breaks the rules (missing `SKILL.md`, name mismatch). */
  def of[F[_]: Applicative](bundles: Bundle*): Either[String, SkillRegistry[F]] =
    bundles.toVector.traverse(Static.compile).map(new Static[F](_))

  /**
   * Every skill under `root`: each directory holding a `SKILL.md` is one, its path relative to `root` its
   * skill path (prefixed with `authority/` if given). A skill nested inside another is also part of the outer
   * one's files, as the spec says. Dotfiles are skipped. Files are read once, here.
   */
  def fromDirectory[F[_]](root: Path, authority: Option[String] = None)(implicit
      F: Sync[F]
  ): F[SkillRegistry[F]] =
    F.blocking {
      val stream = Files.walk(root)
      val all    =
        try stream.iterator().asScala.filter(p => Files.isRegularFile(p)).toVector
        finally stream.close()
      def rel(p: Path) = root.relativize(p).iterator().asScala.map(_.toString).toVector
      val files        = all.filterNot(p => rel(p).exists(_.startsWith(".")))
      val skillDirs    = files.filter(_.getFileName.toString == "SKILL.md").map(_.getParent)
      skillDirs.map { dir =>
        val path = (authority.toVector ++ rel(dir)).mkString("/")
        Bundle(
          path,
          files
            .filter(_.startsWith(dir))
            .map(f =>
              File(dir.relativize(f).iterator().asScala.map(_.toString).mkString("/"), Files.readAllBytes(f))
            )
        )
      }
    }.flatMap(bundles => F.fromEither(of[F](bundles: _*).leftMap(new IllegalArgumentException(_))))

  // ---- the in-memory registry ---------------------------------------------------------------------------

  final private case class Compiled(
      skill: Skill,
      files: Map[String, (Array[Byte], String)],
      resource: Resource
  )

  final private class Static[F[_]](compiled: Vector[Compiled])(implicit F: Applicative[F])
      extends SkillRegistry[F] {
    private val bySkill = compiled.map(c => c.skill.uri -> c).toMap
    private val files   = compiled.flatMap(_.files).toMap

    /** Every directory level, from the authority down, with its direct children. */
    private val dirs: Map[String, Vector[Resource]] = {
      val fileEntries = compiled
        .flatMap { c =>
          c.files.toVector.map { case (uri, (bytes, mime)) =>
            if (uri == c.skill.uri) c.resource
            else Resource(uri, uri.split('/').last).withMimeType(mime).withSize(bytes.length.toLong)
          }
        }
        .distinctBy(_.uri)
      def parent(uri: String): Option[String] = {
        val i = uri.lastIndexOf('/')
        if (i <= "skill://".length - 1 || !uri.startsWith("skill://")) None else Some(uri.substring(0, i))
      }
      val dirUris = fileEntries
        .flatMap(r => Iterator.iterate(parent(r.uri))(_.flatMap(parent)).takeWhile(_.isDefined).flatten)
        .distinct
      val dirEntries = dirUris.map(d => Resource(d, d.split('/').last).withMimeType(Skills.DirectoryMimeType))
      val children   = (fileEntries ++ dirEntries).groupBy(r => parent(r.uri)).collect { case (Some(p), rs) =>
        p -> rs.sortBy(_.uri)
      }
      dirUris.map(d => d -> children.getOrElse(d, Vector.empty)).toMap
    }

    def skills: F[Vector[Skill]]                            = F.pure(compiled.map(_.skill))
    def skill(uri: String): F[Option[Skill]]                = F.pure(bySkill.get(uri).map(_.skill))
    def directoryRead: Boolean                              = true
    def directory(uri: String): F[Option[Vector[Resource]]] = F.pure(dirs.get(uri.stripSuffix("/")))

    def read(uri: String): F[Option[ResourceContents]] =
      F.pure(files.get(uri).map { case (bytes, mime) =>
        text(bytes, mime) match {
          case Some(t) => ResourceContents.Text(uri, t, Some(mime))
          case None    => ResourceContents.Blob(uri, Base64.getEncoder.encodeToString(bytes), Some(mime))
        }
      })
  }

  private object Static {
    def compile(b: Bundle): Either[String, Compiled] = {
      val path = b.path.stripPrefix("skill://").stripPrefix("/").stripSuffix("/")
      val base = s"skill://$path"
      for {
        md          <- b.files.find(_.path == "SKILL.md").toRight(s"skill '$path' has no SKILL.md")
        frontmatter <- Frontmatter
          .parse(new String(md.bytes, StandardCharsets.UTF_8))
          .leftMap(e => s"skill '$path': $e")
        name = frontmatter("name").flatMap(_.asString).getOrElse("")
        _ <- Either.cond(
          path.split('/').last == name,
          (),
          s"skill '$path': the last path segment must equal the frontmatter name '$name'"
        )
        dups = b.files.map(_.path).diff(b.files.map(_.path).distinct)
        _ <- Either.cond(dups.isEmpty, (), s"skill '$path': duplicate files ${dups.distinct.mkString(", ")}")
      } yield {
        val files = b.files.map { f =>
          s"$base/${f.path}" -> (f.bytes -> f.mimeType.getOrElse(Mime.of(f.path, f.bytes)))
        }
        val entries = files.map { case (uri, (bytes, _)) =>
          SkillResource(uri, Skill.digest(bytes), bytes.length.toLong)
        }
        val skill    = Skill(s"$base/SKILL.md", frontmatter, Some(entries.sortBy(_.uri).toList))
        val desc     = frontmatter("description").flatMap(_.asString)
        val resource = desc
          .foldLeft(Resource(skill.uri, name).withMimeType("text/markdown").withSize(md.bytes.length.toLong))(
            _.withDescription(_)
          )
        Compiled(skill, files.toMap, resource)
      }
    }
  }

  private def text(bytes: Array[Byte], mime: String): Option[String] =
    if (!Mime.isText(mime)) None
    else
      scala.util
        .Try(
          StandardCharsets.UTF_8
            .newDecoder()
            .onMalformedInput(CodingErrorAction.REPORT)
            .onUnmappableCharacter(CodingErrorAction.REPORT)
            .decode(ByteBuffer.wrap(bytes))
            .toString
        )
        .toOption

  /** The YAML frontmatter of a `SKILL.md`, as JSON. */
  private[server] object Frontmatter {
    def parse(md: String): Either[String, JsonObject] = {
      val lines = md.stripPrefix("﻿").linesIterator.toVector
      if (lines.headOption.map(_.trim) != Some("---")) Left("SKILL.md must start with YAML frontmatter (---)")
      else {
        val body = lines.drop(1).takeWhile(_.trim != "---")
        if (body.length == lines.length - 1) Left("unterminated frontmatter (no closing ---)")
        else
          scala.util
            .Try(new Load(LoadSettings.builder().build()).loadFromString(body.mkString("", "\n", "\n")))
            .toEither
            .leftMap(e => s"invalid frontmatter YAML: ${e.getMessage}")
            .flatMap(y => toJson(y).asObject.toRight("frontmatter must be a YAML mapping"))
            .flatMap { o =>
              val missing = List("name", "description").filterNot(k => o(k).exists(_.isString))
              Either.cond(missing.isEmpty, o, s"frontmatter needs ${missing.mkString(" and ")}")
            }
      }
    }

    private def toJson(v: Any): Json = v match {
      case null                    => Json.Null
      case s: String               => Json.fromString(s)
      case b: java.lang.Boolean    => Json.fromBoolean(b)
      case i: java.lang.Integer    => Json.fromInt(i)
      case l: java.lang.Long       => Json.fromLong(l)
      case b: java.math.BigInteger => Json.fromBigInt(BigInt(b))
      case d: java.lang.Double     => Json.fromDoubleOrString(d)
      case m: java.util.Map[_, _]  =>
        Json.fromFields(m.asScala.toVector.map { case (k, x) => String.valueOf(k) -> toJson(x) })
      case l: java.util.List[_] => Json.fromValues(l.asScala.map(toJson))
      case other                => Json.fromString(String.valueOf(other))
    }
  }

  private object Mime {
    private val byExtension = Map(
      "md"    -> "text/markdown",
      "txt"   -> "text/plain",
      "py"    -> "text/x-python",
      "sh"    -> "text/x-shellscript",
      "js"    -> "text/javascript",
      "ts"    -> "text/x-typescript",
      "scala" -> "text/x-scala",
      "html"  -> "text/html",
      "css"   -> "text/css",
      "csv"   -> "text/csv",
      "json"  -> "application/json",
      "yaml"  -> "application/yaml",
      "yml"   -> "application/yaml",
      "xml"   -> "application/xml",
      "svg"   -> "image/svg+xml",
      "png"   -> "image/png",
      "jpg"   -> "image/jpeg",
      "jpeg"  -> "image/jpeg",
      "gif"   -> "image/gif",
      "pdf"   -> "application/pdf"
    )

    def of(path: String, bytes: Array[Byte]): String = {
      val ext = path.split('/').last.split('.').toList match {
        case _ :: rest if rest.nonEmpty => rest.last.toLowerCase
        case _                          => ""
      }
      byExtension.getOrElse(
        ext,
        if (text(bytes, "text/plain").isDefined) "text/plain" else "application/octet-stream"
      )
    }

    def isText(mime: String): Boolean =
      mime.startsWith("text/") || Set(
        "application/json",
        "application/yaml",
        "application/xml",
        "image/svg+xml"
      )
        .contains(mime)
  }
}
