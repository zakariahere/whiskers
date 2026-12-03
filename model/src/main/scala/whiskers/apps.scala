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
import io.circe.{Decoder, Encoder, Json, JsonObject}

/**
 * MCP Apps (`io.modelcontextprotocol/ui`, stable revision 2026-01-26): a tool names an HTML `ui://` resource
 * that the host renders in a sandboxed iframe next to the tool's result.
 *
 * Almost all of the extension happens in the host (the iframe, its `postMessage` bridge, display modes). A
 * server only has to publish the HTML resource with the right MIME type and security settings, and point
 * tools at it; that is what these helpers do. See `whiskers.server.ServerResource.app`.
 */
object Apps {
  val ExtensionId = "io.modelcontextprotocol/ui"

  /** The MIME type of an MCP App's HTML resource. */
  val MimeType = "text/html;profile=mcp-app"

  /** The client capability a host declares to say it renders MCP Apps. */
  def clientCapability: ClientCapabilities =
    ClientCapabilities.empty.withExtension(ExtensionId, JsonObject("mimeTypes" -> List(MimeType).asJson))

  /**
   * Whether the client renders MCP Apps (it declared the extension with [[MimeType]]). Servers may use it to
   * word a tool's text result differently when no UI will be shown.
   */
  def supported(caps: ClientCapabilities): Boolean =
    caps.extensions.exists { case (id, settings) =>
      id == ExtensionId && settings("mimeTypes")
        .flatMap(_.as[List[String]].toOption)
        .exists(_.contains(MimeType))
    }

  /** Who may call a tool: the model, the app's iframe, or both (the default). */
  sealed abstract class Visibility(val wire: String) extends Product with Serializable
  object Visibility {
    case object Model extends Visibility("model")
    case object App   extends Visibility("app")

    implicit val encoder: Encoder[Visibility] = Encoder.encodeString.contramap(_.wire)
    implicit val decoder: Decoder[Visibility] = Decoder.decodeString.emap {
      case "model" => Right(Model)
      case "app"   => Right(App)
      case other   => Left(s"unknown visibility: $other")
    }
  }

  /**
   * The origins an app may reach; everything else is blocked by the host's Content Security Policy. Empty
   * lists are the secure default (no network at all).
   *
   * @param connectDomains
   *   `fetch`/XHR/WebSocket targets (`connect-src`)
   * @param resourceDomains
   *   images, scripts, styles, fonts, media (`img-src`, `script-src`, ...)
   * @param frameDomains
   *   nested iframes (`frame-src`)
   * @param baseUriDomains
   *   allowed `<base href>` values (`base-uri`)
   */
  final case class Csp(
      connectDomains: List[String] = Nil,
      resourceDomains: List[String] = Nil,
      frameDomains: List[String] = Nil,
      baseUriDomains: List[String] = Nil
  )

  object Csp {
    implicit val encoder: Encoder[Csp] = Encoder.instance { c =>
      Wire.writer
        .list("connectDomains", c.connectDomains)
        .list("resourceDomains", c.resourceDomains)
        .list("frameDomains", c.frameDomains)
        .list("baseUriDomains", c.baseUriDomains)
        .toJson
    }
  }

  /** Browser features the app asks the host to allow in its sandbox. The host may refuse any of them. */
  final case class Permissions(
      camera: Boolean = false,
      microphone: Boolean = false,
      geolocation: Boolean = false,
      clipboardWrite: Boolean = false
  )

  object Permissions {
    implicit val encoder: Encoder[Permissions] = Encoder.instance { p =>
      Json.fromFields(
        List(
          "camera"         -> p.camera,
          "microphone"     -> p.microphone,
          "geolocation"    -> p.geolocation,
          "clipboardWrite" -> p.clipboardWrite
        )
          .collect { case (k, true) => k -> Json.obj() }
      )
    }
  }

  /**
   * The `_meta.ui` of an app's HTML resource contents.
   *
   * @param domain
   *   a dedicated sandbox origin, in the host's format (see its documentation)
   * @param prefersBorder
   *   whether the app would like the host to draw a visible border around it
   */
  final case class ResourceMeta(
      csp: Option[Csp] = None,
      permissions: Option[Permissions] = None,
      domain: Option[String] = None,
      prefersBorder: Option[Boolean] = None
  )

  object ResourceMeta {
    implicit val encoder: Encoder[ResourceMeta] = Encoder.instance { m =>
      Wire.writer
        .optional("csp", m.csp)
        .optional("permissions", m.permissions)
        .optional("domain", m.domain)
        .optional("prefersBorder", m.prefersBorder)
        .toJson
    }
  }

  /** `_meta` for a resource contents item: `{"ui": {...}}`. */
  def resourceMeta(m: ResourceMeta): JsonObject = JsonObject("ui" -> m.asJson)

  /**
   * `_meta` for a tool rendered by the app at `resourceUri`:
   * `{"ui": {"resourceUri": ..., "visibility": ...}}`. An app-only tool (`List(Visibility.App)`) is hidden
   * from the model and callable from the iframe only.
   */
  def toolMeta(resourceUri: String, visibility: List[Visibility] = Nil): JsonObject =
    JsonObject("ui" -> Wire.writer.field("resourceUri", resourceUri).list("visibility", visibility).toJson)

  /** The app resource a tool points at, if it has one (also reads the deprecated `ui/resourceUri` key). */
  def resourceUriOf(tool: Tool): Option[String] = {
    val meta = tool.extras("_meta").flatMap(_.asObject)
    meta
      .flatMap(_("ui"))
      .flatMap(_.hcursor.get[String]("resourceUri").toOption)
      .orElse(meta.flatMap(_("ui/resourceUri")).flatMap(_.asString))
  }
}
