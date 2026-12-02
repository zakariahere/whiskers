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
 * What a client supports, declared on every request (there is no handshake any more). An empty object means
 * "no optional capabilities". Servers must not infer capabilities from earlier requests.
 */
final case class ClientCapabilities private (
    elicitation: Option[JsonObject],
    sampling: Option[JsonObject],
    roots: Option[JsonObject],
    extensions: Vector[(String, JsonObject)],
    experimental: Option[JsonObject],
    extras: JsonObject
) {

  /** Form-mode elicitation. `elicitation: {}` with neither mode listed means form mode only. */
  def supportsElicitationForm: Boolean =
    elicitation.exists(e => e.contains("form") || !e.contains("url"))

  def supportsElicitationUrl: Boolean = elicitation.exists(_.contains("url"))

  /** Deprecated by the spec (SEP-2577) but still functional for at least twelve months. */
  def supportsSampling: Boolean = sampling.isDefined

  /** Deprecated by the spec (SEP-2577) but still functional for at least twelve months. */
  def supportsRoots: Boolean = roots.isDefined

  def supportsExtension(id: String): Boolean = extensions.exists(_._1 == id)

  def withElicitation(form: Boolean = true, url: Boolean = false): ClientCapabilities = {
    val modes = List("form" -> form, "url" -> url).collect { case (k, true) => k -> Json.obj() }
    copy(elicitation = Some(JsonObject.fromIterable(modes)))
  }
  def withSampling: ClientCapabilities = copy(sampling = Some(JsonObject.empty))
  def withRoots: ClientCapabilities    = copy(roots = Some(JsonObject.empty))
  def withExtension(id: String, settings: JsonObject = JsonObject.empty): ClientCapabilities =
    copy(extensions = extensions.filterNot(_._1 == id) :+ (id -> settings))
}

object ClientCapabilities {
  val empty: ClientCapabilities =
    new ClientCapabilities(None, None, None, Vector.empty, None, JsonObject.empty)

  implicit val encoder: Encoder[ClientCapabilities] = Encoder.instance { c =>
    Wire.writer
      .optional("elicitation", c.elicitation)
      .optional("sampling", c.sampling)
      .optional("roots", c.roots)
      .map("extensions", c.extensions)
      .optional("experimental", c.experimental)
      .toJson(c.extras)
  }

  implicit val decoder: Decoder[ClientCapabilities] = Wire.decoder { r =>
    for {
      elicitation  <- r.optional[JsonObject]("elicitation")
      sampling     <- r.optional[JsonObject]("sampling")
      roots        <- r.optional[JsonObject]("roots")
      extensions   <- r.map[JsonObject]("extensions")
      experimental <- r.optional[JsonObject]("experimental")
    } yield new ClientCapabilities(elicitation, sampling, roots, extensions, experimental, r.extras)
  }
}

/** What a server offers, returned by `server/discover`. */
final case class ServerCapabilities private (
    tools: Option[JsonObject],
    resources: Option[JsonObject],
    prompts: Option[JsonObject],
    completions: Option[JsonObject],
    logging: Option[JsonObject],
    extensions: Vector[(String, JsonObject)],
    experimental: Option[JsonObject],
    extras: JsonObject
) {
  def withTools(listChanged: Boolean = false): ServerCapabilities =
    copy(tools = Some(flag("listChanged", listChanged)))
  def withPrompts(listChanged: Boolean = false): ServerCapabilities =
    copy(prompts = Some(flag("listChanged", listChanged)))
  def withResources(subscribe: Boolean = false, listChanged: Boolean = false): ServerCapabilities =
    copy(resources = Some(flag("subscribe", subscribe).deepMerge(flag("listChanged", listChanged))))
  def withCompletions: ServerCapabilities = copy(completions = Some(JsonObject.empty))
  def withExtension(id: String, settings: JsonObject = JsonObject.empty): ServerCapabilities =
    copy(extensions = extensions.filterNot(_._1 == id) :+ (id -> settings))

  def supportsExtension(id: String): Boolean = extensions.exists(_._1 == id)

  private def flag(key: String, on: Boolean): JsonObject =
    if (on) JsonObject(key -> Json.True) else JsonObject.empty
}

object ServerCapabilities {
  val empty: ServerCapabilities =
    new ServerCapabilities(None, None, None, None, None, Vector.empty, None, JsonObject.empty)

  implicit val encoder: Encoder[ServerCapabilities] = Encoder.instance { c =>
    Wire.writer
      .optional("tools", c.tools)
      .optional("resources", c.resources)
      .optional("prompts", c.prompts)
      .optional("completions", c.completions)
      .optional("logging", c.logging)
      .map("extensions", c.extensions)
      .optional("experimental", c.experimental)
      .toJson(c.extras)
  }

  implicit val decoder: Decoder[ServerCapabilities] = Wire.decoder { r =>
    for {
      tools        <- r.optional[JsonObject]("tools")
      resources    <- r.optional[JsonObject]("resources")
      prompts      <- r.optional[JsonObject]("prompts")
      completions  <- r.optional[JsonObject]("completions")
      logging      <- r.optional[JsonObject]("logging")
      extensions   <- r.map[JsonObject]("extensions")
      experimental <- r.optional[JsonObject]("experimental")
    } yield new ServerCapabilities(
      tools,
      resources,
      prompts,
      completions,
      logging,
      extensions,
      experimental,
      r.extras
    )
  }
}

/**
 * The `_meta` every 2026-07-28 request carries. This replaces the old `initialize` handshake: each request
 * says which protocol version it speaks and what its client can do.
 */
final case class RequestMeta private (
    protocolVersion: String,
    clientCapabilities: ClientCapabilities,
    clientInfo: Option[Implementation],
    progressToken: Option[Json],
    extras: JsonObject
) {
  def withClientInfo(i: Implementation): RequestMeta   = copy(clientInfo = Some(i))
  def withProgressToken(t: Json): RequestMeta          = copy(progressToken = Some(t))
  def withExtra(key: String, value: Json): RequestMeta = copy(extras = extras.add(key, value))
}

object RequestMeta {
  def apply(protocolVersion: String, clientCapabilities: ClientCapabilities): RequestMeta =
    new RequestMeta(protocolVersion, clientCapabilities, None, None, JsonObject.empty)

  implicit val encoder: Encoder[RequestMeta] = Encoder.instance { m =>
    Wire.writer
      .field(Protocol.Meta.ProtocolVersion, m.protocolVersion)
      .optional(Protocol.Meta.ClientInfo, m.clientInfo)
      .field(Protocol.Meta.ClientCapabilities, m.clientCapabilities)
      .optional(Protocol.Meta.ProgressToken, m.progressToken)
      .toJson(m.extras)
  }

  implicit val decoder: Decoder[RequestMeta] = Wire.decoder { r =>
    for {
      version <- r.required[String](Protocol.Meta.ProtocolVersion)
      // Required by the schema; a missing object is read as "no optional capabilities" to stay lenient.
      caps  <- r.optional[ClientCapabilities](Protocol.Meta.ClientCapabilities)
      info  <- r.optional[Implementation](Protocol.Meta.ClientInfo)
      token <- r.optional[Json](Protocol.Meta.ProgressToken)
    } yield new RequestMeta(version, caps.getOrElse(ClientCapabilities.empty), info, token, r.extras)
  }

  /** Reads `params._meta`, if any. */
  def from(params: JsonObject): Option[Decoder.Result[RequestMeta]] =
    params("_meta").map(_.as[RequestMeta])

  private[whiskers] def toJsonObject(m: RequestMeta): JsonObject =
    m.asJson.asObject.getOrElse(JsonObject.empty)
}
