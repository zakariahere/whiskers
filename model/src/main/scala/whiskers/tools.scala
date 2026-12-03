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

/** Hints about a tool's behaviour. Untrusted unless the server is. */
final case class ToolAnnotations(
    title: Option[String] = None,
    readOnlyHint: Option[Boolean] = None,
    destructiveHint: Option[Boolean] = None,
    idempotentHint: Option[Boolean] = None,
    openWorldHint: Option[Boolean] = None
)

object ToolAnnotations {
  implicit val encoder: Encoder[ToolAnnotations] = Encoder.instance { a =>
    Wire.writer
      .optional("title", a.title)
      .optional("readOnlyHint", a.readOnlyHint)
      .optional("destructiveHint", a.destructiveHint)
      .optional("idempotentHint", a.idempotentHint)
      .optional("openWorldHint", a.openWorldHint)
      .toJson
  }
  implicit val decoder: Decoder[ToolAnnotations] = Wire.decoder { r =>
    for {
      title <- r.optional[String]("title")
      ro    <- r.optional[Boolean]("readOnlyHint")
      de    <- r.optional[Boolean]("destructiveHint")
      id    <- r.optional[Boolean]("idempotentHint")
      ow    <- r.optional[Boolean]("openWorldHint")
    } yield ToolAnnotations(title, ro, de, id, ow)
  }
}

/** A tool definition as `tools/list` returns it. `inputSchema` is a JSON Schema 2020-12 object. */
final case class Tool private (
    name: String,
    title: Option[String],
    description: Option[String],
    inputSchema: JsonObject,
    outputSchema: Option[JsonObject],
    annotations: Option[ToolAnnotations],
    extras: JsonObject
) {
  def withTitle(t: String): Tool                = copy(title = Some(t))
  def withDescription(d: String): Tool          = copy(description = Some(d))
  def withInputSchema(s: JsonObject): Tool      = copy(inputSchema = s)
  def withOutputSchema(s: JsonObject): Tool     = copy(outputSchema = Some(s))
  def withAnnotations(a: ToolAnnotations): Tool = copy(annotations = Some(a))
  def withExtra(key: String, value: Json): Tool = copy(extras = extras.add(key, value))

  /**
   * Shows this tool's results in the MCP App at `resourceUri` (a `ui://` resource, see [[Apps]]), on hosts
   * that render apps. Others ignore it and show the text result.
   */
  def withApp(resourceUri: String, visibility: List[Apps.Visibility] = Nil): Tool = {
    val meta = extras("_meta").flatMap(_.asObject).getOrElse(JsonObject.empty)
    withExtra("_meta", Json.fromJsonObject(meta.deepMerge(Apps.toolMeta(resourceUri, visibility))))
  }
}

object Tool {

  /** The schema of a tool that takes no arguments. */
  val NoArguments: JsonObject = JsonObject("type" -> Json.fromString("object"))

  def apply(name: String, description: String, inputSchema: JsonObject): Tool =
    new Tool(name, None, Some(description), inputSchema, None, None, JsonObject.empty)

  implicit val encoder: Encoder[Tool] = Encoder.instance { t =>
    Wire.writer
      .field("name", t.name)
      .optional("title", t.title)
      .optional("description", t.description)
      .field("inputSchema", t.inputSchema)
      .optional("outputSchema", t.outputSchema)
      .optional("annotations", t.annotations)
      .toJson(t.extras)
  }

  implicit val decoder: Decoder[Tool] = Wire.decoder { r =>
    for {
      name   <- r.required[String]("name")
      title  <- r.optional[String]("title")
      desc   <- r.optional[String]("description")
      input  <- r.required[JsonObject]("inputSchema")
      output <- r.optional[JsonObject]("outputSchema")
      ann    <- r.optional[ToolAnnotations]("annotations")
    } yield new Tool(name, title, desc, input, output, ann, r.extras)
  }
}

/**
 * The result of `tools/call`. A tool that fails (bad arguments, a downstream error) still returns a result,
 * with `isError` set, so the model can see what went wrong and try again. JSON-RPC errors are kept for
 * protocol problems such as an unknown tool name.
 */
final case class CallToolResult(
    content: List[Content],
    structuredContent: Option[Json] = None,
    isError: Boolean = false
) {

  /** All text blocks joined by newlines; handy in tests and logs. */
  def text: String = content.collect { case Content.Text(t, _) => t }.mkString("\n")
}

object CallToolResult {
  def text(s: String): CallToolResult  = CallToolResult(List(Content.Text(s)))
  def error(s: String): CallToolResult = CallToolResult(List(Content.Text(s)), isError = true)

  /** A structured result, with its JSON also rendered as text for clients that only read `content`. */
  def structured[A: Encoder](a: A): CallToolResult = {
    val json = a.asJson
    CallToolResult(List(Content.Text(json.noSpaces)), Some(json))
  }

  implicit val encoder: Encoder[CallToolResult] = Encoder.instance { r =>
    Wire.writer
      .field("content", r.content)
      .optional("structuredContent", r.structuredContent)
      .optional("isError", if (r.isError) Some(true) else None)
      .toJson
  }

  implicit val decoder: Decoder[CallToolResult] = Wire.decoder { r =>
    for {
      content <- r.list[Content]("content")
      sc      <- r.optional[Json]("structuredContent")
      err     <- r.optional[Boolean]("isError")
    } yield CallToolResult(content, sc, err.getOrElse(false))
  }
}
