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

import cats.Functor
import cats.syntax.all._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._

import java.util.regex.Pattern

/** A tool definition plus the code that runs it. */
final class ServerTool[F[_]] private (
    val tool: Tool,
    val run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]]
)

object ServerTool {

  /** Raw arguments in, a [[Reply]] out. Use [[RequestContext.ask]] for MRTR. */
  def apply[F[_]](tool: Tool)(
      run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]]
  ): ServerTool[F] =
    new ServerTool(tool, run)

  /**
   * Arguments decoded into `A`. Arguments that do not decode become a tool error result (`isError`), as the
   * spec asks, so the model sees the message and can correct itself.
   */
  def typed[F[_], A: Decoder](tool: Tool)(run: (A, RequestContext[F]) => F[Reply[CallToolResult]])(implicit
      F: cats.Applicative[F]
  ): ServerTool[F] =
    new ServerTool(
      tool,
      (args, ctx) =>
        Json.fromJsonObject(args).as[A] match {
          case Right(a) => run(a, ctx)
          case Left(e)  => F.pure(Reply.complete(CallToolResult.error(s"Invalid arguments: ${e.getMessage}")))
        }
    )

  /** The common case: decoded arguments, a single round, no context needed. */
  def simple[F[_]: cats.Applicative, A: Decoder](tool: Tool)(run: A => F[CallToolResult]): ServerTool[F] =
    typed[F, A](tool)((a, _) => run(a).map(Reply.complete))
}

/** A fixed resource and the code that reads it. */
final class ServerResource[F[_]] private (
    val resource: Resource,
    val read: RequestContext[F] => F[Reply[List[ResourceContents]]]
)

object ServerResource {
  def apply[F[_]](resource: Resource)(
      read: RequestContext[F] => F[Reply[List[ResourceContents]]]
  ): ServerResource[F] =
    new ServerResource(resource, read)

  def text[F[_]: Functor](resource: Resource)(read: F[String]): ServerResource[F] =
    new ServerResource[F](
      resource,
      _ => read.map(t => Reply.complete(List(ResourceContents.Text(resource.uri, t, resource.mimeType))))
    )
}

/**
 * A templated resource. Supports RFC 6570 simple expansion `{var}` (one path segment) and reserved expansion
 * `{+var}` (may contain `/`), which covers what MCP servers use in practice.
 */
final class ServerResourceTemplate[F[_]] private (
    val template: ResourceTemplate,
    val read: (String, Map[String, String], RequestContext[F]) => F[Reply[List[ResourceContents]]]
) {
  private val (regex, names) = ServerResourceTemplate.compile(template.uriTemplate)

  def matches(uri: String): Option[Map[String, String]] = {
    val m = regex.matcher(uri)
    if (m.matches()) Some(names.zipWithIndex.map { case (n, i) => n -> m.group(i + 1) }.toMap) else None
  }
}

object ServerResourceTemplate {
  def apply[F[_]](template: ResourceTemplate)(
      read: (String, Map[String, String], RequestContext[F]) => F[Reply[List[ResourceContents]]]
  ): ServerResourceTemplate[F] = new ServerResourceTemplate(template, read)

  private val Expr = Pattern.compile("\\{(\\+?)([A-Za-z0-9_.]+)\\}")

  private[server] def compile(tpl: String): (Pattern, List[String]) = {
    val m     = Expr.matcher(tpl)
    val sb    = new StringBuilder("^")
    var last  = 0
    var names = List.empty[String]
    while (m.find()) {
      sb.append(Pattern.quote(tpl.substring(last, m.start())))
      sb.append(if (m.group(1) == "+") "(.+)" else "([^/]+)")
      names = names :+ m.group(2)
      last = m.end()
    }
    sb.append(Pattern.quote(tpl.substring(last))).append("$")
    (Pattern.compile(sb.toString), names)
  }
}

/** A prompt definition plus the code that renders it. */
final class ServerPrompt[F[_]] private (
    val prompt: Prompt,
    val get: (Map[String, String], RequestContext[F]) => F[Reply[GetPromptResult]]
)

object ServerPrompt {
  def apply[F[_]](prompt: Prompt)(
      get: (Map[String, String], RequestContext[F]) => F[Reply[GetPromptResult]]
  ): ServerPrompt[F] =
    new ServerPrompt(prompt, get)

  def simple[F[_]: Functor](prompt: Prompt)(get: Map[String, String] => F[GetPromptResult]): ServerPrompt[F] =
    new ServerPrompt[F](prompt, (args, _) => get(args).map(Reply.complete))
}
