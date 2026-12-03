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

/**
 * A tool definition plus the code that runs it.
 *
 * @param task
 *   for task tools (see [[ServerTool.task]]): the body the server runs as a task for clients that declared
 *   the Tasks extension; `run` then serves every other client
 */
final class ServerTool[F[_]] private (
    val tool: Tool,
    val run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]],
    private[server] val task: Option[(JsonObject, TaskContext[F]) => F[CallToolResult]] = None,
    private[server] val requiresTask: Boolean = false
)

object ServerTool {

  /** Raw arguments in, a [[Reply]] out. Use [[RequestContext.ask]] for MRTR. */
  def apply[F[_]](tool: Tool)(
      run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]]
  ): ServerTool[F] =
    new ServerTool(tool, run)

  /**
   * A long-running tool (Tasks extension). For a client that declared `io.modelcontextprotocol/tasks`, on a
   * server with a [[TaskManager]], `tools/call` returns a task handle at once and `body` runs in the
   * background; the client polls `tasks/get` or listens for `notifications/tasks`.
   *
   * Any other client gets an ordinary synchronous call, with [[TaskContext.ask]] turned into MRTR rounds, or,
   * when `required`, a `-32021` error naming the extension (for work too long to run inside one request).
   */
  def task[F[_]](tool: Tool, required: Boolean = false)(
      body: (JsonObject, TaskContext[F]) => F[CallToolResult]
  )(implicit
      F: cats.effect.Sync[F]
  ): ServerTool[F] = {
    val inline: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]] =
      if (required)
        (_, _) => F.raiseError(McpException(McpError.missingClientCapability(Tasks.capability)))
      else
        (args, ctx) =>
          body(args, TaskContext.inline(ctx)).map(Reply.complete).recoverWith {
            case TaskContext.Suspend(key, req) =>
              // No answer yet: end this round with `input_required`; the retry re-runs the body with it.
              ctx.ask[CallToolResult](key, req)(_ =>
                F.raiseError(new IllegalStateException(s"$key was answered"))
              )
          }
    new ServerTool(tool, inline, Some(body), required)
  }

  /** [[task]] with arguments decoded into `A` (arguments that do not decode become a tool error). */
  def typedTask[F[_], A: Decoder](tool: Tool, required: Boolean = false)(
      body: (A, TaskContext[F]) => F[CallToolResult]
  )(implicit F: cats.effect.Sync[F]): ServerTool[F] =
    task[F](tool, required) { (args, ctx) =>
      Json.fromJsonObject(args).as[A] match {
        case Right(a) => body(a, ctx)
        case Left(e)  => F.pure(CallToolResult.error(s"Invalid arguments: ${e.getMessage}"))
      }
    }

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

  /**
   * The HTML of an MCP App (`io.modelcontextprotocol/ui`): a `ui://` resource with MIME type
   * `text/html;profile=mcp-app`, its security settings in the contents' `_meta.ui`. Point tools at it with
   * [[whiskers.Tool.withApp]]. Hosts fetch it before the tool runs and may cache it, so keep data out of the
   * HTML: the app gets the tool's input and result from the host.
   */
  def app[F[_]: Functor](uri: String, name: String, meta: Apps.ResourceMeta = Apps.ResourceMeta())(
      html: F[String]
  ): ServerResource[F] = {
    require(uri.startsWith("ui://"), s"MCP App resources use the ui:// scheme: $uri")
    val resource = Resource(uri, name).withMimeType(Apps.MimeType)
    new ServerResource[F](
      resource,
      _ =>
        html.map(h =>
          Reply.complete(
            List(ResourceContents.Text(uri, h, Some(Apps.MimeType), Some(Apps.resourceMeta(meta))))
          )
        )
    )
  }
}

/**
 * A templated resource. Supports RFC 6570 simple expansion `{var}` (one path segment) and reserved expansion
 * `{+var}` (may contain `/`), which covers what MCP servers use in practice.
 */
final class ServerResourceTemplate[F[_]] private (
    val template: ResourceTemplate,
    val read: (String, Map[String, String], RequestContext[F]) => F[Reply[List[ResourceContents]]],
    val complete: Option[CompleteRequest => F[Completion]]
) {
  private val (regex, names) = ServerResourceTemplate.compile(template.uriTemplate)

  /** The variables of the URI template, in order (`notes://{folder}/{id}` has `folder` and `id`). */
  def variables: List[String] = names

  /**
   * Answers `completion/complete` for this template's variables. Setting one advertises the `completions`
   * capability.
   */
  def withCompletion(f: CompleteRequest => F[Completion]): ServerResourceTemplate[F] =
    new ServerResourceTemplate(template, read, Some(f))

  /**
   * Suggests values for one variable: `candidates` gets the variables already filled in and returns every
   * possible value; whiskers keeps those that start with what the user typed. Chains with completers for
   * other variables.
   */
  def withVariableValues(variable: String)(candidates: Map[String, String] => F[Seq[String]])(implicit
      F: cats.Applicative[F]
  ): ServerResourceTemplate[F] =
    withCompletion(Completers.chain(complete, variable, candidates))

  def matches(uri: String): Option[Map[String, String]] = {
    val m = regex.matcher(uri)
    if (m.matches()) Some(names.zipWithIndex.map { case (n, i) => n -> m.group(i + 1) }.toMap) else None
  }
}

object ServerResourceTemplate {
  def apply[F[_]](template: ResourceTemplate)(
      read: (String, Map[String, String], RequestContext[F]) => F[Reply[List[ResourceContents]]]
  ): ServerResourceTemplate[F] = new ServerResourceTemplate(template, read, None)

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
    val get: (Map[String, String], RequestContext[F]) => F[Reply[GetPromptResult]],
    val complete: Option[CompleteRequest => F[Completion]]
) {

  /** Answers `completion/complete` for this prompt's arguments. Setting one advertises `completions`. */
  def withCompletion(f: CompleteRequest => F[Completion]): ServerPrompt[F] =
    new ServerPrompt(prompt, get, Some(f))

  /**
   * Suggests values for one argument: `candidates` gets the arguments already filled in and returns every
   * possible value; whiskers keeps those that start with what the user typed. Chains with completers for
   * other arguments.
   */
  def withArgumentValues(argument: String)(candidates: Map[String, String] => F[Seq[String]])(implicit
      F: cats.Applicative[F]
  ): ServerPrompt[F] =
    withCompletion(Completers.chain(complete, argument, candidates))
}

object ServerPrompt {
  def apply[F[_]](prompt: Prompt)(
      get: (Map[String, String], RequestContext[F]) => F[Reply[GetPromptResult]]
  ): ServerPrompt[F] =
    new ServerPrompt(prompt, get, None)

  def simple[F[_]: Functor](prompt: Prompt)(get: Map[String, String] => F[GetPromptResult]): ServerPrompt[F] =
    new ServerPrompt[F](prompt, (args, _) => get(args).map(Reply.complete), None)
}

private object Completers {

  /** A completer for `name` that falls back to `previous` for every other argument. */
  def chain[F[_]](
      previous: Option[CompleteRequest => F[Completion]],
      name: String,
      candidates: Map[String, String] => F[Seq[String]]
  )(implicit F: cats.Applicative[F]): CompleteRequest => F[Completion] =
    req =>
      if (req.argument == name) candidates(req.context).map(Completion.matching(_, req.value))
      else previous.fold(F.pure(Completion.empty))(_(req))
}
