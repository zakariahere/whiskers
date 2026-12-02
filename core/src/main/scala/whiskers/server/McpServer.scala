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

import cats.effect.Sync
import cats.syntax.all._
import io.circe.syntax._
import io.circe.{Encoder, Json, JsonObject}
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Response, Success}

/**
 * An MCP server: a pure request handler. 2026-07-28 is stateless, so a server is just
 * `Request => F[Response]`; transports (stdio, Streamable HTTP) only move bytes and cancel fibers. Any
 * instance can answer any request, which is what lets you put it behind a plain load balancer.
 */
trait McpServer[F[_]] {
  def info: Implementation
  def capabilities: ServerCapabilities
  def instructions: Option[String]

  /** A tool definition by name. The HTTP transport uses it to check `Mcp-Param-*` headers. */
  def tool(name: String): Option[Tool]

  /**
   * Answers one request. `emit` sends request-scoped notifications (progress) before the response; the
   * transport decides how (an SSE event, a stdio line). Never fails: errors become JSON-RPC errors.
   */
  def handle(request: Request, emit: Notification => F[Unit]): F[Response]
}

object McpServer {

  def builder[F[_]: Sync](info: Implementation): Builder[F] =
    new Builder[F](
      info,
      None,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      CachePolicy.noCache,
      RequestState.unsigned
    )

  final class Builder[F[_]: Sync] private[McpServer] (
      info: Implementation,
      instructions: Option[String],
      tools: Vector[ServerTool[F]],
      resources: Vector[ServerResource[F]],
      templates: Vector[ServerResourceTemplate[F]],
      prompts: Vector[ServerPrompt[F]],
      listCache: CachePolicy,
      state: RequestState
  ) {
    private def copy(
        instructions: Option[String] = instructions,
        tools: Vector[ServerTool[F]] = tools,
        resources: Vector[ServerResource[F]] = resources,
        templates: Vector[ServerResourceTemplate[F]] = templates,
        prompts: Vector[ServerPrompt[F]] = prompts,
        listCache: CachePolicy = listCache,
        state: RequestState = state
    ) = new Builder[F](info, instructions, tools, resources, templates, prompts, listCache, state)

    /** Guidance for the model about this server as a whole; clients may put it in a system prompt. */
    def withInstructions(s: String): Builder[F] = copy(instructions = Some(s))

    def withTool(t: ServerTool[F]): Builder[F] = copy(tools = tools :+ t)

    def tool(t: Tool)(run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]]): Builder[F] =
      withTool(ServerTool(t)(run))

    def withResource(r: ServerResource[F]): Builder[F]                 = copy(resources = resources :+ r)
    def withResourceTemplate(t: ServerResourceTemplate[F]): Builder[F] = copy(templates = templates :+ t)
    def withPrompt(p: ServerPrompt[F]): Builder[F]                     = copy(prompts = prompts :+ p)

    /** `ttlMs`/`cacheScope` on list and discover results. Default: no caching. */
    def withListCache(p: CachePolicy): Builder[F] = copy(listCache = p)

    /** How MRTR answers are carried across retries. Use [[RequestState.signed]] in production. */
    def withRequestState(s: RequestState): Builder[F] = copy(state = s)

    def build: McpServer[F] = {
      def unique(kind: String, names: Seq[String]): Unit = {
        val dups = names.diff(names.distinct).distinct
        require(dups.isEmpty, s"duplicate $kind: ${dups.mkString(", ")}")
      }
      unique("tool names", tools.map(_.tool.name))
      unique("prompt names", prompts.map(_.prompt.name))
      unique("resource URIs", resources.map(_.resource.uri))
      new Impl[F](info, instructions, tools, resources, templates, prompts, listCache, state)
    }
  }

  final private class Impl[F[_]](
      val info: Implementation,
      val instructions: Option[String],
      tools: Vector[ServerTool[F]],
      resources: Vector[ServerResource[F]],
      templates: Vector[ServerResourceTemplate[F]],
      prompts: Vector[ServerPrompt[F]],
      listCache: CachePolicy,
      state: RequestState
  )(implicit F: Sync[F])
      extends McpServer[F] {

    import Protocol.Method._

    val capabilities: ServerCapabilities = {
      val t = if (tools.nonEmpty) ServerCapabilities.empty.withTools() else ServerCapabilities.empty
      val r = if (resources.nonEmpty || templates.nonEmpty) t.withResources() else t
      if (prompts.nonEmpty) r.withPrompts() else r
    }

    def tool(name: String): Option[Tool] = tools.find(_.tool.name == name).map(_.tool)

    // A method gated behind a capability this server does not advertise is "not found" (-32601).
    private val methods: Set[String] =
      Set(Discover) ++
        (if (tools.nonEmpty) Set(ToolsList, ToolsCall) else Set.empty) ++
        (if (resources.nonEmpty || templates.nonEmpty)
           Set(ResourcesList, ResourceTemplatesList, ResourcesRead)
         else Set.empty) ++
        (if (prompts.nonEmpty) Set(PromptsList, PromptsGet) else Set.empty)

    def handle(request: Request, emit: Notification => F[Unit]): F[Response] =
      route(request, emit)
        .map(result => Success(request.id, result): Response)
        .handleError {
          case McpException(e) => Failure(Some(request.id), e)
          // Cats Effect never hands fatal errors to handleError, so this is every remaining failure.
          case t => Failure(Some(request.id), McpError.internal(Option(t.getMessage).getOrElse(t.toString)))
        }

    private def fail[A](e: McpError): F[A] = F.raiseError(McpException(e))

    private def route(req: Request, emit: Notification => F[Unit]): F[JsonObject] =
      if (!methods.contains(req.method)) fail(McpError.methodNotFound(req.method))
      else
        readMeta(req).flatMap { meta =>
          req.method match {
            case Discover  => F.pure(discover)
            case ToolsList =>
              noCursor(req) *> F.pure(page("tools", tools.map(_.tool.asJson)))
            case ResourcesList =>
              noCursor(req) *> F.pure(page("resources", resources.map(_.resource.asJson)))
            case ResourceTemplatesList =>
              noCursor(req) *> F.pure(page("resourceTemplates", templates.map(_.template.asJson)))
            case PromptsList =>
              noCursor(req) *> F.pure(page("prompts", prompts.map(_.prompt.asJson)))
            case ToolsCall     => meta.fold(missingMeta[JsonObject])(callTool(req, _, emit))
            case ResourcesRead => meta.fold(missingMeta[JsonObject])(readResource(req, _, emit))
            case PromptsGet    => meta.fold(missingMeta[JsonObject])(getPrompt(req, _, emit))
            case other         => fail(McpError.methodNotFound(other))
          }
        }

    /**
     * The per-request `_meta` that replaced `initialize`. `server/discover` is allowed without it, so a
     * client can probe; every other request must carry a version this server implements.
     */
    private def readMeta(req: Request): F[Option[RequestMeta]] =
      RequestMeta.from(req.params) match {
        case None if req.method == Discover => F.pure(None)
        case None                           => missingMeta
        case Some(Left(e))                  => fail(McpError.invalidParams(s"invalid _meta: ${e.getMessage}"))
        case Some(Right(m)) if !Protocol.SupportedVersions.contains(m.protocolVersion) =>
          fail(McpError.unsupportedProtocolVersion(m.protocolVersion, Protocol.SupportedVersions))
        case Some(Right(m)) => F.pure(Some(m))
      }

    private def missingMeta[A]: F[A] =
      fail(
        McpError.invalidParams(s"missing _meta: every request must carry ${Protocol.Meta.ProtocolVersion}")
      )

    private def noCursor(req: Request): F[Unit] =
      // Everything fits in one page, so no cursor this server could have issued exists.
      F.raiseWhen(req.params.contains("cursor"))(McpException(McpError.invalidParams("Invalid cursor")))

    private def resultMeta: JsonObject =
      JsonObject("_meta" -> Json.obj(Protocol.Meta.ServerInfo -> info.asJson))

    private def complete(fields: JsonObject, cache: Option[CachePolicy]): JsonObject =
      fields
        .add("resultType", ResultType.Complete.asJson)
        .deepMerge(cache.fold(JsonObject.empty)(CachePolicy.fields))
        .deepMerge(resultMeta)

    private def reply[A: Encoder](r: Reply[A], cache: Option[CachePolicy]): JsonObject = r match {
      case Reply.Complete(a)    => complete(a.asJson.asObject.getOrElse(JsonObject.empty), cache)
      case Reply.NeedsInput(ir) =>
        ir.asJson.asObject
          .getOrElse(JsonObject.empty)
          .add("resultType", ResultType.InputRequired.asJson)
          .deepMerge(resultMeta)
    }

    private def page(key: String, items: Vector[Json]): JsonObject =
      complete(JsonObject(key -> Json.fromValues(items)), Some(listCache))

    private val discover: JsonObject =
      complete(
        JsonObject(
          "supportedVersions" -> Protocol.SupportedVersions.asJson,
          "capabilities"      -> capabilities.asJson
        ).deepMerge(JsonObject.fromIterable(instructions.map(i => "instructions" -> i.asJson))),
        Some(listCache)
      )

    private def context(req: Request, meta: RequestMeta, binding: String, emit: Notification => F[Unit]) =
      for {
        answers <- F.fromEither(
          InputAnswers.from(req.params).leftMap(e => McpException(McpError.invalidParams(e.getMessage)))
        )
        now     <- F.realTime
        carried <- answers.requestState.fold(F.pure(Vector.empty[(String, Json)])) { s =>
          F.fromEither(state.decode(s, binding, now.toMillis).leftMap(McpException(_)))
        }
        fresh = answers.responses.map(_._1).toSet
      } yield new RequestContext[F](
        req.id,
        req.method,
        meta,
        answers.responses ++ carried.filterNot(a => fresh.contains(a._1)),
        binding,
        state,
        emit
      )

    private def stringParam(req: Request, key: String): F[String] =
      req.params(key).flatMap(_.asString) match {
        case Some(s) => F.pure(s)
        case None    => fail(McpError.invalidParams(s"missing or non-string params.$key"))
      }

    private def callTool(req: Request, meta: RequestMeta, emit: Notification => F[Unit]): F[JsonObject] =
      for {
        name <- stringParam(req, "name")
        t    <- tools
          .find(_.tool.name == name)
          .fold(fail[ServerTool[F]](McpError.invalidParams(s"Unknown tool: $name")))(F.pure)
        args <- req.params("arguments") match {
          case None                            => F.pure(JsonObject.empty)
          case Some(j) if j.isNull             => F.pure(JsonObject.empty)
          case Some(j) if j.asObject.isDefined => F.pure(j.asObject.get)
          case Some(_) => fail[JsonObject](McpError.invalidParams("params.arguments must be an object"))
        }
        ctx <- context(req, meta, s"$ToolsCall:$name", emit)
        out <- t.run(args, ctx).handleErrorWith {
          case e: McpException => F.raiseError(e)
          // A tool that throws is a tool error, not a protocol error: the model gets to read it.
          case e => F.pure(Reply.complete(CallToolResult.error(Option(e.getMessage).getOrElse(e.toString))))
        }
      } yield reply(out, None)

    private def readResource(req: Request, meta: RequestMeta, emit: Notification => F[Unit]): F[JsonObject] =
      for {
        uri <- stringParam(req, "uri")
        ctx <- context(req, meta, s"$ResourcesRead:$uri", emit)
        out <- resources.find(_.resource.uri == uri) match {
          case Some(r) => r.read(ctx)
          case None    =>
            templates.iterator.map(t => t -> t.matches(uri)).collectFirst { case (t, Some(vars)) =>
              t -> vars
            } match {
              case Some((t, vars)) => t.read(uri, vars, ctx)
              // -32602 since 2026-07-28 (SEP-2164); -32002 is retired.
              case None =>
                fail[Reply[List[ResourceContents]]](McpError.invalidParams(s"Resource not found: $uri"))
            }
        }
      } yield reply(out.map(cs => JsonObject("contents" -> cs.asJson)), Some(CachePolicy.noCache))

    private def getPrompt(req: Request, meta: RequestMeta, emit: Notification => F[Unit]): F[JsonObject] =
      for {
        name <- stringParam(req, "name")
        p    <- prompts
          .find(_.prompt.name == name)
          .fold(fail[ServerPrompt[F]](McpError.invalidParams(s"Unknown prompt: $name")))(F.pure)
        args <- F.fromEither(
          req
            .params("arguments")
            .filterNot(_.isNull)
            .fold[Either[McpException, Map[String, String]]](Right(Map.empty))(
              _.as[Map[String, String]]
                .leftMap(_ => McpException(McpError.invalidParams("prompt arguments must be strings")))
            )
        )
        missing = p.prompt.arguments.filter(a => a.required && !args.contains(a.name)).map(_.name)
        _ <- F.raiseWhen(missing.nonEmpty)(
          McpException(McpError.invalidParams(s"Missing required arguments: ${missing.mkString(", ")}"))
        )
        ctx <- context(req, meta, s"$PromptsGet:$name", emit)
        out <- p.get(args, ctx)
      } yield reply(out, None)
  }
}
