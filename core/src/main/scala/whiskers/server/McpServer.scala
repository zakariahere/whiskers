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

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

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
  def tool(name: String): F[Option[Tool]]

  /**
   * Answers one request. `emit` sends request-scoped notifications (progress, and the change notifications of
   * a `subscriptions/listen` stream) before the response; the transport decides how (an SSE event, a stdio
   * line). Never fails: errors become JSON-RPC errors.
   */
  def handle(request: Request, emit: Notification => F[Unit]): F[Response] = handle(request, emit, None)

  /** [[handle]] for a caller the transport has authenticated (see [[AuthInfo]]). */
  def handle(request: Request, emit: Notification => F[Unit], auth: Option[AuthInfo]): F[Response]
}

object McpServer {

  def builder[F[_]: Sync](info: Implementation): Builder[F] =
    new Builder[F](Settings[F](info))

  /** Everything a builder has collected so far. */
  final private case class Settings[F[_]](
      info: Implementation,
      instructions: Option[String] = None,
      tools: Vector[ServerTool[F]] = Vector.empty[ServerTool[F]],
      toolSources: Vector[F[Seq[ServerTool[F]]]] = Vector.empty[F[Seq[ServerTool[F]]]],
      resources: Vector[ServerResource[F]] = Vector.empty[ServerResource[F]],
      resourceSources: Vector[F[Seq[ServerResource[F]]]] = Vector.empty[F[Seq[ServerResource[F]]]],
      templates: Vector[ServerResourceTemplate[F]] = Vector.empty[ServerResourceTemplate[F]],
      prompts: Vector[ServerPrompt[F]] = Vector.empty[ServerPrompt[F]],
      promptSources: Vector[F[Seq[ServerPrompt[F]]]] = Vector.empty[F[Seq[ServerPrompt[F]]]],
      listCache: CachePolicy = CachePolicy.noCache,
      pageSize: Option[Int] = None,
      state: RequestState = RequestState.unsigned,
      notifier: Option[ServerNotifier[F]] = Option.empty[ServerNotifier[F]],
      tasks: Option[TaskManager[F]] = Option.empty[TaskManager[F]],
      skills: Option[SkillRegistry[F]] = Option.empty[SkillRegistry[F]]
  )

  final class Builder[F[_]: Sync] private[McpServer] (s: Settings[F]) {

    /** Guidance for the model about this server as a whole; clients may put it in a system prompt. */
    def withInstructions(i: String): Builder[F] = new Builder(s.copy(instructions = Some(i)))

    def withTool(t: ServerTool[F]): Builder[F] = new Builder(s.copy(tools = s.tools :+ t))

    def tool(t: Tool)(run: (JsonObject, RequestContext[F]) => F[Reply[CallToolResult]]): Builder[F] =
      withTool(ServerTool(t)(run))

    /**
     * Tools computed per request (feature flags, per-tenant plugins, a registry you edit at runtime). Static
     * tools come first; on a name clash the first one wins. Pair with [[withNotifier]] and call
     * `toolsListChanged` when the set changes, so listening clients refetch.
     */
    def withDynamicTools(source: F[Seq[ServerTool[F]]]): Builder[F] =
      new Builder(s.copy(toolSources = s.toolSources :+ source))

    def withResource(r: ServerResource[F]): Builder[F] = new Builder(s.copy(resources = s.resources :+ r))

    /** Resources computed per request; see [[withDynamicTools]]. */
    def withDynamicResources(source: F[Seq[ServerResource[F]]]): Builder[F] =
      new Builder(s.copy(resourceSources = s.resourceSources :+ source))

    def withResourceTemplate(t: ServerResourceTemplate[F]): Builder[F] =
      new Builder(s.copy(templates = s.templates :+ t))

    def withPrompt(p: ServerPrompt[F]): Builder[F] = new Builder(s.copy(prompts = s.prompts :+ p))

    /** Prompts computed per request; see [[withDynamicTools]]. */
    def withDynamicPrompts(source: F[Seq[ServerPrompt[F]]]): Builder[F] =
      new Builder(s.copy(promptSources = s.promptSources :+ source))

    /** `ttlMs`/`cacheScope` on list and discover results. Default: no caching. */
    def withListCache(p: CachePolicy): Builder[F] = new Builder(s.copy(listCache = p))

    /**
     * Splits list results into pages of `n` items, linked by opaque `nextCursor`s. Default: one page with
     * everything, which is fine until a server has hundreds of tools or resources.
     */
    def withPageSize(n: Int): Builder[F] = {
      require(n > 0, "page size must be positive")
      new Builder(s.copy(pageSize = Some(n)))
    }

    /** How MRTR answers are carried across retries. Use [[RequestState.signed]] in production. */
    def withRequestState(st: RequestState): Builder[F] = new Builder(s.copy(state = st))

    /**
     * Enables `subscriptions/listen`: the server advertises `listChanged` (tools, prompts, resources) and
     * resource `subscribe`, and every event published on `n` reaches the listeners that asked for it.
     */
    def withNotifier(n: ServerNotifier[F]): Builder[F] = new Builder(s.copy(notifier = Some(n)))

    /**
     * Enables the Tasks extension (`io.modelcontextprotocol/tasks`): task tools ([[ServerTool.task]]) answer
     * clients that declare it with a task handle, and `tasks/get`, `tasks/update`, `tasks/cancel` are served.
     */
    def withTasks(m: TaskManager[F]): Builder[F] = new Builder(s.copy(tasks = Some(m)))

    /**
     * Enables the Skills extension (`io.modelcontextprotocol/skills`): `skills/list`, `skills/get`, and
     * reading each skill's files as `skill://` resources.
     */
    def withSkills(r: SkillRegistry[F]): Builder[F] = new Builder(s.copy(skills = Some(r)))

    def build: McpServer[F] = {
      def unique(kind: String, names: Seq[String]): Unit = {
        val dups = names.diff(names.distinct).distinct
        require(dups.isEmpty, s"duplicate $kind: ${dups.mkString(", ")}")
      }
      unique("tool names", s.tools.map(_.tool.name))
      unique("prompt names", s.prompts.map(_.prompt.name))
      unique("resource URIs", s.resources.map(_.resource.uri))
      unique("resource templates", s.templates.map(_.template.uriTemplate))
      val stranded = s.tools.filter(_.requiresTask).map(_.tool.name)
      require(
        s.tasks.isDefined || stranded.isEmpty,
        s"tools that require tasks need withTasks: ${stranded.mkString(", ")}"
      )
      new Impl[F](s)
    }
  }

  final private class Impl[F[_]](s: Settings[F])(implicit F: Sync[F]) extends McpServer[F] {

    import Protocol.Method._

    val info: Implementation         = s.info
    val instructions: Option[String] = s.instructions

    private val hasTools = s.tools.nonEmpty || s.toolSources.nonEmpty
    // The Skills extension serves skill files as resources, so it requires the resources capability.
    private val hasResources =
      s.resources.nonEmpty || s.resourceSources.nonEmpty || s.templates.nonEmpty || s.skills.isDefined
    private val hasPrompts = s.prompts.nonEmpty || s.promptSources.nonEmpty
    // Dynamic prompts may bring completers we cannot see yet; answering "no suggestions" is always valid.
    private val hasCompletions =
      s.prompts.exists(_.complete.isDefined) || s.templates.exists(_.complete.isDefined) ||
        s.promptSources.nonEmpty
    private val live = s.notifier.isDefined

    val capabilities: ServerCapabilities = {
      val t =
        if (hasTools) ServerCapabilities.empty.withTools(listChanged = live) else ServerCapabilities.empty
      val r = if (hasResources) t.withResources(subscribe = live, listChanged = live) else t
      val p = if (hasPrompts) r.withPrompts(listChanged = live) else r
      val c = if (hasCompletions) p.withCompletions else p
      val k = s.tasks.fold(c)(_ => c.withExtension(Tasks.ExtensionId))
      s.skills.fold(k)(r => k.withExtension(Skills.ExtensionId, Skills.settings(r.directoryRead)))
    }

    // A method gated behind a capability this server does not advertise is "not found" (-32601).
    private val methods: Set[String] =
      Set(Discover) ++
        (if (hasTools) Set(ToolsList, ToolsCall) else Set.empty) ++
        (if (hasResources) Set(ResourcesList, ResourceTemplatesList, ResourcesRead) else Set.empty) ++
        (if (hasPrompts) Set(PromptsList, PromptsGet) else Set.empty) ++
        (if (hasCompletions) Set(CompletionComplete) else Set.empty) ++
        (if (live) Set(SubscriptionsListen) else Set.empty) ++
        (if (s.tasks.isDefined) Protocol.TaskMethods else Set.empty) ++
        s.skills.fold(Set.empty[String])(r =>
          Set(SkillsList, SkillsGet) ++ (if (r.directoryRead) Set(ResourcesDirectoryRead) else Set.empty)
        )

    // ---- registries ------------------------------------------------------------------------------------

    private def merged[A](static: Vector[A], sources: Vector[F[Seq[A]]])(key: A => String): F[Vector[A]] =
      if (sources.isEmpty) F.pure(static)
      else sources.sequence.map(more => (static ++ more.flatten).distinctBy(key))

    private def allTools: F[Vector[ServerTool[F]]]         = merged(s.tools, s.toolSources)(_.tool.name)
    private def allResources: F[Vector[ServerResource[F]]] =
      merged(s.resources, s.resourceSources)(_.resource.uri)

    /** Each skill's `SKILL.md`, listed among the resources so plain resource browsers find skills too. */
    private def skillResources: F[Vector[Resource]] =
      s.skills.fold(F.pure(Vector.empty[Resource]))(
        _.skills.map(_.map { k =>
          Resource(k.uri, k.name).withMimeType("text/markdown").withDescription(k.description)
        })
      )
    private def allPrompts: F[Vector[ServerPrompt[F]]] = merged(s.prompts, s.promptSources)(_.prompt.name)

    def tool(name: String): F[Option[Tool]] = allTools.map(_.find(_.tool.name == name).map(_.tool))

    // ---- dispatch --------------------------------------------------------------------------------------

    def handle(request: Request, emit: Notification => F[Unit], auth: Option[AuthInfo]): F[Response] =
      route(request, emit, auth)
        .map(result => Success(request.id, result): Response)
        .handleError {
          case McpException(e) => Failure(Some(request.id), e)
          // Cats Effect never hands fatal errors to handleError, so this is every remaining failure.
          case t => Failure(Some(request.id), McpError.internal(Option(t.getMessage).getOrElse(t.toString)))
        }

    private def fail[A](e: McpError): F[A] = F.raiseError(McpException(e))

    private def route(req: Request, emit: Notification => F[Unit], auth: Option[AuthInfo]): F[JsonObject] =
      if (!methods.contains(req.method)) fail(McpError.methodNotFound(req.method))
      else
        readMeta(req).flatMap { meta =>
          def withMeta(f: RequestMeta => F[JsonObject]): F[JsonObject] = meta.fold(missingMeta[JsonObject])(f)
          req.method match {
            case Discover      => F.pure(discover)
            case ToolsList     => allTools.flatMap(ts => page(req, "tools", ts.map(_.tool.asJson)))
            case ResourcesList =>
              (allResources, skillResources)
                .flatMapN((rs, ks) => page(req, "resources", rs.map(_.resource.asJson) ++ ks.map(_.asJson)))
            case ResourceTemplatesList => page(req, "resourceTemplates", s.templates.map(_.template.asJson))
            case PromptsList        => allPrompts.flatMap(ps => page(req, "prompts", ps.map(_.prompt.asJson)))
            case ToolsCall          => withMeta(callTool(req, _, emit, auth))
            case ResourcesRead      => withMeta(readResource(req, _, emit, auth))
            case PromptsGet         => withMeta(getPrompt(req, _, emit, auth))
            case CompletionComplete => withMeta(_ => completeArgument(req))
            case SubscriptionsListen => withMeta(listen(req, _, emit, auth))
            case TasksGet            => withMeta(m => withTask(req, m)((id, mgr) => taskGet(id, mgr, auth)))
            case TasksUpdate => withMeta(m => withTask(req, m)((id, mgr) => taskUpdate(req, id, mgr, auth)))
            case TasksCancel => withMeta(m => withTask(req, m)((id, mgr) => taskCancel(id, mgr, auth)))
            case SkillsList  => withMeta(_ => skillsList(req))
            case SkillsGet   => withMeta(_ => skillsGet(req))
            case ResourcesDirectoryRead => withMeta(_ => directoryRead(req))
            case other                  => fail(McpError.methodNotFound(other))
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

    // ---- results ---------------------------------------------------------------------------------------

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

    private val discover: JsonObject =
      complete(
        JsonObject(
          "supportedVersions" -> Protocol.SupportedVersions.asJson,
          "capabilities"      -> capabilities.asJson
        ).deepMerge(JsonObject.fromIterable(instructions.map(i => "instructions" -> i.asJson))),
        Some(s.listCache)
      )

    // ---- pagination ------------------------------------------------------------------------------------

    /**
     * One page of a list. A cursor is the list's name and an offset, base64url-encoded: opaque to clients
     * (the spec says they must not parse it) and still stateless, so any instance can serve the next page.
     */
    private def page(
        req: Request,
        key: String,
        items: Vector[Json],
        list: Option[String] = None
    ): F[JsonObject] =
      offset(req, list.getOrElse(key)).map { from =>
        val (slice, next) = s.pageSize match {
          case None    => (items, None)
          case Some(n) =>
            val end = from + n
            (
              items.slice(from, end),
              if (end < items.size) Some(Cursor.encode(list.getOrElse(key), end)) else None
            )
        }
        complete(
          JsonObject(key -> Json.fromValues(slice))
            .deepMerge(JsonObject.fromIterable(next.map(c => "nextCursor" -> c.asJson))),
          Some(s.listCache)
        )
      }

    private def offset(req: Request, key: String): F[Int] =
      req.params("cursor").filterNot(_.isNull) match {
        case None    => F.pure(0)
        case Some(c) =>
          val decoded = for {
            _   <- s.pageSize // no paging: no cursor this server could have issued exists
            raw <- c.asString
            off <- Cursor.decode(key, raw)
          } yield off
          decoded.fold(fail[Int](McpError.invalidParams("Invalid cursor")))(F.pure)
      }

    // ---- tools, resources, prompts ---------------------------------------------------------------------

    private def context(
        req: Request,
        meta: RequestMeta,
        binding: String,
        emit: Notification => F[Unit],
        auth: Option[AuthInfo]
    ) =
      for {
        answers <- F.fromEither(
          InputAnswers.from(req.params).leftMap(e => McpException(McpError.invalidParams(e.getMessage)))
        )
        now     <- F.realTime
        carried <- answers.requestState.fold(F.pure(Vector.empty[(String, Json)])) { st =>
          F.fromEither(s.state.decode(st, binding, now.toMillis).leftMap(McpException(_)))
        }
        fresh = answers.responses.map(_._1).toSet
      } yield new RequestContext[F](
        req.id,
        req.method,
        meta,
        answers.responses ++ carried.filterNot(a => fresh.contains(a._1)),
        binding,
        s.state,
        emit,
        auth
      )

    private def stringParam(req: Request, key: String): F[String] =
      req.params(key).flatMap(_.asString) match {
        case Some(v) => F.pure(v)
        case None    => fail(McpError.invalidParams(s"missing or non-string params.$key"))
      }

    private def callTool(
        req: Request,
        meta: RequestMeta,
        emit: Notification => F[Unit],
        auth: Option[AuthInfo]
    ): F[JsonObject] =
      for {
        name <- stringParam(req, "name")
        t    <- allTools.flatMap(
          _.find(_.tool.name == name)
            .fold(fail[ServerTool[F]](McpError.invalidParams(s"Unknown tool: $name")))(
              F.pure
            )
        )
        args <- req.params("arguments") match {
          case None                            => F.pure(JsonObject.empty)
          case Some(j) if j.isNull             => F.pure(JsonObject.empty)
          case Some(j) if j.asObject.isDefined => F.pure(j.asObject.get)
          case Some(_) => fail[JsonObject](McpError.invalidParams("params.arguments must be an object"))
        }
        ctx <- context(req, meta, s"$ToolsCall:$name", emit, auth)
        out <- (t.task, s.tasks) match {
          // Only for a client that declared the extension on this very request, as the spec requires.
          case (Some(body), Some(mgr)) if meta.clientCapabilities.supportsExtension(Tasks.ExtensionId) =>
            mgr.start(ctx, body(args, _)).map { handle =>
              Task.fields(handle).add("resultType", ResultType.Task.asJson).deepMerge(resultMeta)
            }
          case _ =>
            t.run(args, ctx)
              .handleErrorWith {
                case e: McpException => F.raiseError(e)
                // A tool that throws is a tool error, not a protocol error: the model gets to read it.
                case e =>
                  F.pure(Reply.complete(CallToolResult.error(Option(e.getMessage).getOrElse(e.toString))))
              }
              .map(reply(_, None))
        }
      } yield out

    private def readResource(
        req: Request,
        meta: RequestMeta,
        emit: Notification => F[Unit],
        auth: Option[AuthInfo]
    ): F[JsonObject] =
      for {
        uri    <- stringParam(req, "uri")
        ctx    <- context(req, meta, s"$ResourcesRead:$uri", emit, auth)
        direct <- allResources.map(_.find(_.resource.uri == uri))
        out    <- direct match {
          case Some(r) => r.read(ctx)
          case None    =>
            s.templates.iterator.map(t => t -> t.matches(uri)).collectFirst { case (t, Some(vars)) =>
              t -> vars
            } match {
              case Some((t, vars)) => t.read(uri, vars, ctx)
              case None            =>
                s.skills.fold(F.pure(Option.empty[ResourceContents]))(_.read(uri)).flatMap {
                  case Some(c) => F.pure(Reply.complete(List(c)))
                  // -32602 since 2026-07-28 (SEP-2164); -32002 is retired.
                  case None =>
                    fail[Reply[List[ResourceContents]]](McpError.invalidParams(s"Resource not found: $uri"))
                }
            }
        }
      } yield reply(out.map(cs => JsonObject("contents" -> cs.asJson)), Some(CachePolicy.noCache))

    private def getPrompt(
        req: Request,
        meta: RequestMeta,
        emit: Notification => F[Unit],
        auth: Option[AuthInfo]
    ): F[JsonObject] =
      for {
        name <- stringParam(req, "name")
        p    <- findPrompt(name)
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
        ctx <- context(req, meta, s"$PromptsGet:$name", emit, auth)
        out <- p.get(args, ctx)
      } yield reply(out, None)

    private def findPrompt(name: String): F[ServerPrompt[F]] =
      allPrompts.flatMap(
        _.find(_.prompt.name == name)
          .fold(fail[ServerPrompt[F]](McpError.invalidParams(s"Unknown prompt: $name")))(
            F.pure
          )
      )

    // ---- completion/complete ---------------------------------------------------------------------------

    private def completeArgument(req: Request): F[JsonObject] =
      for {
        cr <- F.fromEither(
          Json
            .fromJsonObject(req.params)
            .as[CompleteRequest]
            .leftMap(e =>
              McpException(McpError.invalidParams(s"invalid completion request: ${e.getMessage}"))
            )
        )
        completer <- cr.ref match {
          case CompletionRef.PromptRef(name)  => findPrompt(name).map(_.complete)
          case CompletionRef.ResourceRef(uri) =>
            s.templates.find(_.template.uriTemplate == uri) match {
              case Some(t) => F.pure(t.complete)
              case None    =>
                allResources.flatMap { rs =>
                  // A plain resource has no variables to complete: a valid reference with nothing to offer.
                  if (rs.exists(_.resource.uri == uri)) F.pure(Option.empty[CompleteRequest => F[Completion]])
                  else
                    fail[Option[CompleteRequest => F[Completion]]](
                      McpError.invalidParams(s"Unknown resource template: $uri")
                    )
                }
            }
        }
        out <- completer.fold(F.pure(Completion.empty))(_(cr))
      } yield complete(JsonObject("completion" -> out.asJson), None)

    // ---- subscriptions/listen --------------------------------------------------------------------------

    /**
     * A long-lived request: acknowledge, then forward matching change events as notifications on this
     * request's stream until the notifier closes (graceful end: the result) or the client goes away
     * (cancellation: no result at all).
     */
    private def listen(
        req: Request,
        meta: RequestMeta,
        emit: Notification => F[Unit],
        auth: Option[AuthInfo]
    ): F[JsonObject] =
      for {
        notifier <- s.notifier.fold(fail[ServerNotifier[F]](McpError.methodNotFound(SubscriptionsListen)))(
          F.pure
        )
        filter <- req.params("notifications") match {
          case None    => fail[SubscriptionFilter](McpError.invalidParams("missing params.notifications"))
          case Some(j) =>
            F.fromEither(
              j.as[SubscriptionFilter]
                .leftMap(e =>
                  McpException(McpError.invalidParams(s"invalid notifications filter: ${e.getMessage}"))
                )
            )
        }
        _ <- F.raiseWhen(
          filter.taskIds.nonEmpty && !meta.clientCapabilities.supportsExtension(Tasks.ExtensionId)
        )(McpException(McpError.missingClientCapability(Tasks.capability)))
        // Only this caller's own, live tasks: someone else's task id gets nothing, not even a refusal.
        mine <- s.tasks.fold(F.pure(Set.empty[String]))(_.owned(filter.taskIds, auth))
        // Acknowledge only what this server can actually send.
        agreed = filter.restrictTo(hasTools, hasPrompts, hasResources, subscribe = hasResources, task = mine)
        subId  = JsonObject("_meta" -> ChangeEvent.subscriptionMeta(req.id).asJson)
        ack    = Notification(
          SubscriptionsAcked,
          Some(JsonObject("notifications" -> agreed.asJson).deepMerge(subId))
        )
        _ <- notifier.subscribe.use { events =>
          // Subscribed before the acknowledgement goes out, so nothing published after it can be missed.
          emit(ack) *> events
            .filter(agreed.accepts)
            .evalMap(e => emit(ChangeEvent.toNotification(e, req.id)))
            .compile
            .drain
        }
      } yield complete(subId, None)

    // ---- tasks extension -------------------------------------------------------------------------------

    /** Common checks of the `tasks/` methods: the extension declared on this very request, and a `taskId`. */
    private def withTask(req: Request, meta: RequestMeta)(
        f: (String, TaskManager[F]) => F[JsonObject]
    ): F[JsonObject] =
      for {
        mgr <- s.tasks.fold(fail[TaskManager[F]](McpError.methodNotFound(req.method)))(F.pure)
        _   <- F.raiseUnless(meta.clientCapabilities.supportsExtension(Tasks.ExtensionId))(
          McpException(McpError.missingClientCapability(Tasks.capability))
        )
        id  <- stringParam(req, "taskId")
        out <- f(id, mgr)
      } yield out

    // Unknown, expired and other callers' tasks look the same, so task ids leak nothing.
    private def unknownTask[A](id: String): F[A] = fail(McpError.invalidParams(s"Unknown task: $id"))

    private def taskGet(id: String, mgr: TaskManager[F], auth: Option[AuthInfo]): F[JsonObject] =
      mgr.get(id, auth).flatMap {
        case Some(d) => F.pure(complete(d.asJson.asObject.getOrElse(JsonObject.empty), None))
        case None    => unknownTask(id)
      }

    private def taskUpdate(
        req: Request,
        id: String,
        mgr: TaskManager[F],
        auth: Option[AuthInfo]
    ): F[JsonObject] =
      for {
        responses <- req.params("inputResponses") match {
          case Some(j) =>
            F.fromEither(
              j.as(TaskManager.responses).leftMap(e => McpException(McpError.invalidParams(e.getMessage)))
            )
          case None => fail[Vector[(String, Json)]](McpError.invalidParams("missing params.inputResponses"))
        }
        known <- mgr.update(id, auth, responses)
        _     <- if (known) F.unit else unknownTask[Unit](id)
      } yield complete(JsonObject.empty, None)

    private def taskCancel(id: String, mgr: TaskManager[F], auth: Option[AuthInfo]): F[JsonObject] =
      mgr
        .cancel(id, auth)
        .flatMap(known => if (known) F.pure(complete(JsonObject.empty, None)) else unknownTask(id))

    // ---- skills extension ------------------------------------------------------------------------------

    private def skills: F[SkillRegistry[F]] =
      s.skills.fold(fail[SkillRegistry[F]](McpError.methodNotFound(SkillsList)))(F.pure)

    private def skillsList(req: Request): F[JsonObject] =
      skills.flatMap(_.skills).flatMap(ks => page(req, "skills", ks.map(_.asJson)))

    private def skillsGet(req: Request): F[JsonObject] =
      for {
        uri   <- stringParam(req, "uri")
        found <- skills.flatMap(_.skill(uri))
        skill <- found.fold(fail[Skill](McpError.invalidParams(s"Unknown skill: $uri")))(F.pure)
      } yield complete(JsonObject("skill" -> skill.asJson), Some(s.listCache))

    private def directoryRead(req: Request): F[JsonObject] =
      for {
        uri      <- stringParam(req, "uri")
        children <- skills.flatMap(_.directory(uri))
        listing  <- children.fold(fail[Vector[Resource]](McpError.invalidParams(s"Not a directory: $uri")))(
          F.pure
        )
        // Its own cursor namespace: a resources/list cursor must not page a directory.
        out <- page(req, "resources", listing.map(_.asJson), list = Some("directory"))
      } yield out
  }

  /** Opaque, stateless pagination cursors: `base64url("<list>:<offset>")`. */
  private object Cursor {
    private val enc = Base64.getUrlEncoder.withoutPadding
    private val dec = Base64.getUrlDecoder

    def encode(list: String, offset: Int): String = enc.encodeToString(s"$list:$offset".getBytes(UTF_8))

    def decode(list: String, cursor: String): Option[Int] =
      scala.util.Try(new String(dec.decode(cursor), UTF_8)).toOption.flatMap { s =>
        s.split(':') match {
          case Array(l, off) if l == list => off.toIntOption.filter(_ >= 0)
          case _                          => None
        }
      }
  }
}
