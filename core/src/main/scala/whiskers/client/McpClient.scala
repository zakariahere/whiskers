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

package whiskers.client

import cats.effect.{Async, Deferred, Ref, Resource => CatsResource}
import cats.effect.syntax.all._
import cats.effect.std.Queue
import cats.syntax.all._
import fs2.Stream
import io.circe.syntax._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Response, Success}

import scala.concurrent.duration._

/**
 * An MCP client. There is no session to open: every call carries its own `_meta` (protocol version, client
 * info, capabilities), so a client is ready as soon as it has a transport.
 *
 * `input_required` results are handled for you: the [[InputHandler]] answers them and the call is retried (a
 * new request id each time) until the server completes or `maxRounds` is reached.
 *
 * '''Legacy servers.''' Before its first request the client probes with `server/discover`. A server that
 * answers (or answers with a 2026-07-28 error) is modern; anything else means an `initialize`-era server
 * (2024-11-05 to 2025-11-25), and the client performs the old handshake once and speaks that version from
 * then on: same API, with the server's own requests answered by the [[InputHandler]]. See [[protocolEra]].
 */
final class McpClient[F[_]] private (
    transport: ClientTransport[F],
    val clientInfo: Implementation,
    baseCapabilities: ClientCapabilities,
    inputHandler: InputHandler[F],
    onNotification: Notification => F[Unit],
    maxRounds: Int,
    eraProbe: Option[FiniteDuration],
    taskPoll: FiniteDuration,
    shared: McpClient.Shared[F]
)(implicit F: Async[F]) {

  import McpClient.Era

  private def ids       = shared.ids
  private def toolCache = shared.toolCache

  private def copy(
      baseCapabilities: ClientCapabilities = baseCapabilities,
      inputHandler: InputHandler[F] = inputHandler,
      onNotification: Notification => F[Unit] = onNotification,
      maxRounds: Int = maxRounds,
      eraProbe: Option[FiniteDuration] = eraProbe,
      taskPoll: FiniteDuration = taskPoll
  ): McpClient[F] =
    new McpClient[F](
      transport,
      clientInfo,
      baseCapabilities,
      inputHandler,
      onNotification,
      maxRounds,
      eraProbe,
      taskPoll,
      shared
    )

  def withInputHandler(h: InputHandler[F]): McpClient[F]                = copy(inputHandler = h)
  def withCapabilities(c: ClientCapabilities): McpClient[F]             = copy(baseCapabilities = c)
  def withNotificationHandler(f: Notification => F[Unit]): McpClient[F] = copy(onNotification = f)
  def withMaxRounds(n: Int): McpClient[F]                               = copy(maxRounds = n)

  /**
   * How long the first `server/discover` probe may take before the server is taken for a legacy one (some
   * never answer requests sent before `initialize`). Default: 10 seconds.
   */
  def withEraProbeTimeout(d: FiniteDuration): McpClient[F] = copy(eraProbe = Some(d))

  /** Skips the probe and assumes a 2026-07-28 server, for when you know what you are talking to. */
  def assumeModern: McpClient[F] = copy(eraProbe = None)

  /**
   * Declares the Tasks extension (`io.modelcontextprotocol/tasks`): the server may then answer `tools/call`
   * with a task handle. [[callTool]] still returns the result: it polls `tasks/get` (every `pollIntervalMs`
   * the server suggests, else `defaultPollInterval`) and answers `input_required` with the [[InputHandler]].
   * Use [[startTool]] to get the handle instead.
   */
  def withTasks(defaultPollInterval: FiniteDuration = 1.second): McpClient[F] =
    copy(baseCapabilities = baseCapabilities.withExtension(Tasks.ExtensionId), taskPoll = defaultPollInterval)

  /** What this client declares on every request. */
  def capabilities: ClientCapabilities = inputHandler.capabilities(baseCapabilities)

  // ---- low level --------------------------------------------------------------------------------------

  /** Sends one request (adding `_meta`) and returns the raw result object, or raises [[McpException]]. */
  def request(method: String, params: JsonObject, paramHeaders: List[(String, String)] = Nil): F[JsonObject] =
    send(method, params, paramHeaders, onNotification)

  private def send(
      method: String,
      params: JsonObject,
      paramHeaders: List[(String, String)],
      onNotification: Notification => F[Unit]
  ): F[JsonObject] =
    protocolEra.flatMap {
      case Era.Modern         => sendModern(method, params, paramHeaders, onNotification)
      case legacy: Era.Legacy => sendLegacy(legacy, method, params, paramHeaders, onNotification)
    }

  private def sendModern(
      method: String,
      params: JsonObject,
      paramHeaders: List[(String, String)],
      onNotification: Notification => F[Unit]
  ): F[JsonObject] =
    nextId.flatMap { id =>
      val meta =
        RequestMeta(Protocol.Version, capabilities).withClientInfo(clientInfo).withProgressToken(id.asJson)
      exchange(Request(id, method, params.add("_meta", meta.asJson)), paramHeaders, onNotification)
    }

  private def nextId: F[RequestId] = ids.getAndUpdate(_ + 1).map(RequestId(_))

  private def exchange(
      req: Request,
      headers: List[(String, String)],
      onNotification: Notification => F[Unit]
  ): F[JsonObject] =
    transport.request(req, headers, onNotification).flatMap {
      case Success(_, result) => F.pure(result)
      case Failure(_, error)  => F.raiseError[JsonObject](McpException(error))
    }

  // ---- protocol era -----------------------------------------------------------------------------------

  /**
   * Which generation of MCP the server speaks, found out by the probe that runs before the first request
   * (only once, however many requests race for it). [[assumeModern]] skips the probe.
   */
  def protocolEra: F[McpClient.Era] =
    eraProbe match {
      case None          => F.pure(Era.Modern)
      case Some(timeout) =>
        Deferred[F, Either[Throwable, Era]].flatMap { mine =>
          shared.era.modify {
            case known @ Some(d) => known -> d.get.rethrow
            case None            =>
              val run = probe(timeout).attempt.flatTap(r => mine.complete(r).void).flatMap {
                case Right(era) => F.pure(era)
                case Left(e)    => shared.era.set(None) *> F.raiseError[Era](e) // a later call may retry
              }
              Some(mine) -> run.onCancel(
                mine.complete(Left(McpException(McpError.internal("era probe cancelled")))).void *>
                  shared.era.set(None)
              )
          }.flatten
        }
    }

  /**
   * `server/discover` with our version in `_meta`: an answer, or a 2026-07-28 error, means modern. Anything
   * else (another error code, a non-JSON-RPC reply, silence) means legacy. The spec forbids keying this to
   * one error code: legacy servers answer unknown pre-`initialize` requests in many ways, or not at all.
   */
  private def probe(timeout: FiniteDuration): F[Era] =
    sendModern(Protocol.Method.Discover, JsonObject.empty, Nil, _ => F.unit)
      .timeout(timeout)
      .attempt
      .flatMap {
        case Right(_)                                                               => F.pure(Era.Modern)
        case Left(McpException(e)) if e.code == McpError.UnsupportedProtocolVersion =>
          // Modern, but on another modern revision: falling back to initialize would be wrong.
          F.raiseError(McpException(e.copy(message = s"${e.message}; whiskers speaks ${Protocol.Version}")))
        case Left(McpException(e)) if McpClient.ModernErrors.contains(e.code) => F.pure(Era.Modern)
        case Left(fatal: ClientTransport.Fatal)                               => F.raiseError(fatal)
        case Left(_)                                                          => initializeLegacy
      }

  /** The 2025 handshake: `initialize`, then `notifications/initialized`. */
  private def initializeLegacy: F[Era] =
    for {
      _  <- transport.onServerRequest(answerLegacy)
      id <- nextId
      params = JsonObject(
        "protocolVersion" -> Protocol.LegacyVersions.head.asJson,
        "capabilities"    -> capabilities.asJson,
        "clientInfo"      -> clientInfo.asJson
      )
      result  <- exchange(Request(id, Protocol.Method.Initialize, params), Nil, onNotification)
      version <- result("protocolVersion").flatMap(_.asString) match {
        case Some(v) if Protocol.LegacyVersions.contains(v) => F.pure(v)
        case other                                          =>
          val speaks = (Protocol.Version :: Protocol.LegacyVersions).mkString(", ")
          F.raiseError[String](
            McpException(
              McpError.internal(
                s"initialize answered with protocol version ${other.getOrElse("(none)")}; whiskers speaks $speaks"
              )
            )
          )
      }
      _ <- transport.notify(
        Notification(Protocol.Method.Initialized, None),
        List(Protocol.Header.ProtocolVersion -> version)
      )
    } yield {
      // What `server/discover` would have said, so `discover` works the same against both eras.
      val discover = JsonObject(
        "supportedVersions" -> List(version).asJson,
        "capabilities"      -> result("capabilities").getOrElse(Json.obj()),
        "resultType"        -> ResultType.Complete.asJson,
        "_meta"             -> Json.obj(Protocol.Meta.ServerInfo -> result("serverInfo").getOrElse(Json.Null))
      ).deepMerge(JsonObject.fromIterable(result("instructions").map("instructions" -> _)))
      Era.Legacy(version, discover)
    }

  private def sendLegacy(
      era: Era.Legacy,
      method: String,
      params: JsonObject,
      paramHeaders: List[(String, String)],
      onNotification: Notification => F[Unit]
  ): F[JsonObject] =
    method match {
      case Protocol.Method.Discover            => F.pure(era.discover)
      case Protocol.Method.SubscriptionsListen =>
        F.raiseError(
          McpException(
            McpError.methodNotFound(s"${Protocol.Method.SubscriptionsListen} (server speaks ${era.version})")
          )
        )
      case _ =>
        // The handler of the copy making this call answers the server's requests (sampling, elicitation...).
        transport.onServerRequest(answerLegacy) *> nextId.flatMap { id =>
          // 2025 requests carry only the progress token in `_meta`; the version rides in the HTTP header.
          val legacyParams = params.add("_meta", Json.obj(Protocol.Meta.ProgressToken -> id.asJson))
          exchange(
            Request(id, method, legacyParams),
            paramHeaders :+ (Protocol.Header.ProtocolVersion -> era.version),
            onNotification
          )
        }
    }

  /** Answers a legacy server's own request with the [[InputHandler]]: the pre-MRTR way to ask for input. */
  private def answerLegacy(r: Request): F[Response] =
    (r.method match {
      case Protocol.Method.Ping => F.pure(JsonObject.empty)
      case Protocol.Method.ElicitationCreate | Protocol.Method.SamplingCreateMessage |
          Protocol.Method.RootsList =>
        inputHandler.answer(InputRequest(r.method, r.params)).map(_.asObject.getOrElse(JsonObject.empty))
      case other => F.raiseError[JsonObject](McpException(McpError.methodNotFound(other)))
    }).attempt.map {
      case Right(result)         => Success(r.id, result): Response
      case Left(McpException(e)) => Failure(Some(r.id), e)
      case Left(e) => Failure(Some(r.id), McpError.internal(Option(e.getMessage).getOrElse(e.toString)))
    }

  // ---- discovery and lists ----------------------------------------------------------------------------

  /** Versions, capabilities and instructions. Optional: nothing else needs it to have been called. */
  def discover: F[DiscoverResult] =
    request(Protocol.Method.Discover, JsonObject.empty).flatMap(as[DiscoverResult])

  /**
   * Every tool, following cursors, cached for the `ttlMs` the server allows. Over HTTP, tools whose
   * `x-mcp-header` annotations are invalid are dropped, as the spec requires.
   */
  def listTools: F[List[Tool]] =
    F.realTime.map(_.toMillis).flatMap { now =>
      toolCache.get.flatMap {
        case Some((expires, tools)) if now < expires => F.pure(tools)
        case _                                       =>
          listAll[Tool](Protocol.Method.ToolsList, "tools").flatMap { case (tools, cache) =>
            val usable =
              if (transport.usesParamHeaders)
                tools.filter(t => McpHeaders.paramHeaders(t.inputSchema).isRight)
              else tools
            toolCache.set(Some((now + cache.ttlMs, usable))).as(usable)
          }
      }
    }

  def listResources: F[List[Resource]] =
    listAll[Resource](Protocol.Method.ResourcesList, "resources").map(_._1)

  def listResourceTemplates: F[List[ResourceTemplate]] =
    listAll[ResourceTemplate](Protocol.Method.ResourceTemplatesList, "resourceTemplates").map(_._1)

  def listPrompts: F[List[Prompt]] = listAll[Prompt](Protocol.Method.PromptsList, "prompts").map(_._1)

  /** One page; `cursor` comes from the previous page's `nextCursor`. */
  def listPage[A: Decoder](method: String, key: String, cursor: Option[String]): F[Page[A]] =
    request(method, JsonObject.fromIterable(cursor.map(c => "cursor" -> c.asJson))).flatMap { obj =>
      for {
        items <- decodeField[List[A]](obj, key)
        next = obj("nextCursor").flatMap(_.asString)
      } yield Page(items, next, CachePolicy.from(obj))
    }

  private def listAll[A: Decoder](
      method: String,
      key: String,
      params: JsonObject = JsonObject.empty
  ): F[(List[A], CachePolicy)] = {
    def go(cursor: Option[String], acc: List[A], cache: Option[CachePolicy]): F[(List[A], CachePolicy)] =
      request(method, params.deepMerge(JsonObject.fromIterable(cursor.map(c => "cursor" -> c.asJson))))
        .flatMap { obj =>
          decodeField[List[A]](obj, key).flatMap { items =>
            val policy = CachePolicy.from(obj)
            // Several pages: the shortest freshness wins.
            val merged = cache.fold(policy)(c => if (c.ttlMs <= policy.ttlMs) c else policy)
            obj("nextCursor").flatMap(_.asString) match {
              case Some(next) => go(Some(next), acc ++ items, Some(merged))
              case None       => F.pure((acc ++ items, merged))
            }
          }
        }
    go(None, Nil, None)
  }

  // ---- skills (extension) -----------------------------------------------------------------------------

  /**
   * Every skill the server publishes (`skills/list`, Skills extension). Read a skill's files with
   * [[readResource]], and check each against its entry's `digest` and `size` before use (see
   * [[whiskers.Skill.verify]]).
   */
  def listSkills: F[List[Skill]] = listAll[Skill](Protocol.Method.SkillsList, "skills").map(_._1)

  /** The entry of the skill whose `SKILL.md` is `uri` (`skills/get`), listed or not. */
  def getSkill(uri: String): F[Skill] =
    request(Protocol.Method.SkillsGet, JsonObject("uri" -> uri.asJson))
      .flatMap(decodeField[Skill](_, "skill"))

  /**
   * The direct children of a directory resource (`resources/directory/read`): files, and subdirectories with
   * `mimeType` `inode/directory`. Only for servers whose skills extension says `directoryRead: true`.
   */
  def readDirectory(uri: String): F[List[Resource]] =
    listAll[Resource](Protocol.Method.ResourcesDirectoryRead, "resources", JsonObject("uri" -> uri.asJson))
      .map(_._1)

  // ---- completion -------------------------------------------------------------------------------------

  /** Suggestions for an argument of a prompt or resource template, as the user types it. */
  def complete(request: CompleteRequest): F[Completion] =
    this
      .request(Protocol.Method.CompletionComplete, request.asJson.asObject.getOrElse(JsonObject.empty))
      .flatMap(decodeField[Completion](_, "completion"))

  def complete(
      ref: CompletionRef,
      argument: String,
      value: String,
      context: Map[String, String] = Map.empty
  ): F[Completion] =
    complete(CompleteRequest(ref, argument, value, context))

  // ---- subscriptions/listen ---------------------------------------------------------------------------

  /**
   * Opens a `subscriptions/listen` stream. The resource is ready once the server has acknowledged it;
   * [[Subscription.acknowledged]] says which of the requested kinds the server agreed to send. Releasing the
   * resource closes the stream (on HTTP the connection, on stdio a `notifications/cancelled`).
   *
   * `events` ends when the server ends the subscription gracefully, and fails if the connection breaks; in
   * both cases open a new one to keep listening. A `ToolsListChanged` event also drops the cached tool list.
   */
  def listen(filter: SubscriptionFilter): CatsResource[F, Subscription[F]] =
    for {
      queue <- CatsResource.eval(Queue.unbounded[F, Option[Either[Throwable, ChangeEvent]]])
      ack   <- CatsResource.eval(Deferred[F, Either[Throwable, SubscriptionFilter]])
      onEvent = (n: Notification) =>
        if (n.method == Protocol.Method.SubscriptionsAcked) {
          val agreed = n.params.flatMap(_("notifications")).flatMap(_.as[SubscriptionFilter].toOption)
          ack.complete(Right(agreed.getOrElse(SubscriptionFilter.empty))).void
        } else
          ChangeEvent.fromNotification(n).traverse_ { e =>
            F.whenA(e == ChangeEvent.ToolsListChanged)(toolCache.set(None)) *> queue.offer(Some(Right(e)))
          }
      run = send(
        Protocol.Method.SubscriptionsListen,
        JsonObject("notifications" -> filter.asJson),
        Nil,
        onEvent
      ).attempt.flatMap {
        case Right(_) => ack.complete(Right(SubscriptionFilter.empty)) *> queue.offer(None)
        case Left(e)  => ack.complete(Left(e)) *> queue.offer(Some(Left(e)))
      }
      _      <- run.background
      agreed <- CatsResource.eval(ack.get.rethrow)
    } yield new Subscription[F](agreed, Stream.fromQueueNoneTerminated(queue).rethrow)

  // ---- calls that may need input (MRTR) ---------------------------------------------------------------

  /**
   * Calls a tool, answering any `input_required` rounds with the [[InputHandler]]. If the server runs the
   * call as a task (see [[withTasks]]), waits for the task and returns its result.
   */
  def callTool(name: String, arguments: JsonObject = JsonObject.empty): F[CallToolResult] =
    startTool(name, arguments).flatMap(_.fold(awaitTask, F.pure))

  /**
   * Calls a tool, but returns the task handle (`Left`) when the server chose to run the call as a task;
   * follow it with [[awaitTask]], [[getTask]] or a `subscriptions/listen` on its id. Persist the id to resume
   * after a restart: tasks outlive the request that created them.
   */
  def startTool(name: String, arguments: JsonObject = JsonObject.empty): F[Either[Task, CallToolResult]] =
    rounds(toolRound(name, arguments, _))

  /** One round of `tools/call`: the final result, or what the server needs before it can finish. */
  def callToolOnce(name: String, arguments: JsonObject, answers: InputAnswers): F[Reply[CallToolResult]] =
    toolRound(name, arguments, answers).flatMap(_.traverse(_.fold(awaitTask, F.pure)))

  private def toolRound(
      name: String,
      arguments: JsonObject,
      answers: InputAnswers
  ): F[Reply[Either[Task, CallToolResult]]] = {
    val params = JsonObject("name" -> name.asJson, "arguments" -> arguments.asJson)
      .deepMerge(InputAnswers.toParams(answers))
    val send = paramHeadersFor(name, arguments).flatMap(h => request(Protocol.Method.ToolsCall, params, h))
    send
      .recoverWith {
        // The tool's schema may have changed since we cached it: refresh once and retry (SHOULD).
        case McpException(e) if e.code == McpError.HeaderMismatch && transport.usesParamHeaders =>
          toolCache.set(None) *> send
      }
      .flatMap { obj =>
        if (ResultType.of(obj) == ResultType.Task) as[Task](obj).map(t => Reply.complete(Left(t)))
        else reply[CallToolResult](obj).map(_.map(Right(_)))
      }
  }

  // ---- tasks (extension) ------------------------------------------------------------------------------

  private def taskParams(taskId: String): JsonObject = JsonObject("taskId" -> taskId.asJson)

  /** The task's current state (`tasks/get`). */
  def getTask(taskId: String): F[DetailedTask] =
    request(Protocol.Method.TasksGet, taskParams(taskId)).flatMap(as[DetailedTask])

  /** Answers some of a task's outstanding `inputRequests` (`tasks/update`). */
  def updateTask(taskId: String, responses: Vector[(String, Json)]): F[Unit] =
    request(
      Protocol.Method.TasksUpdate,
      taskParams(taskId).add("inputResponses", Json.fromFields(responses))
    ).void

  /** Asks the server to stop a task (`tasks/cancel`). Cooperative: the task may still finish. */
  def cancelTask(taskId: String): F[Unit] = request(Protocol.Method.TasksCancel, taskParams(taskId)).void

  /**
   * Polls a task until it ends: its tool result once `completed`, the JSON-RPC error once `failed`, an error
   * once `cancelled`. `input_required` is answered with the [[InputHandler]], each key only once. Cancelling
   * the waiting fiber also cancels the task on the server.
   */
  def awaitTask(task: Task): F[CallToolResult] = {
    def pause(t: Task): F[Unit] = F.sleep(t.pollIntervalMs.fold(taskPoll)(_.millis))
    def go(current: Task, answered: Set[String]): F[CallToolResult] =
      getTask(current.taskId).flatMap { d =>
        d.status match {
          case TaskStatus.Completed => as[CallToolResult](d.result.getOrElse(JsonObject.empty))
          case TaskStatus.Failed    =>
            F.raiseError(McpException(d.error.getOrElse(McpError.internal(s"task ${d.taskId} failed"))))
          case TaskStatus.Cancelled =>
            val why = d.task.statusMessage.fold("")(m => s": $m")
            F.raiseError(McpException(McpError.internal(s"task ${d.taskId} was cancelled$why")))
          case TaskStatus.InputRequired =>
            // Polls are eventually consistent: never put the same question to the user twice.
            val fresh = d.inputRequests.filterNot { case (k, _) => answered.contains(k) }
            if (fresh.isEmpty) pause(d.task) *> go(d.task, answered)
            else
              fresh
                .traverse { case (k, r) => inputHandler.answer(r).map(k -> _) }
                .flatMap(updateTask(d.taskId, _)) *> go(d.task, answered ++ fresh.map(_._1))
          case TaskStatus.Working => pause(d.task) *> go(d.task, answered)
        }
      }
    (pause(task) *> go(task, Set.empty)).onCancel(cancelTask(task.taskId).attempt.void)
  }

  def readResource(uri: String): F[List[ResourceContents]] =
    rounds { answers =>
      val params = JsonObject("uri" -> uri.asJson).deepMerge(InputAnswers.toParams(answers))
      request(Protocol.Method.ResourcesRead, params).flatMap(obj =>
        reply[JsonObject](obj).flatMap(_.traverse(o => decodeField[List[ResourceContents]](o, "contents")))
      )
    }

  def getPrompt(name: String, arguments: Map[String, String] = Map.empty): F[GetPromptResult] =
    rounds { answers =>
      val params = JsonObject("name" -> name.asJson, "arguments" -> arguments.asJson)
        .deepMerge(InputAnswers.toParams(answers))
      request(Protocol.Method.PromptsGet, params).flatMap(reply[GetPromptResult])
    }

  private def rounds[A](once: InputAnswers => F[Reply[A]]): F[A] = {
    def go(round: Int, answers: InputAnswers): F[A] =
      once(answers).flatMap {
        case Reply.Complete(a)                         => F.pure(a)
        case Reply.NeedsInput(_) if round >= maxRounds =>
          F.raiseError(McpException(McpError.internal(s"server still needs input after $maxRounds rounds")))
        case Reply.NeedsInput(ir) =>
          ir.inputRequests
            .traverse { case (key, req) => inputHandler.answer(req).map(key -> _) }
            .flatMap(responses => go(round + 1, InputAnswers(responses, ir.requestState)))
      }
    go(1, InputAnswers.none)
  }

  private def paramHeadersFor(name: String, arguments: JsonObject): F[List[(String, String)]] =
    if (!transport.usesParamHeaders) F.pure(Nil)
    else
      listTools.map(
        _.find(_.name == name).fold(List.empty[(String, String)])(McpHeaders.paramHeadersFor(_, arguments))
      )

  private def reply[A: Decoder](obj: JsonObject): F[Reply[A]] =
    ResultType.of(obj) match {
      case ResultType.Complete      => as[A](obj).map(Reply.complete)
      case ResultType.InputRequired => as[InputRequired](obj).map(Reply.NeedsInput(_))
      case other => F.raiseError(McpException(McpError.internal(s"unknown resultType $other")))
    }

  private def as[A: Decoder](obj: JsonObject): F[A] =
    F.fromEither(
      Json
        .fromJsonObject(obj)
        .as[A]
        .leftMap(e => McpException(McpError.internal(s"unexpected result: ${e.getMessage}")))
    )

  private def decodeField[A: Decoder](obj: JsonObject, key: String): F[A] =
    F.fromEither(
      obj(key)
        .getOrElse(Json.Null)
        .as[A]
        .leftMap(e => McpException(McpError.internal(s"unexpected $key: ${e.getMessage}")))
    )
}

/**
 * An open `subscriptions/listen` stream.
 *
 * @param acknowledged
 *   the part of the requested filter the server agreed to honour
 * @param events
 *   change notifications, in the order the server sent them
 */
final class Subscription[F[_]] private[client] (
    val acknowledged: SubscriptionFilter,
    val events: Stream[F, ChangeEvent]
)

object McpClient {

  /** The generation of MCP a server speaks. */
  sealed trait Era extends Product with Serializable

  object Era {

    /** 2026-07-28: no handshake, `_meta` on every request. */
    case object Modern extends Era

    /** An `initialize`-era server (2024-11-05 to 2025-11-25), at the version it negotiated. */
    final case class Legacy private[client] (version: String, private[client] val discover: JsonObject)
        extends Era
  }

  /** Errors only a 2026-07-28 server produces; any of them during the probe proves the server is modern. */
  private val ModernErrors: Set[Int] =
    Set(
      McpError.HeaderMismatch,
      McpError.MissingRequiredClientCapability,
      McpError.UnsupportedProtocolVersion
    )

  /** State every copy of one client shares: request ids, the tool cache, the server's era. */
  final private[client] class Shared[F[_]](
      val ids: Ref[F, Long],
      val toolCache: Ref[F, Option[(Long, List[Tool])]],
      val era: Ref[F, Option[Deferred[F, Either[Throwable, Era]]]]
  )

  def apply[F[_]: Async](transport: ClientTransport[F], clientInfo: Implementation): F[McpClient[F]] =
    (
      Ref.of[F, Long](1L),
      Ref.of[F, Option[(Long, List[Tool])]](None),
      Ref.of[F, Option[Deferred[F, Either[Throwable, Era]]]](None)
    ).mapN { (ids, cache, era) =>
      new McpClient[F](
        transport,
        clientInfo,
        ClientCapabilities.empty,
        InputHandler.none[F],
        _ => Async[F].unit,
        8,
        Some(10.seconds),
        1.second,
        new Shared(ids, cache, era)
      )
    }
}
