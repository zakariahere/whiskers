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

import cats.effect.{Async, Ref}
import cats.syntax.all._
import io.circe.syntax._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._
import whiskers.JsonRpcMessage.{Failure, Notification, Request, Success}

/**
 * An MCP client. There is no session to open: every call carries its own `_meta` (protocol version, client
 * info, capabilities), so a client is ready as soon as it has a transport.
 *
 * `input_required` results are handled for you: the [[InputHandler]] answers them and the call is retried (a
 * new request id each time) until the server completes or `maxRounds` is reached.
 */
final class McpClient[F[_]] private (
    transport: ClientTransport[F],
    val clientInfo: Implementation,
    baseCapabilities: ClientCapabilities,
    inputHandler: InputHandler[F],
    onNotification: Notification => F[Unit],
    maxRounds: Int,
    ids: Ref[F, Long],
    toolCache: Ref[F, Option[(Long, List[Tool])]]
)(implicit F: Async[F]) {

  private def copy(
      baseCapabilities: ClientCapabilities = baseCapabilities,
      inputHandler: InputHandler[F] = inputHandler,
      onNotification: Notification => F[Unit] = onNotification,
      maxRounds: Int = maxRounds
  ): McpClient[F] =
    new McpClient[F](
      transport,
      clientInfo,
      baseCapabilities,
      inputHandler,
      onNotification,
      maxRounds,
      ids,
      toolCache
    )

  def withInputHandler(h: InputHandler[F]): McpClient[F]                = copy(inputHandler = h)
  def withCapabilities(c: ClientCapabilities): McpClient[F]             = copy(baseCapabilities = c)
  def withNotificationHandler(f: Notification => F[Unit]): McpClient[F] = copy(onNotification = f)
  def withMaxRounds(n: Int): McpClient[F]                               = copy(maxRounds = n)

  /** What this client declares on every request. */
  def capabilities: ClientCapabilities = inputHandler.capabilities(baseCapabilities)

  // ---- low level --------------------------------------------------------------------------------------

  /** Sends one request (adding `_meta`) and returns the raw result object, or raises [[McpException]]. */
  def request(method: String, params: JsonObject, paramHeaders: List[(String, String)] = Nil): F[JsonObject] =
    for {
      id <- ids.getAndUpdate(_ + 1).map(RequestId(_))
      meta = RequestMeta(Protocol.Version, capabilities)
        .withClientInfo(clientInfo)
        .withProgressToken(id.asJson)
      req = Request(id, method, params.add("_meta", meta.asJson))
      resp <- transport.request(req, paramHeaders, onNotification)
      out  <- resp match {
        case Success(_, result) => F.pure(result)
        case Failure(_, error)  => F.raiseError[JsonObject](McpException(error))
      }
    } yield out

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

  private def listAll[A: Decoder](method: String, key: String): F[(List[A], CachePolicy)] = {
    def go(cursor: Option[String], acc: List[A], cache: Option[CachePolicy]): F[(List[A], CachePolicy)] =
      request(method, JsonObject.fromIterable(cursor.map(c => "cursor" -> c.asJson))).flatMap { obj =>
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

  // ---- calls that may need input (MRTR) ---------------------------------------------------------------

  /** Calls a tool, answering any `input_required` rounds with the [[InputHandler]]. */
  def callTool(name: String, arguments: JsonObject = JsonObject.empty): F[CallToolResult] =
    rounds(callToolOnce(name, arguments, _))

  /** One round of `tools/call`: the final result, or what the server needs before it can finish. */
  def callToolOnce(name: String, arguments: JsonObject, answers: InputAnswers): F[Reply[CallToolResult]] = {
    val params = JsonObject("name" -> name.asJson, "arguments" -> arguments.asJson)
      .deepMerge(InputAnswers.toParams(answers))
    val send = paramHeadersFor(name, arguments).flatMap(h => request(Protocol.Method.ToolsCall, params, h))
    send
      .recoverWith {
        // The tool's schema may have changed since we cached it: refresh once and retry (SHOULD).
        case McpException(e) if e.code == McpError.HeaderMismatch && transport.usesParamHeaders =>
          toolCache.set(None) *> send
      }
      .flatMap(reply[CallToolResult])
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

object McpClient {

  def apply[F[_]: Async](transport: ClientTransport[F], clientInfo: Implementation): F[McpClient[F]] =
    (Ref.of[F, Long](1L), Ref.of[F, Option[(Long, List[Tool])]](None)).mapN { (ids, cache) =>
      new McpClient[F](
        transport,
        clientInfo,
        ClientCapabilities.empty,
        InputHandler.none[F],
        _ => Async[F].unit,
        8,
        ids,
        cache
      )
    }
}
