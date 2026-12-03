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

import cats.effect.{Async, Deferred, Ref, Resource}
import cats.effect.std.Supervisor
import cats.syntax.all._
import io.circe.{Decoder, Json, JsonObject}
import io.circe.syntax._
import whiskers._

import java.time.Instant
import java.util.UUID
import scala.concurrent.duration._
import scala.util.control.NoStackTrace

/**
 * What a task tool's body can do while it runs (Tasks extension). The same body serves two kinds of callers:
 *
 *   - a client that declared `io.modelcontextprotocol/tasks` gets a task handle at once, and the body runs in
 *     the background: [[ask]] parks it in `input_required` until `tasks/update` brings the answer;
 *   - any other client gets an ordinary synchronous call (unless the tool requires tasks): [[ask]] ends the
 *     request with an MRTR `input_required` result, and the client's retry re-runs the body from the top.
 *
 * So write bodies that are safe to re-run up to each `ask`, exactly as with [[RequestContext.ask]].
 */
trait TaskContext[F[_]] {

  /** The task id, or `None` when the body runs inline for a client without the Tasks extension. */
  def taskId: Option[String]

  def auth: Option[AuthInfo]
  def clientInfo: Option[Implementation]
  def clientCapabilities: ClientCapabilities

  /** A human-readable `statusMessage` for pollers ("indexed 40 of 200 files"). Inline, it does nothing. */
  def status(message: String): F[Unit]

  /**
   * Asks the client for input and returns the answer. Keys must be unique over the task's life: the spec
   * forbids reusing one, and whiskers fails the task if a body tries.
   */
  def ask(key: String, request: InputRequest): F[Json]

  def elicit(key: String, request: InputRequest)(implicit F: cats.MonadThrow[F]): F[ElicitResult] =
    ask(key, request).flatMap(j =>
      F.fromEither(
        j.as[ElicitResult].leftMap(e => McpException(McpError.invalidParams(s"$key: ${e.getMessage}")))
      )
    )

  /** A yes/no elicitation: `true` only if the user accepted and confirmed. */
  def confirm(key: String, message: String)(implicit F: cats.MonadThrow[F]): F[Boolean] =
    elicit(key, InputRequest.confirm(message)).map(ElicitResult.confirmed)
}

object TaskContext {

  /** Raised by an inline [[TaskContext.ask]] that has no answer yet; turned into `input_required`. */
  final private[server] case class Suspend(key: String, request: InputRequest)
      extends RuntimeException(s"needs input: $key")
      with NoStackTrace

  /** The context of a body run synchronously, inside one `tools/call` (and its MRTR retries). */
  private[server] def inline[F[_]](ctx: RequestContext[F])(implicit F: cats.effect.Sync[F]): TaskContext[F] =
    new TaskContext[F] {
      def taskId: Option[String]                           = None
      def auth: Option[AuthInfo]                           = ctx.auth
      def clientInfo: Option[Implementation]               = ctx.clientInfo
      def clientCapabilities: ClientCapabilities           = ctx.clientCapabilities
      def status(message: String): F[Unit]                 = F.unit
      def ask(key: String, request: InputRequest): F[Json] =
        ctx.answer(key) match {
          case Some(json) => F.pure(json)
          case None       => ctx.requireCapability(request) *> F.raiseError(Suspend(key, request))
        }
    }
}

/**
 * Runs and remembers the tasks of one server process, in memory. Attach it with
 * [[McpServer.Builder.withTasks]]; the server then advertises `io.modelcontextprotocol/tasks`, serves
 * `tasks/get`, `tasks/update` and `tasks/cancel`, and answers `tools/call` on task tools with a task handle.
 *
 * Tasks are the one stateful part of MCP 2026-07-28: a task lives on the instance that started it. Behind a
 * load balancer, route on the `Mcp-Name` header (clients set it to the task id on every `tasks/get`,
 * `tasks/update` and `tasks/cancel`).
 *
 * Each task is bound to the caller that created it (the `sub` and `client_id` of its token): any other caller
 * is told the task does not exist, so task ids never leak across users.
 */
final class TaskManager[F[_]] private (
    entries: Ref[F, Map[String, TaskManager.Entry[F]]],
    supervisor: Supervisor[F],
    notifier: Option[ServerNotifier[F]],
    ttl: Option[FiniteDuration],
    pollInterval: Option[FiniteDuration]
)(implicit F: Async[F]) {
  import TaskManager._

  private def now: F[Instant] = F.realTime.map(d => Instant.ofEpochMilli(d.toMillis))

  /** Entries that outlived their TTL are dropped on the way. */
  private def live: F[Map[String, Entry[F]]] =
    now.flatMap(t => entries.updateAndGet(_.filter { case (_, e) => e.expiresAt.forall(_.isAfter(t)) }))

  private def find(taskId: String, auth: Option[AuthInfo]): F[Option[Entry[F]]] =
    live.map(_.get(taskId).filter(_.owner == ownerOf(auth)))

  /** The task as `tasks/get` shows it, if it exists and belongs to this caller. */
  def get(taskId: String, auth: Option[AuthInfo]): F[Option[DetailedTask]] =
    find(taskId, auth).map(_.map(_.detail))

  /** Which of `taskIds` exist and belong to this caller. */
  def owned(taskIds: List[String], auth: Option[AuthInfo]): F[Set[String]] =
    live.map(m => taskIds.filter(id => m.get(id).exists(_.owner == ownerOf(auth))).toSet)

  /**
   * Delivers answers to outstanding `inputRequests`. Keys that are not outstanding are ignored, as the spec
   * asks; a partial set leaves the task in `input_required`. `false` if there is no such task.
   */
  def update(taskId: String, auth: Option[AuthInfo], responses: Vector[(String, Json)]): F[Boolean] =
    find(taskId, auth).flatMap {
      case None    => F.pure(false)
      case Some(_) =>
        now.flatMap { t =>
          entries
            .modify { m =>
              m.get(taskId) match {
                case None    => m -> Nil
                case Some(e) =>
                  val hits = responses.filter { case (k, _) => e.waiting.contains(k) }
                  if (hits.isEmpty) m -> Nil
                  else {
                    val answered  = hits.map(_._1).toSet
                    val remaining = e.detail.inputRequests.filterNot { case (k, _) => answered.contains(k) }
                    val status    = if (remaining.isEmpty) TaskStatus.Working else TaskStatus.InputRequired
                    val next      = e.copy(
                      detail = e.detail.copy(
                        task = e.detail.task.copy(status = status, lastUpdatedAt = t),
                        inputRequests = remaining
                      ),
                      waiting = e.waiting -- answered
                    )
                    m.updated(taskId, next) -> hits.map { case (k, v) => e.waiting(k) -> v }.toList
                  }
              }
            }
            .flatMap(wake =>
              wake.traverse_ { case (d, v) => d.complete(v) } *> F.whenA(wake.nonEmpty)(announce(taskId))
            )
            .as(true)
        }
    }

  /**
   * Asks a task to stop. Cooperative and eventually consistent: a task that already finished keeps its
   * outcome. `false` if there is no such task.
   */
  def cancel(taskId: String, auth: Option[AuthInfo]): F[Boolean] =
    find(taskId, auth).flatMap {
      case None    => F.pure(false)
      case Some(e) => e.cancel.complete(()).as(true)
    }

  /**
   * Creates a task (durably: `tasks/get` finds it as soon as this returns, as the spec requires before the
   * handle goes out) and starts `body` in the background.
   */
  private[server] def start(ctx: RequestContext[F], body: TaskContext[F] => F[CallToolResult]): F[Task] =
    for {
      t      <- now
      cancel <- Deferred[F, Unit]
      id   = UUID.randomUUID().toString // 122 random bits from SecureRandom: unguessable, as the spec demands
      task = Task(
        id,
        TaskStatus.Working,
        None,
        t,
        t,
        ttl.map(_.toMillis),
        pollInterval.map(_.toMillis)
      )
      entry = Entry[F](
        DetailedTask(task),
        ownerOf(ctx.auth),
        cancel,
        Map.empty,
        Set.empty,
        ttl.map(d => t.plusMillis(d.toMillis))
      )
      _ <- entries.update(_.updated(id, entry))
      _ <- announce(id)
      tc  = new Running(id, ctx)
      run = body(tc).attempt.map {
        case Right(result)         => Outcome.Done(result.asJson.asObject.getOrElse(JsonObject.empty))
        case Left(McpException(e)) => Outcome.Failed(e)
        // A body that throws is a tool error, just like a synchronous tool: the model gets to read it.
        case Left(e) =>
          Outcome.Done(CallToolResult.error(Option(e.getMessage).getOrElse(e.toString)).asJson.asObject.get)
      }
      _ <- supervisor.supervise(
        F.race(run, cancel.get).flatMap {
          case Left(outcome) => finish(id, outcome)
          case Right(_)      => finish(id, Outcome.Cancelled)
        }
      )
    } yield task

  private def finish(id: String, outcome: Outcome): F[Unit] =
    now.flatMap { t =>
      entries.update(m =>
        m.get(id).fold(m) { e =>
          val base   = e.detail.task.copy(lastUpdatedAt = t)
          val detail = outcome match {
            case Outcome.Done(result) =>
              DetailedTask(base.copy(status = TaskStatus.Completed), result = Some(result))
            case Outcome.Failed(err) =>
              DetailedTask(
                base.copy(status = TaskStatus.Failed, statusMessage = Some(err.message)),
                error = Some(err)
              )
            case Outcome.Cancelled => DetailedTask(base.copy(status = TaskStatus.Cancelled))
          }
          m.updated(id, e.copy(detail = detail, waiting = Map.empty))
        }
      ) *> announce(id)
    }

  private def announce(id: String): F[Unit] =
    notifier.traverse_(n =>
      entries.get.flatMap(_.get(id).traverse_(e => n.publish(ChangeEvent.TaskUpdated(e.detail))))
    )

  private def change(id: String)(f: Entry[F] => Either[McpError, Entry[F]]): F[Unit] =
    now
      .flatMap { t =>
        entries.modify { m =>
          m.get(id) match {
            case None    => m -> None
            case Some(e) =>
              f(e) match {
                case Left(err) => m -> Some(err)
                case Right(n)  =>
                  val touched = n.copy(detail = n.detail.copy(task = n.detail.task.copy(lastUpdatedAt = t)))
                  m.updated(id, touched) -> None
              }
          }
        }
      }
      .flatMap(_.traverse_(e => F.raiseError[Unit](McpException(e)))) *> announce(id)

  /** The context of a body running as task `id`. */
  final private class Running(id: String, ctx: RequestContext[F]) extends TaskContext[F] {
    def taskId: Option[String]                 = Some(id)
    def auth: Option[AuthInfo]                 = ctx.auth
    def clientInfo: Option[Implementation]     = ctx.clientInfo
    def clientCapabilities: ClientCapabilities = ctx.clientCapabilities

    def status(message: String): F[Unit] =
      change(id)(e =>
        Right(e.copy(detail = e.detail.copy(task = e.detail.task.copy(statusMessage = Some(message)))))
      )

    def ask(key: String, request: InputRequest): F[Json] =
      ctx.requireCapability(request) *> Deferred[F, Json].flatMap { answer =>
        change(id) { e =>
          if (e.usedKeys.contains(key))
            Left(McpError.internal(s"input request key '$key' was already used in this task"))
          else
            Right(
              e.copy(
                detail = e.detail.copy(
                  task = e.detail.task.copy(status = TaskStatus.InputRequired),
                  inputRequests = e.detail.inputRequests :+ (key -> request)
                ),
                waiting = e.waiting.updated(key, answer),
                usedKeys = e.usedKeys + key
              )
            )
        } *> answer.get
      }
  }
}

object TaskManager {

  /**
   * An in-memory task manager. Releasing the resource cancels the tasks still running.
   *
   * @param notifier
   *   where task status changes go, so `subscriptions/listen` streams with `taskIds` get
   *   `notifications/tasks` (optional: clients can always poll)
   * @param ttl
   *   how long a task is kept after creation; `None` keeps tasks until the process ends
   * @param pollInterval
   *   the polling interval suggested to clients
   */
  def inMemory[F[_]: Async](
      notifier: Option[ServerNotifier[F]] = None,
      ttl: Option[FiniteDuration] = Some(1.hour),
      pollInterval: Option[FiniteDuration] = Some(1.second)
  ): Resource[F, TaskManager[F]] =
    for {
      supervisor <- Supervisor[F](await = false)
      entries    <- Resource.eval(Ref.of[F, Map[String, Entry[F]]](Map.empty))
    } yield new TaskManager[F](entries, supervisor, notifier, ttl, pollInterval)

  private type Owner = Option[(Option[String], Option[String])]

  private def ownerOf(auth: Option[AuthInfo]): Owner = auth.map(a => (a.subject, a.clientId))

  final private case class Entry[F[_]](
      detail: DetailedTask,
      owner: Owner,
      cancel: Deferred[F, Unit],
      waiting: Map[String, Deferred[F, Json]],
      usedKeys: Set[String],
      expiresAt: Option[Instant]
  )

  sealed private trait Outcome
  private object Outcome {
    final case class Done(result: JsonObject) extends Outcome
    final case class Failed(error: McpError)  extends Outcome
    case object Cancelled                     extends Outcome
  }

  /** The decoder for `tasks/update`'s `inputResponses`. */
  private[server] val responses: Decoder[Vector[(String, Json)]] =
    Decoder.decodeJsonObject.map(_.toVector)
}
