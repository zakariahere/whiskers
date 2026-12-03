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
import io.circe.{Decoder, DecodingFailure, Encoder, Json, JsonObject}

import java.time.Instant

/**
 * The Tasks extension (`io.modelcontextprotocol/tasks`, SEP-2663): a server may answer `tools/call` with a
 * task handle instead of the result, and the client polls `tasks/get` (or listens for `notifications/tasks`)
 * until the task is done.
 */
object Tasks {
  val ExtensionId = "io.modelcontextprotocol/tasks"

  /** What a client declares (and a server advertises) to use tasks. No settings are defined yet. */
  def capability: ClientCapabilities = ClientCapabilities.empty.withExtension(ExtensionId)
}

/** Where a task is in its life. The last three are terminal. */
sealed abstract class TaskStatus(val wire: String) extends Product with Serializable {
  def isTerminal: Boolean = this match {
    case TaskStatus.Completed | TaskStatus.Failed | TaskStatus.Cancelled => true
    case _                                                               => false
  }
}

object TaskStatus {
  case object Working       extends TaskStatus("working")
  case object InputRequired extends TaskStatus("input_required")
  case object Completed     extends TaskStatus("completed")
  case object Failed        extends TaskStatus("failed")
  case object Cancelled     extends TaskStatus("cancelled")

  val values: List[TaskStatus] = List(Working, InputRequired, Completed, Failed, Cancelled)

  implicit val encoder: Encoder[TaskStatus] = Encoder.encodeString.contramap(_.wire)
  implicit val decoder: Decoder[TaskStatus] =
    Decoder.decodeString.emap(s => values.find(_.wire == s).toRight(s"unknown task status: $s"))
}

/**
 * What every view of a task carries: the handle in a `CreateTaskResult`, `tasks/get`, `notifications/tasks`.
 *
 * @param ttlMs
 *   how long after creation the server keeps the task; `None` means no limit
 * @param pollIntervalMs
 *   how often the server would like to be polled
 */
final case class Task(
    taskId: String,
    status: TaskStatus,
    statusMessage: Option[String],
    createdAt: Instant,
    lastUpdatedAt: Instant,
    ttlMs: Option[Long],
    pollIntervalMs: Option[Long]
)

object Task {
  private[whiskers] def fields(t: Task): JsonObject =
    Wire.writer
      .field("taskId", t.taskId)
      .field("status", t.status)
      .optional("statusMessage", t.statusMessage)
      .field("createdAt", t.createdAt.toString)
      .field("lastUpdatedAt", t.lastUpdatedAt.toString)
      .field("ttlMs", t.ttlMs) // null means "unlimited", so it is always present
      .optional("pollIntervalMs", t.pollIntervalMs)
      .toJsonObject(JsonObject.empty)

  private val instant: Decoder[Instant] =
    Decoder.decodeString.emap(s =>
      scala.util.Try(Instant.parse(s)).toOption.toRight(s"not an ISO 8601 time: $s")
    )

  private[whiskers] def read(r: whiskers.internal.ObjectReader): Decoder.Result[Task] =
    for {
      id      <- r.required[String]("taskId")
      status  <- r.required[TaskStatus]("status")
      message <- r.optional[String]("statusMessage")
      created <- r.required[Instant]("createdAt")(instant)
      updated <- r.required[Instant]("lastUpdatedAt")(instant)
      ttl     <- r.optional[Long]("ttlMs")
      poll    <- r.optional[Long]("pollIntervalMs")
    } yield Task(id, status, message, created, updated, ttl, poll)

  implicit val encoder: Encoder[Task] = Encoder.instance(t => Json.fromJsonObject(fields(t)))
  implicit val decoder: Decoder[Task] = Wire.decoder(read)
}

/**
 * A task with what its status implies, as `tasks/get` and `notifications/tasks` carry it: the outstanding
 * `inputRequests` while `input_required`, the `result` once `completed`, the `error` once `failed`.
 *
 * A tool result with `isError: true` is still `completed`: `failed` is only for JSON-RPC errors.
 */
final case class DetailedTask(
    task: Task,
    inputRequests: Vector[(String, InputRequest)] = Vector.empty,
    result: Option[JsonObject] = None,
    error: Option[McpError] = None
) {
  def taskId: String     = task.taskId
  def status: TaskStatus = task.status
}

object DetailedTask {
  implicit val encoder: Encoder[DetailedTask] = Encoder.instance { d =>
    val extra = d.task.status match {
      case TaskStatus.InputRequired =>
        Wire.writer.map("inputRequests", d.inputRequests).toJsonObject(JsonObject.empty)
      case TaskStatus.Completed =>
        JsonObject("result" -> Json.fromJsonObject(d.result.getOrElse(JsonObject.empty)))
      case TaskStatus.Failed =>
        JsonObject("error" -> d.error.getOrElse(McpError.internal("task failed")).asJson)
      case _ => JsonObject.empty
    }
    Json.fromJsonObject(Task.fields(d.task).deepMerge(extra))
  }

  implicit val decoder: Decoder[DetailedTask] = Wire.decoder { r =>
    for {
      task   <- Task.read(r)
      inputs <- r.map[InputRequest]("inputRequests")
      result <- r.optional[JsonObject]("result")
      error  <- r.optional[McpError]("error")
      _      <- task.status match {
        case TaskStatus.Completed if result.isEmpty =>
          Left(DecodingFailure("completed task without result", Nil))
        case TaskStatus.Failed if error.isEmpty => Left(DecodingFailure("failed task without error", Nil))
        case _                                  => Right(())
      }
    } yield DetailedTask(task, inputs, result, error)
  }

  /** The `notifications/tasks` notification for `d` on the listen stream `subscriptionId`. */
  def toNotification(d: DetailedTask, subscriptionId: RequestId): JsonRpcMessage.Notification =
    JsonRpcMessage.Notification(
      Protocol.Method.TasksStatus,
      d.asJson.asObject.map(_.add("_meta", ChangeEvent.subscriptionMeta(subscriptionId).asJson))
    )
}
