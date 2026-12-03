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
 * The change notifications a client opts in to on `subscriptions/listen`. Every kind is opt-in: a server must
 * not send what was not asked for. `resourceSubscriptions` replaces the old `resources/subscribe` RPC.
 */
final case class SubscriptionFilter private (
    toolsListChanged: Boolean,
    promptsListChanged: Boolean,
    resourcesListChanged: Boolean,
    resourceSubscriptions: List[String],
    taskIds: List[String],
    extras: JsonObject
) {
  def withToolsListChanged: SubscriptionFilter     = copy(toolsListChanged = true)
  def withPromptsListChanged: SubscriptionFilter   = copy(promptsListChanged = true)
  def withResourcesListChanged: SubscriptionFilter = copy(resourcesListChanged = true)

  /** Also receive `notifications/resources/updated` for these URIs (and their sub-resources). */
  def withResources(uris: String*): SubscriptionFilter =
    copy(resourceSubscriptions = (resourceSubscriptions ++ uris).distinct)

  /**
   * Also receive `notifications/tasks` for these tasks (Tasks extension; the client must declare
   * `io.modelcontextprotocol/tasks`, which `McpClient.withTasks` does).
   */
  def withTaskIds(ids: String*): SubscriptionFilter = copy(taskIds = (taskIds ++ ids).distinct)

  def isEmpty: Boolean =
    !toolsListChanged && !promptsListChanged && !resourcesListChanged && resourceSubscriptions.isEmpty &&
      taskIds.isEmpty

  /** Whether this filter lets `event` through. */
  def accepts(event: ChangeEvent): Boolean = event match {
    case ChangeEvent.ToolsListChanged     => toolsListChanged
    case ChangeEvent.PromptsListChanged   => promptsListChanged
    case ChangeEvent.ResourcesListChanged => resourcesListChanged
    case ChangeEvent.ResourceUpdated(uri) => resourceSubscriptions.exists(SubscriptionFilter.covers(_, uri))
    case ChangeEvent.TaskUpdated(task)    => taskIds.contains(task.taskId)
  }

  /**
   * The part of this filter a server can honour (used for the acknowledgement).
   *
   * @param task
   *   which of the requested task ids the server agrees to report on
   */
  def restrictTo(
      tools: Boolean,
      prompts: Boolean,
      resources: Boolean,
      subscribe: Boolean,
      task: String => Boolean = _ => false
  ): SubscriptionFilter =
    new SubscriptionFilter(
      toolsListChanged && tools,
      promptsListChanged && prompts,
      resourcesListChanged && resources,
      if (subscribe) resourceSubscriptions else Nil,
      taskIds.filter(task),
      JsonObject.empty
    )
}

object SubscriptionFilter {
  val empty: SubscriptionFilter = new SubscriptionFilter(false, false, false, Nil, Nil, JsonObject.empty)

  /** Every list change, plus updates for `uris`. */
  def everything(uris: String*): SubscriptionFilter =
    empty.withToolsListChanged.withPromptsListChanged.withResourcesListChanged.withResources(uris: _*)

  /**
   * An update to `updated` reaches a subscription to `subscribed` when it is the same resource or a
   * sub-resource of it (`file:///repo` covers `file:///repo/src/Main.scala`).
   */
  def covers(subscribed: String, updated: String): Boolean =
    updated == subscribed || (updated.startsWith(subscribed) && {
      val next = updated.charAt(subscribed.length)
      subscribed.endsWith("/") || next == '/' || next == '#' || next == '?'
    })

  implicit val encoder: Encoder[SubscriptionFilter] = Encoder.instance { f =>
    def flag(on: Boolean) = if (on) Some(true) else None
    Wire.writer
      .optional("toolsListChanged", flag(f.toolsListChanged))
      .optional("promptsListChanged", flag(f.promptsListChanged))
      .optional("resourcesListChanged", flag(f.resourcesListChanged))
      .list("resourceSubscriptions", f.resourceSubscriptions)
      .list("taskIds", f.taskIds)
      .toJson(f.extras)
  }

  implicit val decoder: Decoder[SubscriptionFilter] = Wire.decoder { r =>
    for {
      tools     <- r.optional[Boolean]("toolsListChanged")
      prompts   <- r.optional[Boolean]("promptsListChanged")
      resources <- r.optional[Boolean]("resourcesListChanged")
      subs      <- r.list[String]("resourceSubscriptions")
      tasks     <- r.list[String]("taskIds")
    } yield new SubscriptionFilter(
      tools.getOrElse(false),
      prompts.getOrElse(false),
      resources.getOrElse(false),
      subs,
      tasks,
      r.extras
    )
  }
}

/** A change a server announces on `subscriptions/listen` streams. */
sealed trait ChangeEvent extends Product with Serializable

object ChangeEvent {
  case object ToolsListChanged                  extends ChangeEvent
  case object PromptsListChanged                extends ChangeEvent
  case object ResourcesListChanged              extends ChangeEvent
  final case class ResourceUpdated(uri: String) extends ChangeEvent

  /** A task's new state (Tasks extension): what `tasks/get` would return at that moment. */
  final case class TaskUpdated(task: DetailedTask) extends ChangeEvent

  def method(e: ChangeEvent): String = e match {
    case ToolsListChanged     => Protocol.Method.ToolsListChanged
    case PromptsListChanged   => Protocol.Method.PromptsListChanged
    case ResourcesListChanged => Protocol.Method.ResourcesListChanged
    case ResourceUpdated(_)   => Protocol.Method.ResourcesUpdated
    case TaskUpdated(_)       => Protocol.Method.TasksStatus
  }

  /** `_meta` naming the stream a message belongs to: the id of the `subscriptions/listen` request. */
  def subscriptionMeta(subscriptionId: RequestId): JsonObject =
    JsonObject(Protocol.Meta.SubscriptionId -> subscriptionId.asJson)

  /** The notification for `e` on the stream opened by request `subscriptionId`. */
  def toNotification(e: ChangeEvent, subscriptionId: RequestId): JsonRpcMessage.Notification = {
    val meta = JsonObject("_meta" -> subscriptionMeta(subscriptionId).asJson)
    e match {
      case TaskUpdated(task)    => DetailedTask.toNotification(task, subscriptionId)
      case ResourceUpdated(uri) => JsonRpcMessage.Notification(method(e), Some(meta.add("uri", uri.asJson)))
      case _                    => JsonRpcMessage.Notification(method(e), Some(meta))
    }
  }

  /** Reads a change notification; `None` for any other method. */
  def fromNotification(n: JsonRpcMessage.Notification): Option[ChangeEvent] = n.method match {
    case Protocol.Method.ToolsListChanged     => Some(ToolsListChanged)
    case Protocol.Method.PromptsListChanged   => Some(PromptsListChanged)
    case Protocol.Method.ResourcesListChanged => Some(ResourcesListChanged)
    case Protocol.Method.ResourcesUpdated     =>
      n.params.flatMap(_("uri")).flatMap(_.asString).map(ResourceUpdated(_))
    case Protocol.Method.TasksStatus =>
      n.params
        .flatMap(p => Json.fromJsonObject(p.remove("_meta")).as[DetailedTask].toOption)
        .map(TaskUpdated(_))
    case _ => None
  }

  /** The subscription a notification belongs to, read from its `_meta`. */
  def subscriptionOf(n: JsonRpcMessage.Notification): Option[RequestId] =
    n.params
      .flatMap(_("_meta"))
      .flatMap(_.asObject)
      .flatMap(_(Protocol.Meta.SubscriptionId))
      .flatMap(_.as[RequestId].toOption)
}
