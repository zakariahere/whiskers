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

import cats.effect.{Concurrent, Resource}
import cats.syntax.all._
import fs2.Stream
import fs2.concurrent.Topic
import whiskers.ChangeEvent

/**
 * Announces changes to every open `subscriptions/listen` stream. Attach it with
 * [[McpServer.Builder.withNotifier]]; the server then advertises `listChanged` and `subscribe`, and each
 * listener gets the events its filter asked for.
 *
 * {{{
 *   notifier <- ServerNotifier[IO]
 *   server    = McpServer.builder[IO](info).withNotifier(notifier)./* ... */.build
 *   // later, after a note changed:
 *   _        <- notifier.resourceUpdated("notes://3")
 * }}}
 *
 * The notifier lives in memory, so it reaches the listeners connected to this process. Behind a load
 * balancer, feed it from a shared bus (Postgres LISTEN, Redis, Kafka) on every instance.
 */
trait ServerNotifier[F[_]] {
  def publish(event: ChangeEvent): F[Unit]

  def toolsListChanged: F[Unit]             = publish(ChangeEvent.ToolsListChanged)
  def promptsListChanged: F[Unit]           = publish(ChangeEvent.PromptsListChanged)
  def resourcesListChanged: F[Unit]         = publish(ChangeEvent.ResourcesListChanged)
  def resourceUpdated(uri: String): F[Unit] = publish(ChangeEvent.ResourceUpdated(uri))

  /**
   * Ends every open listen stream gracefully: each gets its `subscriptions/listen` result, which is how a
   * server says "this subscription is over" (for example on shutdown). Later publishes are dropped.
   */
  def close: F[Unit]

  /**
   * A subscription that is registered once the resource is acquired, so no event published after that is
   * lost.
   */
  def subscribe: Resource[F, Stream[F, ChangeEvent]]
}

object ServerNotifier {

  /** @param maxQueued events buffered per listener before `publish` waits for a slow one */
  def apply[F[_]: Concurrent](maxQueued: Int = 256): F[ServerNotifier[F]] =
    Topic[F, ChangeEvent].map { topic =>
      new ServerNotifier[F] {
        def publish(event: ChangeEvent): F[Unit]           = topic.publish1(event).void
        def close: F[Unit]                                 = topic.close.void
        def subscribe: Resource[F, Stream[F, ChangeEvent]] = topic.subscribeAwait(maxQueued)
      }
    }
}
