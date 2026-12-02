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

import cats.effect.std.Queue
import cats.effect.{Deferred, IO, Resource}
import cats.syntax.all._
import fs2.Stream
import io.circe.JsonObject
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.McpClient
import whiskers.stdio.{StdioClient, StdioServer}

import scala.concurrent.duration._

class StdioSuite extends CatsEffectSuite {

  /** Client and server joined by two in-memory line pipes, exactly as stdin/stdout would carry them. */
  private def connected(cancelled: Deferred[IO, Unit]): Resource[IO, McpClient[IO]] =
    for {
      toServer <- Resource.eval(Queue.unbounded[IO, Option[String]])
      toClient <- Resource.eval(Queue.unbounded[IO, Option[String]])
      _        <- StdioServer
        .serve(
          Fixtures.server(cancelled),
          Stream.fromQueueNoneTerminated(toServer),
          l => toClient.offer(Some(l))
        )
        .background
      transport <- StdioClient
        .fromStreams[IO](Stream.fromQueueNoneTerminated(toClient), l => toServer.offer(Some(l)))
      client <- Resource.eval(McpClient(transport, Implementation("stdio-test", "1")))
    } yield client

  test("requests over stdio framing, concurrently") {
    Deferred[IO, Unit].flatMap { c =>
      connected(c).use { client =>
        (1 to 20).toList
          .parTraverse(i =>
            client.callTool("add", JsonObject("a" -> i.asJson, "b" -> 1.asJson)).map(_.text.toInt)
          )
          .assertEquals((1 to 20).map(_ + 1).toList)
      }
    }
  }

  test("cancelling a call sends notifications/cancelled and the server stops the work") {
    Deferred[IO, Unit].flatMap { cancelled =>
      connected(cancelled).use { client =>
        client.callTool("slow").void.timeoutTo(300.millis, IO.unit) *> cancelled.get.timeout(5.seconds)
      }
    }
  }

  test("progress arrives over stdio") {
    Deferred[IO, Unit]
      .flatMap { c =>
        connected(c).use { client =>
          cats.effect.Ref.of[IO, Int](0).flatMap { count =>
            client.withNotificationHandler(_ => count.update(_ + 1)).callTool("progressive") *> count.get
          }
        }
      }
      .assertEquals(2)
  }
}
