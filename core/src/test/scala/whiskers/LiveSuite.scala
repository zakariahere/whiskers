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

import cats.effect.{IO, Ref}
import cats.syntax.all._
import io.circe.JsonObject
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.{ClientTransport, McpClient}
import whiskers.server._

import scala.concurrent.duration._

/** Pagination, completion, dynamic registries and `subscriptions/listen`. */
class LiveSuite extends CatsEffectSuite {

  private val info = Implementation("live-test", "1")

  private def echo(name: String): ServerTool[IO] =
    ServerTool.simple[IO, JsonObject](Tool(name, s"Tool $name", Tool.NoArguments))(_ =>
      IO.pure(CallToolResult.text(name))
    )

  final class Live(
      val server: McpServer[IO],
      val client: McpClient[IO],
      val notifier: ServerNotifier[IO],
      val extra: Ref[IO, Vector[String]]
  )

  /** Five static tools in pages of two, plus tools added at runtime, a notifier and completers. */
  private def live: IO[Live] =
    for {
      notifier <- ServerNotifier[IO]()
      extra    <- Ref.of[IO, Vector[String]](Vector.empty)
      server = McpServer
        .builder[IO](Implementation("live", "1"))
        .withPageSize(2)
        .withNotifier(notifier)
        .withTool(echo("t1"))
        .withTool(echo("t2"))
        .withTool(echo("t3"))
        .withTool(echo("t4"))
        .withTool(echo("t5"))
        .withDynamicTools(extra.get.map(_.map(echo)))
        .withResource(ServerResource.text[IO](Resource("file:///repo", "repo"))(IO.pure("repo")))
        .withResourceTemplate(
          ServerResourceTemplate[IO](ResourceTemplate("github://{owner}/{repo}", "repository")) { (uri, _, _) =>
            IO.pure(Reply.complete(List(ResourceContents.text(uri, "readme"))))
          }.withVariableValues("owner")(_ => IO.pure(Seq("typelevel", "http4s", "zio")))
            .withVariableValues("repo") { ctx =>
              IO.pure(ctx.get("owner") match {
                case Some("typelevel") => Seq("cats", "cats-effect", "fs2")
                case _                 => Seq("other")
              })
            }
        )
        .withPrompt(
          ServerPrompt
            .simple[IO](Prompt("review").withArgument(PromptArgument("language", required = true))) { args =>
              IO.pure(GetPromptResult(List(PromptMessage.user(s"Review this ${args("language")}"))))
            }
            .withArgumentValues("language")(_ => IO.pure((1 to 150).map(i => s"scala$i") :+ "python"))
        )
        .build
      client <- McpClient(ClientTransport.local(server), info)
    } yield new Live(server, client, notifier, extra)

  private def errorCode(io: IO[?]): IO[Int] =
    io.attempt.map {
      case Left(McpException(e)) => e.code
      case other                 => fail(s"expected an McpException, got $other")
    }

  // ---- pagination -------------------------------------------------------------------------------------

  test("list results come in pages linked by opaque cursors") {
    live.flatMap { l =>
      for {
        p1  <- l.client.listPage[Tool](Protocol.Method.ToolsList, "tools", None)
        p2  <- l.client.listPage[Tool](Protocol.Method.ToolsList, "tools", p1.nextCursor)
        p3  <- l.client.listPage[Tool](Protocol.Method.ToolsList, "tools", p2.nextCursor)
        all <- l.client.listTools
      } yield {
        assertEquals(p1.items.map(_.name), List("t1", "t2"))
        assertEquals(p2.items.map(_.name), List("t3", "t4"))
        assertEquals(p3.items.map(_.name), List("t5"))
        assertEquals(p3.nextCursor, None)
        assertEquals(all.map(_.name), List("t1", "t2", "t3", "t4", "t5"))
      }
    }
  }

  test("a forged cursor, or one from another list, is -32602") {
    live.flatMap { l =>
      for {
        p1     <- l.client.listPage[Tool](Protocol.Method.ToolsList, "tools", None)
        forged <- errorCode(l.client.listPage[Tool](Protocol.Method.ToolsList, "tools", Some("bm9wZQ")))
        other  <- errorCode(l.client.listPage[Prompt](Protocol.Method.PromptsList, "prompts", p1.nextCursor))
      } yield {
        assertEquals(forged, McpError.InvalidParams)
        assertEquals(other, McpError.InvalidParams)
      }
    }
  }

  // ---- completion ---------------------------------------------------------------------------------------

  test("completions are advertised and capped at 100 values") {
    live.flatMap { l =>
      for {
        d <- l.client.discover
        c <- l.client.complete(CompletionRef.PromptRef("review"), "language", "SCA")
      } yield {
        assert(d.capabilities.completions.isDefined)
        assertEquals(c.values.size, 100)
        assertEquals(c.values.head, "scala1")
        assertEquals(c.total, Some(150))
        assert(c.hasMore)
      }
    }
  }

  test("template variables complete with the context of earlier ones") {
    live.flatMap { l =>
      val ref = CompletionRef.ResourceRef("github://{owner}/{repo}")
      for {
        owners <- l.client.complete(ref, "owner", "t")
        repos  <- l.client.complete(ref, "repo", "cats", Map("owner" -> "typelevel"))
        none   <- l.client.complete(ref, "nope", "x")
        plain  <- l.client.complete(CompletionRef.ResourceRef("file:///repo"), "x", "")
      } yield {
        assertEquals(owners.values, List("typelevel"))
        assertEquals(repos.values, List("cats", "cats-effect"))
        assertEquals(none, Completion.empty)
        assertEquals(plain, Completion.empty)
      }
    }
  }

  test("completing an unknown prompt or template is -32602") {
    live.flatMap { l =>
      for {
        p <- errorCode(l.client.complete(CompletionRef.PromptRef("nope"), "a", ""))
        t <- errorCode(l.client.complete(CompletionRef.ResourceRef("nope://{x}"), "x", ""))
      } yield {
        assertEquals(p, McpError.InvalidParams)
        assertEquals(t, McpError.InvalidParams)
      }
    }
  }

  // ---- subscriptions/listen -----------------------------------------------------------------------------

  test("a notifier advertises listChanged and subscribe") {
    live.flatMap(_.client.discover).map { d =>
      assertEquals(d.capabilities.tools.flatMap(_("listChanged")), Some(true.asJson))
      assertEquals(d.capabilities.resources.flatMap(_("subscribe")), Some(true.asJson))
    }
  }

  test("listen delivers only the requested events, in order, after the acknowledgement") {
    live.flatMap { l =>
      val filter = SubscriptionFilter.empty.withToolsListChanged.withResources("file:///repo")
      l.client.listen(filter).use { sub =>
        val publish =
          l.notifier.promptsListChanged *> // not requested
            l.notifier.toolsListChanged *>
            l.notifier.resourceUpdated("file:///repository") *> // a different resource, not a sub-resource
            l.notifier.resourceUpdated("file:///repo/src/Main.scala") *>
            l.notifier.resourceUpdated("file:///repo")
        assertEquals(sub.acknowledged, filter)
        publish *> sub.events.take(3).compile.toList.timeout(5.seconds).map { events =>
          assertEquals(
            events,
            List(
              ChangeEvent.ToolsListChanged,
              ChangeEvent.ResourceUpdated("file:///repo/src/Main.scala"),
              ChangeEvent.ResourceUpdated("file:///repo")
            )
          )
        }
      }
    }
  }

  test("the acknowledgement drops what the server cannot send") {
    ServerNotifier[IO]()
      .flatMap { n =>
        val server =
          McpServer.builder[IO](Implementation("tools-only", "1")).withTool(echo("t")).withNotifier(n).build
        McpClient(ClientTransport.local(server), info).flatMap { c =>
          c.listen(SubscriptionFilter.everything("file:///x")).use(sub => IO.pure(sub.acknowledged))
        }
      }
      .map(ack => assertEquals(ack, SubscriptionFilter.empty.withToolsListChanged))
  }

  test("a dynamic tool appears after toolsListChanged, which also clears the client's cache") {
    live.flatMap { l =>
      l.client.listen(SubscriptionFilter.empty.withToolsListChanged).use { sub =>
        for {
          before <- l.client.listTools
          _      <- l.extra.set(Vector("t6"))
          _      <- l.notifier.toolsListChanged
          _      <- sub.events.head.compile.lastOrError.timeout(5.seconds)
          after  <- l.client.listTools
          called <- l.client.callTool("t6")
        } yield {
          assertEquals(before.size, 5)
          assertEquals(after.map(_.name).last, "t6")
          assertEquals(called.text, "t6")
        }
      }
    }
  }

  test("closing the notifier ends listen streams gracefully") {
    live
      .flatMap { l =>
        l.client.listen(SubscriptionFilter.empty.withToolsListChanged).use { sub =>
          l.notifier.toolsListChanged *> l.notifier.close *> sub.events.compile.toList.timeout(5.seconds)
        }
      }
      .map(events => assertEquals(events, List(ChangeEvent.ToolsListChanged)))
  }

  test("the listen result and notifications carry the subscription id") {
    live.flatMap { l =>
      Ref.of[IO, List[JsonRpcMessage.Notification]](Nil).flatMap { seen =>
        val req = JsonRpcMessage.Request(
          RequestId("sub-1"),
          Protocol.Method.SubscriptionsListen,
          JsonObject(
            "notifications" -> SubscriptionFilter.empty.withToolsListChanged.asJson,
            "_meta"         -> RequestMeta(Protocol.Version, ClientCapabilities.empty).asJson
          )
        )
        val run = l.server.handle(req, n => seen.update(_ :+ n))
        for {
          fiber <- run.start
          _     <- seen.get.map(_.nonEmpty).iterateUntil(identity).timeout(5.seconds)
          _     <- l.notifier.toolsListChanged *> l.notifier.close
          resp  <- fiber.joinWithNever
          notes <- seen.get
        } yield {
          assertEquals(
            notes.map(_.method),
            List(Protocol.Method.SubscriptionsAcked, Protocol.Method.ToolsListChanged)
          )
          assert(notes.forall(n => ChangeEvent.subscriptionOf(n).contains(RequestId("sub-1"))))
          resp match {
            case JsonRpcMessage.Success(_, result) =>
              val meta = result("_meta").flatMap(_.asObject)
              assertEquals(meta.flatMap(_(Protocol.Meta.SubscriptionId)), Some("sub-1".asJson))
              assertEquals(ResultType.of(result), ResultType.Complete)
            case other => fail(s"expected a result, got $other")
          }
        }
      }
    }
  }

  test("without a notifier, subscriptions/listen is not found") {
    McpServer
      .builder[IO](Implementation("static", "1"))
      .withTool(echo("t"))
      .build
      .pure[IO]
      .flatMap(s => McpClient(ClientTransport.local(s), info))
      .flatMap(c => errorCode(c.listen(SubscriptionFilter.everything()).use_))
      .assertEquals(McpError.MethodNotFound)
  }
}
