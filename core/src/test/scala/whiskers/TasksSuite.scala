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

import cats.effect.{Deferred, IO, Ref}
import io.circe.{Json, JsonObject}
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.{ClientTransport, InputHandler, McpClient}
import whiskers.server._

import scala.concurrent.duration._

final class TaskSetup(
    val manager: TaskManager[IO],
    val notifier: ServerNotifier[IO],
    val server: McpServer[IO],
    val plain: McpClient[IO],   // declares nothing
    val tasking: McpClient[IO], // declares the Tasks extension
    val started: Ref[IO, Int],
    val release: Deferred[IO, Unit]
)

/** The Tasks extension: task handles, polling, input during a task, cancellation, notifications. */
class TasksSuite extends CatsEffectSuite {

  private val info = Implementation("tasks-test", "1")
  private val yes  = ElicitResult.Accept(JsonObject("confirm" -> true.asJson)): ElicitResult

  private def text(r: CallToolResult): String = r.content.collect { case Content.Text(t, _) => t }.mkString

  private def setup(f: TaskSetup => IO[Unit]): IO[Unit] =
    (for {
      notifier <- cats.effect.Resource.eval(ServerNotifier[IO]())
      manager  <- TaskManager.inMemory[IO](
        Some(notifier),
        ttl = Some(1.minute),
        pollInterval = Some(10.millis)
      )
    } yield (notifier, manager)).use { case (notifier, manager) =>
      for {
        started <- Ref.of[IO, Int](0)
        release <- Deferred[IO, Unit]
        server = McpServer
          .builder[IO](Implementation("tasks", "1"))
          .withNotifier(notifier)
          .withTasks(manager)
          // Optional task: a task for clients that declare the extension, a plain call for the rest.
          .withTool(ServerTool.task[IO](Tool("report", "Builds a report", Tool.NoArguments)) { (_, ctx) =>
            started.update(_ + 1) *> ctx.status("crunching") *> IO.sleep(30.millis) *>
              IO.pure(CallToolResult.text(s"report (task=${ctx.taskId.isDefined})"))
          })
          .withTool(ServerTool.task[IO](Tool("deploy", "Deploys after a confirmation", Tool.NoArguments)) {
            (_, ctx) =>
              ctx
                .confirm("go", "Deploy to production?")
                .map(ok => CallToolResult.text(if (ok) "deployed" else "aborted"))
          })
          .withTool(
            ServerTool.task[IO](Tool("wait", "Runs until released", Tool.NoArguments), required = true) {
              (_, _) => release.get.as(CallToolResult.text("released"))
            }
          )
          .withTool(ServerTool.task[IO](Tool("broken", "Fails with a protocol error", Tool.NoArguments)) {
            (_, _) =>
              IO.raiseError(McpException(McpError.invalidParams("no such region")))
          })
          .withTool(ServerTool.task[IO](Tool("throws", "Throws", Tool.NoArguments)) { (_, _) =>
            IO.raiseError(new RuntimeException("disk full"))
          })
          .withTool(ServerTool.task[IO](Tool("greedy", "Reuses a key", Tool.NoArguments)) { (_, ctx) =>
            ctx.ask("k", InputRequest.confirm("one")) *> ctx
              .ask("k", InputRequest.confirm("two"))
              .as(CallToolResult.text("unreachable"))
          })
          .build
        plain <- McpClient(ClientTransport.local(server), info).map(_.assumeModern)
        handler = InputHandler.elicitation[IO]()(_ => IO.pure(yes))
        tasking = plain.withTasks(5.millis).withInputHandler(handler)
        _ <- f(new TaskSetup(manager, notifier, server, plain, tasking, started, release))
      } yield ()
    }

  private def errorOf(io: IO[?]): IO[McpError] =
    io.attempt.map {
      case Left(McpException(e)) => e
      case other                 => fail(s"expected an McpException, got $other")
    }

  private def eventually[A](io: IO[A])(p: A => Boolean): IO[A] =
    io.flatMap(a => if (p(a)) IO.pure(a) else IO.sleep(5.millis) *> eventually(io)(p)).timeout(5.seconds)

  test("the server advertises the extension") {
    setup(s => s.plain.discover.map(d => assert(d.capabilities.supportsExtension(Tasks.ExtensionId))))
  }

  test("a client that declares tasks gets a handle, then the result by polling") {
    setup { s =>
      for {
        started <- s.tasking.startTool("report")
        task = started.swap.getOrElse(fail("expected a task handle"))
        _    = assertEquals(task.status, TaskStatus.Working)
        _    = assertEquals(task.ttlMs, Some(60000L))
        _    = assertEquals(task.pollIntervalMs, Some(10L))
        done <- s.tasking.awaitTask(task)
        _ = assertEquals(text(done), "report (task=true)")
        last <- s.tasking.getTask(task.taskId)
        _ = assertEquals(last.status, TaskStatus.Completed)
        _ = assertEquals(last.task.statusMessage, Some("crunching"))
        // callTool hides all of it
        again <- s.tasking.callTool("report")
      } yield assertEquals(text(again), "report (task=true)")
    }
  }

  test("CreateTaskResult is flat, typed `task`, and created durably before it is returned") {
    setup { s =>
      val meta = RequestMeta(Protocol.Version, Tasks.capability)
      val req  = JsonRpcMessage.Request(
        RequestId(1),
        Protocol.Method.ToolsCall,
        JsonObject("name" -> "wait".asJson, "_meta" -> meta.asJson)
      )
      s.server.handle(req, _ => IO.unit).flatMap {
        case JsonRpcMessage.Success(_, r) =>
          assertEquals(r("resultType"), Some("task".asJson))
          assert(r("ttlMs").isDefined && r("createdAt").isDefined)
          val id = r("taskId").flatMap(_.asString).get
          s.manager.get(id, None).map(d => assertEquals(d.map(_.status), Some(TaskStatus.Working)))
        case other => IO(fail(s"unexpected $other"))
      }
    }
  }

  test("an optional task tool runs synchronously for a client without the extension") {
    setup(s => s.plain.callTool("report").map(r => assertEquals(text(r), "report (task=false)")))
  }

  test("a required task tool refuses a client without the extension with -32021 naming it") {
    setup { s =>
      errorOf(s.plain.callTool("wait")).map { e =>
        assertEquals(e.code, McpError.MissingRequiredClientCapability)
        val ext = e.data.flatMap(_.hcursor.downField("requiredCapabilities").downField("extensions").focus)
        assertEquals(ext, Some(Json.obj(Tasks.ExtensionId -> Json.obj())))
      }
    }
  }

  test("input during a task: input_required, answered with tasks/update") {
    setup(s => s.tasking.callTool("deploy").map(r => assertEquals(text(r), "deployed")))
  }

  test("the same body asks through MRTR rounds when the client has no tasks") {
    setup { s =>
      s.plain
        .withInputHandler(InputHandler.elicitation[IO]()(_ => IO.pure(yes)))
        .callTool("deploy")
        .map(r => assertEquals(text(r), "deployed"))
    }
  }

  test("input_required is visible to pollers, and a partial update keeps it") {
    setup { s =>
      for {
        h <- s.tasking.startTool("deploy").map(_.swap.toOption.get)
        d <- eventually(s.tasking.getTask(h.taskId))(_.status == TaskStatus.InputRequired)
        _ = assertEquals(d.inputRequests.map(_._1), Vector("go"))
        _     <- s.tasking.updateTask(h.taskId, Vector("unknown" -> Json.True)) // ignored, as the spec asks
        still <- s.tasking.getTask(h.taskId)
        _ = assertEquals(still.status, TaskStatus.InputRequired)
        _    <- s.tasking.updateTask(h.taskId, Vector("go" -> yes.asJson))
        done <- eventually(s.tasking.getTask(h.taskId))(_.status.isTerminal)
      } yield assertEquals(done.result.flatMap(_("content")).isDefined, true)
    }
  }

  test("tasks/cancel stops a running task") {
    setup { s =>
      for {
        h <- s.tasking.startTool("wait").map(_.swap.toOption.get)
        _ <- s.tasking.cancelTask(h.taskId)
        d <- eventually(s.tasking.getTask(h.taskId))(_.status.isTerminal)
        _ = assertEquals(d.status, TaskStatus.Cancelled)
        e <- errorOf(s.tasking.awaitTask(h))
      } yield assert(e.message.contains("cancelled"), e.message)
    }
  }

  test("cancelling the waiting fiber cancels the task on the server") {
    setup { s =>
      s.notifier.subscribe.use { events =>
        for {
          fiber <- s.tasking.callTool("wait").start
          id    <- events
            .collect { case ChangeEvent.TaskUpdated(d) => d.taskId }
            .head
            .compile
            .lastOrError
            .timeout(5.seconds)
          _ <- fiber.cancel
          d <- eventually(s.manager.get(id, None))(_.exists(_.status.isTerminal))
        } yield assertEquals(d.map(_.status), Some(TaskStatus.Cancelled))
      }
    }
  }

  test("a JSON-RPC error fails the task; a thrown exception completes it with isError") {
    setup { s =>
      for {
        e <- errorOf(s.tasking.callTool("broken"))
        _ = assertEquals(e.code, McpError.InvalidParams)
        r <- s.tasking.callTool("throws")
      } yield {
        assert(r.isError)
        assertEquals(text(r), "disk full")
      }
    }
  }

  test("reusing an input key fails the task") {
    setup { s =>
      errorOf(s.tasking.callTool("greedy")).map(e => assert(e.message.contains("already used"), e.message))
    }
  }

  test("tasks/* need the extension on the request, and an id the caller owns") {
    setup { s =>
      for {
        h <- s.tasking.startTool("wait").map(_.swap.toOption.get)
        e <- errorOf(s.plain.getTask(h.taskId))
        _ = assertEquals(e.code, McpError.MissingRequiredClientCapability)
        u <- errorOf(s.tasking.getTask("nope"))
        _ = assertEquals(u.code, McpError.InvalidParams)
        c <- errorOf(s.tasking.cancelTask("nope"))
        _ = assertEquals(c.code, McpError.InvalidParams)
        // Another user's token sees nothing.
        other = Some(AuthInfo(Some("mallory"), Some("app"), Set.empty))
        seen <- s.manager.get(h.taskId, other)
        _ = assertEquals(seen, None)
        _ <- s.release.complete(())
      } yield ()
    }
  }

  test("subscriptions/listen with taskIds streams notifications/tasks for the caller's tasks only") {
    setup { s =>
      for {
        h <- s.tasking.startTool("wait").map(_.swap.toOption.get)
        _ <- s.tasking.listen(SubscriptionFilter.empty.withTaskIds(h.taskId, "someone-elses")).use { sub =>
          assertEquals(sub.acknowledged.taskIds, List(h.taskId))
          s.release.complete(()) *>
            sub.events
              .collect { case ChangeEvent.TaskUpdated(d) => d }
              .find(_.status.isTerminal)
              .compile
              .lastOrError
              .timeout(5.seconds)
              .map { d =>
                assertEquals(d.taskId, h.taskId)
                assertEquals(d.result.flatMap(_("content")).flatMap(_.asArray).map(_.size), Some(1))
              }
        }
      } yield ()
    }
  }

  test("listening for tasks without declaring the extension is -32021") {
    setup { s =>
      errorOf(s.plain.listen(SubscriptionFilter.empty.withTaskIds("x")).use_)
        .map(e => assertEquals(e.code, McpError.MissingRequiredClientCapability))
    }
  }

  test("a server builder refuses a required task tool without a TaskManager") {
    intercept[IllegalArgumentException] {
      McpServer
        .builder[IO](info)
        .withTool(ServerTool.task[IO](Tool("x", "x", Tool.NoArguments), required = true)((_, _) => IO.never))
        .build
    }
  }

  test("DetailedTask round-trips, with status-specific fields") {
    val now  = java.time.Instant.parse("2026-12-03T10:00:00Z")
    val base = Task("t1", TaskStatus.Completed, Some("done"), now, now, None, Some(500L))
    val d    = DetailedTask(base, result = Some(CallToolResult.text("hi").asJson.asObject.get))
    val json = d.asJson
    assertEquals(json.hcursor.get[Option[Long]]("ttlMs"), Right(None)) // present, as null: unlimited
    assert(json.asObject.exists(_.contains("ttlMs")))
    assertEquals(json.as[DetailedTask], Right(d))
    assert(Json.obj("taskId" -> "x".asJson, "status" -> "failed".asJson).as[DetailedTask].isLeft)
  }
}
