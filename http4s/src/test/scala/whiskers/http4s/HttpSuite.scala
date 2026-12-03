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

package whiskers.http4s

import cats.effect.{Deferred, IO, Ref}
import io.circe.JsonObject
import io.circe.syntax._
import munit.CatsEffectSuite
import org.http4s.client.Client
import org.http4s.headers.`Content-Type`
import org.http4s.implicits._
import org.http4s.{Header, MediaType, Method, Request, Status}
import whiskers._
import whiskers.client.McpClient
import whiskers.server.McpServer

import scala.concurrent.duration._

class HttpSuite extends CatsEffectSuite {

  private val endpoint = uri"http://localhost/mcp"

  private def server: IO[McpServer[IO]] = Deferred[IO, Unit].map(Fixtures.server(_))

  private def http(s: McpServer[IO]): Client[IO] = Client.fromHttpApp(McpRoutes(s).orNotFound)

  private def client: IO[McpClient[IO]] =
    server.flatMap(s => McpClient(HttpClientTransport(http(s), endpoint), Implementation("http-test", "1")))

  /** A hand-built POST: start from correct headers, then break one at a time. */
  private def post(
      method: String,
      params: JsonObject,
      headers: List[Header.ToRaw],
      origin: Option[String] = None,
      bodyVersion: String = Protocol.Version
  ): IO[(Status, Option[Int])] =
    server.flatMap { s =>
      val meta = RequestMeta(bodyVersion, ClientCapabilities.empty).asJson
      val body =
        JsonRpcMessage.render(JsonRpcMessage.Request(RequestId(1L), method, params.add("_meta", meta)))
      val req = Request[IO](Method.POST, endpoint)
        .withEntity(body)
        .withContentType(`Content-Type`(MediaType.application.json))
        .putHeaders(headers: _*)
        .putHeaders(origin.map(o => ("Origin" -> o): Header.ToRaw).toList: _*)
      http(s).run(req).use { resp =>
        resp.bodyText.compile.string.map { b =>
          val code =
            io.circe.parser.parse(b).toOption.flatMap(_.hcursor.downField("error").get[Int]("code").toOption)
          resp.status -> code
        }
      }
    }

  private val base: List[Header.ToRaw] =
    List("MCP-Protocol-Version" -> "2026-07-28", "Mcp-Method" -> "tools/call", "Mcp-Name" -> "add")
  private val addParams =
    JsonObject("name" -> "add".asJson, "arguments" -> JsonObject("a" -> 1.asJson, "b" -> 2.asJson).asJson)

  test("a full client round trip over Streamable HTTP") {
    client
      .flatMap(c => c.discover.product(c.callTool("add", JsonObject("a" -> 20.asJson, "b" -> 22.asJson))))
      .map { case (d, r) =>
        assertEquals(d.supportedVersions, List("2026-07-28"))
        assertEquals(r.text, "42")
      }
  }

  test("correct headers are accepted") {
    post("tools/call", addParams, base).assertEquals(Status.Ok -> None)
  }

  test("header/body mismatches are 400 with -32020") {
    val wrongName   = base.updated(2, ("Mcp-Name" -> "boom"): Header.ToRaw)
    val wrongMethod = base.updated(1, ("Mcp-Method" -> "tools/list"): Header.ToRaw)
    val noName      = base.take(2)
    val noVersion   = base.drop(1)
    for {
      a <- post("tools/call", addParams, wrongName)
      b <- post("tools/call", addParams, wrongMethod)
      c <- post("tools/call", addParams, noName)
      d <- post("tools/call", addParams, noVersion)
    } yield List(a, b, c, d).foreach(r => assertEquals(r, Status.BadRequest -> Some(McpError.HeaderMismatch)))
  }

  test("an unsupported version is 400 with -32022; a header that disagrees with the body is -32020") {
    val oldVersion = base.updated(0, ("MCP-Protocol-Version" -> "2025-11-25"): Header.ToRaw)
    for {
      unsupported <- post("tools/call", addParams, oldVersion, bodyVersion = "2025-11-25")
      disagreeing <- post("tools/call", addParams, oldVersion)
    } yield {
      assertEquals(unsupported, Status.BadRequest -> Some(McpError.UnsupportedProtocolVersion))
      assertEquals(disagreeing, Status.BadRequest -> Some(McpError.HeaderMismatch))
    }
  }

  test("x-mcp-header: the client mirrors the argument, the server checks it") {
    val queryParams = JsonObject(
      "name"      -> "query".asJson,
      "arguments" -> JsonObject("region" -> "us-west1".asJson, "sql" -> "select 1".asJson).asJson
    )
    val headers = List[Header.ToRaw](
      "MCP-Protocol-Version" -> "2026-07-28",
      "Mcp-Method"           -> "tools/call",
      "Mcp-Name"             -> "query"
    )
    for {
      viaClient <- client.flatMap(
        _.callTool("query", JsonObject("region" -> "us-west1".asJson, "sql" -> "select 1".asJson))
      )
      missing <- post("tools/call", queryParams, headers)
      wrong <- post("tools/call", queryParams, headers :+ (("Mcp-Param-Region" -> "eu-west1"): Header.ToRaw))
      right <- post("tools/call", queryParams, headers :+ (("Mcp-Param-Region" -> "us-west1"): Header.ToRaw))
    } yield {
      assertEquals(viaClient.text, "ran in us-west1")
      assertEquals(missing, Status.BadRequest -> Some(McpError.HeaderMismatch))
      assertEquals(wrong, Status.BadRequest   -> Some(McpError.HeaderMismatch))
      assertEquals(right, Status.Ok           -> None)
    }
  }

  test("non-ASCII names travel base64-encoded in Mcp-Name") {
    client.flatMap(_.callTool("café")).map(r => assertEquals(r.text, "☕"))
  }

  test("progress upgrades the response to SSE; plain calls stay JSON") {
    client
      .flatMap { c =>
        Ref.of[IO, Int](0).flatMap { seen =>
          c.withNotificationHandler(_ => seen.update(_ + 1)).callTool("progressive").product(seen.get)
        }
      }
      .map { case (r, n) =>
        assertEquals(r.text, "done")
        assertEquals(n, 2)
      }
  }

  test("GET and DELETE are 405 (no standalone stream, no sessions)") {
    server
      .flatMap { s =>
        List(Method.GET, Method.DELETE).traverse(m => http(s).status(Request[IO](m, endpoint)))
      }
      .assertEquals(List(Status.MethodNotAllowed, Status.MethodNotAllowed))
  }

  test("an unknown method is 404 with -32601") {
    post(
      "completion/complete",
      JsonObject.empty,
      List("MCP-Protocol-Version" -> "2026-07-28", "Mcp-Method" -> "completion/complete")
    )
      .assertEquals(Status.NotFound -> Some(McpError.MethodNotFound))
  }

  test("a foreign Origin is 403 (DNS rebinding)") {
    for {
      evil  <- post("tools/call", addParams, base, Some("https://evil.example"))
      local <- post("tools/call", addParams, base, Some("http://localhost:6274"))
    } yield {
      assertEquals(evil._1, Status.Forbidden)
      assertEquals(local._1, Status.Ok)
    }
  }

  implicit private class TraverseOps[A](xs: List[A]) {
    def traverse[B](f: A => IO[B]): IO[List[B]] = cats.syntax.all.toTraverseOps(xs).traverse(f)
  }

  test("subscriptions/listen is an SSE stream with keep-alive comments the client ignores") {
    whiskers.server
      .ServerNotifier[IO]()
      .flatMap { notifier =>
        val routes = McpRoutes(Fixtures.liveServer(notifier), McpRoutes.Config(keepAlive = Some(20.millis)))
        McpClient(
          HttpClientTransport(Client.fromHttpApp(routes.orNotFound), endpoint),
          Implementation("t", "1")
        )
          .flatMap { c =>
            c.listen(SubscriptionFilter.empty.withResources("notes://1")).use { sub =>
              IO.sleep(100.millis) *> notifier.resourceUpdated("notes://1") *> notifier.close *>
                sub.events.compile.toList.timeout(5.seconds)
            }
          }
      }
      .assertEquals(List(ChangeEvent.ResourceUpdated("notes://1")))
  }

  test("subscriptions/listen without Accept: text/event-stream is 406") {
    whiskers.server
      .ServerNotifier[IO]()
      .flatMap { notifier =>
        val s    = Fixtures.liveServer(notifier)
        val meta = RequestMeta(Protocol.Version, ClientCapabilities.empty).asJson
        val body = JsonRpcMessage.render(
          JsonRpcMessage.Request(
            RequestId(1L),
            Protocol.Method.SubscriptionsListen,
            JsonObject("notifications" -> SubscriptionFilter.everything().asJson, "_meta" -> meta)
          )
        )
        val req = Request[IO](Method.POST, endpoint)
          .withEntity(body)
          .withContentType(`Content-Type`(MediaType.application.json))
          .putHeaders("MCP-Protocol-Version" -> "2026-07-28", "Mcp-Method" -> "subscriptions/listen")
        Client.fromHttpApp(McpRoutes(s).orNotFound).run(req).use(r => IO.pure(r.status))
      }
      .assertEquals(Status.NotAcceptable)
  }

  test("tasks over HTTP: Mcp-Name carries the taskId, and the server checks it") {
    whiskers.server.TaskManager.inMemory[IO](pollInterval = Some(5.millis)).use { mgr =>
      val s = McpServer
        .builder[IO](Implementation("tasks-http", "1"))
        .withTasks(mgr)
        .withTool(
          whiskers.server.ServerTool.task[IO](Tool("deploy", "Deploys", Tool.NoArguments)) { (_, ctx) =>
            ctx.confirm("go", "Deploy?").map(ok => CallToolResult.text(if (ok) "deployed" else "aborted"))
          }
        )
        .build
      val yes     = ElicitResult.Accept(JsonObject("confirm" -> true.asJson)): ElicitResult
      val handler = whiskers.client.InputHandler.elicitation[IO]()(_ => IO.pure(yes))
      for {
        c <- McpClient(HttpClientTransport(http(s), endpoint), Implementation("http-test", "1"))
        tasking = c.assumeModern.withTasks(5.millis).withInputHandler(handler)
        r <- tasking.callTool("deploy")
        _ = assertEquals(r.content, List(Content.Text("deployed")))
        // A tasks/get whose Mcp-Name names another task is a header mismatch.
        h <- tasking.startTool("deploy").map(_.swap.toOption.get)
        meta = RequestMeta(Protocol.Version, Tasks.capability).asJson
        body = JsonRpcMessage.render(
          JsonRpcMessage.Request(
            RequestId(9L),
            Protocol.Method.TasksGet,
            JsonObject("taskId" -> h.taskId.asJson, "_meta" -> meta)
          )
        )
        req = Request[IO](Method.POST, endpoint)
          .withEntity(body)
          .withContentType(`Content-Type`(MediaType.application.json))
          .putHeaders(
            "MCP-Protocol-Version" -> "2026-07-28",
            "Mcp-Method"           -> "tasks/get",
            "Mcp-Name"             -> "not-it"
          )
        status <- http(s).run(req).use(r => IO.pure(r.status))
      } yield assertEquals(status, Status.BadRequest)
    }
  }
}
