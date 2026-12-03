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

import cats.effect.IO
import cats.syntax.all._
import io.circe.{Json, JsonObject}
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.{ClientTransport, McpClient}
import whiskers.server._

/** MCP Apps, server side: the `ui://` HTML resource and the tool linkage. */
class AppsSuite extends CatsEffectSuite {

  private val dashboard = "ui://weather/dashboard"

  private val server = McpServer
    .builder[IO](Implementation("weather", "1"))
    .withResource(
      ServerResource.app[IO](
        dashboard,
        "Weather dashboard",
        Apps.ResourceMeta(
          csp = Some(Apps.Csp(connectDomains = List("https://api.weather.example"))),
          permissions = Some(Apps.Permissions(geolocation = true)),
          prefersBorder = Some(true)
        )
      )(IO.pure("<!doctype html><title>Weather</title>"))
    )
    .withTool(
      ServerTool.simple[IO, JsonObject](
        Tool("forecast", "The forecast", Tool.NoArguments).withApp(dashboard)
      )(_ => IO.pure(CallToolResult.text("sunny")))
    )
    .withTool(
      ServerTool.simple[IO, JsonObject](
        Tool("refresh", "Refreshes the dashboard", Tool.NoArguments)
          .withApp(dashboard, List(Apps.Visibility.App))
      )(_ => IO.pure(CallToolResult.text("ok")))
    )
    .build

  private def client =
    McpClient(ClientTransport.local(server), Implementation("host", "1")).map(_.assumeModern)

  test("the app resource is text/html;profile=mcp-app with its security settings in _meta.ui") {
    client.flatMap(c => (c.listResources, c.readResource(dashboard)).tupled).map { case (listed, contents) =>
      assertEquals(listed.map(_.mimeType), List(Some(Apps.MimeType)))
      val item = contents.head
      assertEquals(item.mimeType, Some(Apps.MimeType))
      val ui = item.meta.flatMap(_("ui")).getOrElse(Json.Null)
      assertEquals(
        ui.hcursor.downField("csp").get[List[String]]("connectDomains"),
        Right(List("https://api.weather.example"))
      )
      assertEquals(
        ui.hcursor.downField("permissions").get[JsonObject]("geolocation"),
        Right(JsonObject.empty)
      )
      assert(ui.hcursor.downField("permissions").downField("camera").failed) // only what was asked for
      assertEquals(ui.hcursor.get[Boolean]("prefersBorder"), Right(true))
    }
  }

  test("tools point at the app through _meta.ui, with visibility") {
    client.flatMap(_.listTools).map { tools =>
      val byName = tools.map(t => t.name -> t).toMap
      assertEquals(byName.values.map(Apps.resourceUriOf).toSet, Set(Option(dashboard)))
      val ui = byName("refresh").asJson.hcursor.downField("_meta").downField("ui")
      assertEquals(ui.get[List[String]]("visibility"), Right(List("app")))
      assert(
        byName("forecast").asJson.hcursor.downField("_meta").downField("ui").downField("visibility").failed
      )
    }
  }

  test("hosts that render apps are recognised by their declared MIME types") {
    assert(Apps.supported(Apps.clientCapability))
    assert(!Apps.supported(ClientCapabilities.empty))
    assert(!Apps.supported(ClientCapabilities.empty.withExtension(Apps.ExtensionId)))
  }

  test("only ui:// URIs can be app resources") {
    intercept[IllegalArgumentException](ServerResource.app[IO]("https://x", "x")(IO.pure("")))
  }

  test("resource contents keep their _meta through a round trip") {
    val c: ResourceContents =
      ResourceContents.Text("ui://a", "<p>", Some(Apps.MimeType), Some(JsonObject("k" -> 1.asJson)))
    assertEquals(c.asJson.as[ResourceContents], Right(c))
  }
}
