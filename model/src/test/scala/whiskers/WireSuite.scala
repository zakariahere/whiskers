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

import io.circe.parser.parse
import io.circe.syntax._
import io.circe.{Json, JsonObject}
import munit.FunSuite

class WireSuite extends FunSuite {

  // The tools/call body from the Streamable HTTP page of the 2026-07-28 spec.
  private val specToolsCall =
    """{
      |  "jsonrpc": "2.0",
      |  "id": 1,
      |  "method": "tools/call",
      |  "params": {
      |    "name": "get_weather",
      |    "arguments": { "location": "Seattle, WA" },
      |    "_meta": {
      |      "io.modelcontextprotocol/protocolVersion": "2026-07-28",
      |      "io.modelcontextprotocol/clientInfo": { "name": "ExampleClient", "version": "1.0.0" },
      |      "io.modelcontextprotocol/clientCapabilities": {}
      |    }
      |  }
      |}""".stripMargin

  test("parses the spec's tools/call request and its per-request _meta") {
    val req = JsonRpcMessage.parse(specToolsCall) match {
      case Right(r: JsonRpcMessage.Request) => r
      case other                            => fail(s"expected a request, got $other")
    }
    assertEquals(req.id, RequestId(1L))
    assertEquals(req.method, "tools/call")
    val meta = RequestMeta.from(req.params).get.toOption.get
    assertEquals(meta.protocolVersion, "2026-07-28")
    assertEquals(meta.clientInfo.map(_.name), Some("ExampleClient"))
    assertEquals(meta.clientCapabilities, ClientCapabilities.empty)
  }

  test("messages survive a render/parse round trip") {
    val msgs = List[JsonRpcMessage](
      JsonRpcMessage.Request(RequestId("a-1"), "tools/list", JsonObject.empty),
      JsonRpcMessage.Notification("notifications/cancelled", Some(JsonObject("requestId" -> 3.asJson))),
      JsonRpcMessage.Success(RequestId(7L), JsonObject("resultType" -> "complete".asJson)),
      JsonRpcMessage
        .Failure(Some(RequestId(7L)), McpError.unsupportedProtocolVersion("2025-11-25", List("2026-07-28"))),
      JsonRpcMessage.Failure(None, McpError.parseError("bad json"))
    )
    msgs.foreach(m => assertEquals(JsonRpcMessage.parse(JsonRpcMessage.render(m)), Right(m)))
  }

  test("a rendered message is a single line (stdio framing)") {
    val m = JsonRpcMessage.Success(RequestId(1L), JsonObject("text" -> "line1\nline2".asJson))
    assert(!JsonRpcMessage.render(m).contains('\n'))
  }

  test("new MCP error codes sit in the reserved -32020.. range") {
    assertEquals(McpError.HeaderMismatch, -32020)
    assertEquals(McpError.MissingRequiredClientCapability, -32021)
    assertEquals(McpError.UnsupportedProtocolVersion, -32022)
    val e = McpError.unsupportedProtocolVersion("1999-01-01", List("2026-07-28"))
    assertEquals(e.data.flatMap(_.hcursor.get[List[String]]("supported").toOption), Some(List("2026-07-28")))
  }

  test("a result without resultType reads as complete (older servers)") {
    assertEquals(ResultType.of(JsonObject("content" -> Json.arr())), ResultType.Complete)
    assertEquals(ResultType.of(JsonObject("resultType" -> "input_required".asJson)), ResultType.InputRequired)
  }

  test("the spec's InputRequiredResult decodes, keeping request order") {
    val json = parse("""{
      "resultType": "input_required",
      "inputRequests": {
        "github_login": {
          "method": "elicitation/create",
          "params": { "mode": "form", "message": "Please provide your GitHub username",
                      "requestedSchema": { "type": "object", "properties": { "name": { "type": "string" } }, "required": ["name"] } }
        },
        "capital_of_france": {
          "method": "sampling/createMessage",
          "params": { "messages": [], "maxTokens": 100 }
        }
      },
      "requestState": "AEAD-protected blob"
    }""").toOption.get
    val ir = json.as[InputRequired].toOption.get
    assertEquals(ir.inputRequests.map(_._1), Vector("github_login", "capital_of_france"))
    assertEquals(ir.inputRequests.head._2.method, "elicitation/create")
    assertEquals(ir.requestState, Some("AEAD-protected blob"))
  }

  test("unknown fields survive a decode/encode round trip") {
    val json = parse(
      """{"name":"t","inputSchema":{"type":"object"},"icons":[{"src":"x.png"}],"_meta":{"a":1}}"""
    ).toOption.get
    val tool = json.as[Tool].toOption.get
    assertEquals(tool.asJson.asObject.flatMap(_("icons")), json.asObject.flatMap(_("icons")))
    assertEquals(tool.asJson.asObject.flatMap(_("_meta")), json.asObject.flatMap(_("_meta")))
  }

  test("elicitation: {} means form mode only") {
    val caps = parse("""{"elicitation":{}}""").flatMap(_.as[ClientCapabilities]).toOption.get
    assert(caps.supportsElicitationForm)
    assert(!caps.supportsElicitationUrl)
    val urlOnly = parse("""{"elicitation":{"url":{}}}""").flatMap(_.as[ClientCapabilities]).toOption.get
    assert(!urlOnly.supportsElicitationForm)
    assert(urlOnly.supportsElicitationUrl)
  }

  test("content blocks round trip, including resource links") {
    val blocks = List[Content](
      Content.Text("hi"),
      Content.Image("AAAA", "image/png"),
      Content.ResourceLink(Resource("notes://1", "note-1").withMimeType("text/plain")),
      Content.EmbeddedResource(ResourceContents.Text("notes://1", "body", Some("text/plain")))
    )
    blocks.foreach(b => assertEquals(b.asJson.as[Content], Right(b)))
  }
}
