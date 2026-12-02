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

import io.circe.JsonObject
import io.circe.parser.parse
import munit.FunSuite

class McpHeadersSuite extends FunSuite {

  // The "Encoding examples" table of the Streamable HTTP page, row by row.
  List(
    "us-west1"           -> "us-west1",
    "Hello, 世界"          -> "=?base64?SGVsbG8sIOS4lueVjA==?=",
    " padded "           -> "=?base64?IHBhZGRlZCA=?=",
    "line1\nline2"       -> "=?base64?bGluZTEKbGluZTI=?=",
    "=?base64?literal?=" -> "=?base64?PT9iYXNlNjQ/bGl0ZXJhbD89?="
  ).foreach { case (original, wire) =>
    test(s"encodes ${original.replace("\n", "\\n")} as the spec shows") {
      assertEquals(McpHeaders.encode(original), wire)
      assertEquals(McpHeaders.decode(wire), Right(original))
    }
  }

  test("rejects malformed values") {
    assert(McpHeaders.decode("=?base64?!!!?=").isLeft)
    assert(McpHeaders.decode("bad\u0001value").isLeft)
  }

  private def schema(s: String): JsonObject = parse(s).toOption.flatMap(_.asObject).get

  test("finds x-mcp-header annotations, nested ones included") {
    val s = schema("""{"type":"object","properties":{
      "region":{"type":"string","x-mcp-header":"Region"},
      "opts":{"type":"object","properties":{"tenant":{"type":"integer","x-mcp-header":"Tenant"}}},
      "query":{"type":"string"}}}""")
    assertEquals(
      McpHeaders.paramHeaders(s),
      Right(
        List(
          McpHeaders.ParamHeader("Region", List("region")),
          McpHeaders.ParamHeader("Tenant", List("opts", "tenant"))
        )
      )
    )
  }

  test("rejects annotations the spec forbids") {
    val number  = schema("""{"type":"object","properties":{"n":{"type":"number","x-mcp-header":"N"}}}""")
    val inArray = schema(
      """{"type":"object","properties":{"xs":{"type":"array","items":{"type":"string","x-mcp-header":"X"}}}}"""
    )
    val dup = schema(
      """{"type":"object","properties":{"a":{"type":"string","x-mcp-header":"Id"},"b":{"type":"string","x-mcp-header":"ID"}}}"""
    )
    val badToken =
      schema("""{"type":"object","properties":{"a":{"type":"string","x-mcp-header":"has space"}}}""")
    List(number, inArray, dup, badToken).foreach(s => assert(McpHeaders.paramHeaders(s).isLeft, s.toString))
  }

  test("argument values render like the spec says") {
    val args =
      parse("""{"s":"x","i":42,"b":true,"nested":{"v":"deep"},"nil":null}""").toOption.flatMap(_.asObject).get
    assertEquals(McpHeaders.argumentValue(args, List("s")), Some("x"))
    assertEquals(McpHeaders.argumentValue(args, List("i")), Some("42"))
    assertEquals(McpHeaders.argumentValue(args, List("b")), Some("true"))
    assertEquals(McpHeaders.argumentValue(args, List("nested", "v")), Some("deep"))
    assertEquals(McpHeaders.argumentValue(args, List("nil")), None)
    assertEquals(McpHeaders.argumentValue(args, List("absent")), None)
  }

  test("integers compare numerically") {
    assert(McpHeaders.sameValue("42.0", "42"))
    assert(!McpHeaders.sameValue("42", "43"))
  }
}
