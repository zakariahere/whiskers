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

/** Protocol constants for MCP revision 2026-07-28. */
object Protocol {

  /** The revision whiskers speaks. MCP versions are dates, not numbers. */
  val Version: String = "2026-07-28"

  val SupportedVersions: List[String] = List(Version)

  /** Method names. */
  object Method {
    val Discover              = "server/discover"
    val ToolsList             = "tools/list"
    val ToolsCall             = "tools/call"
    val ResourcesList         = "resources/list"
    val ResourceTemplatesList = "resources/templates/list"
    val ResourcesRead         = "resources/read"
    val PromptsList           = "prompts/list"
    val PromptsGet            = "prompts/get"
    val CompletionComplete    = "completion/complete"
    val SubscriptionsListen   = "subscriptions/listen"
    val Cancelled             = "notifications/cancelled"
    val Progress              = "notifications/progress"
    val ElicitationCreate     = "elicitation/create"
    val SamplingCreateMessage = "sampling/createMessage"
    val RootsList             = "roots/list"
  }

  /** Reserved `_meta` keys. */
  object Meta {
    val ProtocolVersion    = "io.modelcontextprotocol/protocolVersion"
    val ClientInfo         = "io.modelcontextprotocol/clientInfo"
    val ClientCapabilities = "io.modelcontextprotocol/clientCapabilities"
    val ServerInfo         = "io.modelcontextprotocol/serverInfo"
    val LogLevel           = "io.modelcontextprotocol/logLevel"
    val SubscriptionId     = "io.modelcontextprotocol/subscriptionId"
    val ProgressToken      = "progressToken"
  }

  /** Streamable HTTP request headers. Names are case-insensitive on the wire. */
  object Header {
    val ProtocolVersion = "MCP-Protocol-Version"
    val Method          = "Mcp-Method"
    val Name            = "Mcp-Name"
    val ParamPrefix     = "Mcp-Param-"
  }

  /** Methods whose `Mcp-Name` header mirrors `params.name` or `params.uri`. */
  val NamedMethods: Set[String] = Set(Method.ToolsCall, Method.ResourcesRead, Method.PromptsGet)
}
