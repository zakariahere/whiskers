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

import cats.effect.{Async, Resource}
import com.comcast.ip4s._
import fs2.io.net.Network
import org.http4s.{Headers, Uri}
import org.http4s.ember.client.EmberClientBuilder
import org.http4s.ember.server.EmberServerBuilder
import org.http4s.server.Server
import whiskers.Implementation
import whiskers.http4s.auth.{Authorizer, OAuthClient, OAuthConfig, ResourceAuth, TokenStore}
import whiskers.client.McpClient
import whiskers.server.McpServer

/** Ready-made Ember wiring for the common cases. */
object WhiskersEmber {

  /** Serves `mcp` at `http://host:port/<path>`. Binds to loopback by default, as the spec advises. */
  def server[F[_]: Async: Network](
      mcp: McpServer[F],
      host: Host = ipv4"127.0.0.1",
      port: Port = port"8080",
      config: McpRoutes.Config = McpRoutes.Config(),
      auth: Option[ResourceAuth[F]] = None
  ): Resource[F, Server] =
    EmberServerBuilder
      .default[F]
      .withHost(host)
      .withPort(port)
      .withHttpApp(McpRoutes(mcp, config, auth).orNotFound)
      .build

  /** A client for the MCP endpoint at `endpoint`, with its own Ember HTTP client. */
  def client[F[_]: Async: Network](
      endpoint: Uri,
      info: Implementation,
      headers: Headers = Headers.empty
  ): Resource[F, McpClient[F]] =
    EmberClientBuilder
      .default[F]
      .build
      .evalMap(http => McpClient(HttpClientTransport(http, endpoint, headers), info))

  /**
   * A client for an OAuth-protected MCP endpoint: logs in through `authorizer` on the first `401`, then
   * refreshes and steps up as needed. See [[whiskers.http4s.auth.OAuthClient]].
   */
  def oauthClient[F[_]: Async: Network](
      endpoint: Uri,
      info: Implementation,
      config: OAuthConfig,
      authorizer: Authorizer[F],
      store: Option[TokenStore[F]] = None
  ): Resource[F, McpClient[F]] =
    EmberClientBuilder
      .default[F]
      .build
      .evalMap(http => OAuthClient(http, endpoint.copy(fragment = None), config, authorizer, store))
      .evalMap(authed => McpClient(HttpClientTransport(authed, endpoint), info))
}
