<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/logo-mark-dark.svg">
    <img src="docs/assets/logo-mark.svg" width="96" alt="whiskers">
  </picture>
</p>

<h1 align="center">whiskers</h1>

<p align="center">A pure-Scala <a href="https://modelcontextprotocol.io">Model Context Protocol</a> client and server,<br>built on Cats Effect and fs2. Speaks MCP <b>2026-07-28</b>.</p>

<p align="center">
  <a href="https://central.sonatype.com/artifact/io.github.zakariahere/whiskers_2.13"><img src="https://img.shields.io/maven-central/v/io.github.zakariahere/whiskers_2.13?label=maven%20central&color=5B4BE8" alt="Maven Central"></a>
  <a href="https://javadoc.io/doc/io.github.zakariahere/whiskers_3"><img src="https://javadoc.io/badge2/io.github.zakariahere/whiskers_3/scaladoc.svg?color=5B4BE8" alt="Scaladoc"></a>
  <a href="https://github.com/zakariahere/whiskers/actions/workflows/ci.yml"><img src="https://github.com/zakariahere/whiskers/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <img src="https://img.shields.io/badge/scala-2.13%20%7C%203-DC322F" alt="Scala 2.13 | 3">
  <a href="https://modelcontextprotocol.io/specification/2026-07-28"><img src="https://img.shields.io/badge/MCP-2026--07--28-3DE0B8" alt="MCP 2026-07-28"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-Apache%202.0-blue" alt="Apache 2.0"></a>
</p>

> **Community project.** whiskers is an independent implementation of the open MCP specification. It is
> not affiliated with or endorsed by Anthropic or the Model Context Protocol project.

*A cat's whiskers are how it senses the world around it. MCP is how a model does.* 🐱

MCP revision 2026-07-28, the one people call "MCP 2.0", is a rewrite of the protocol's core. The
`initialize` handshake and sessions are gone, servers no longer call clients, and every request stands on its
own. whiskers is built for that revision from the start rather than adapted to it:

- **Stateless servers.** Every request carries its own `_meta` (protocol version, client info, capabilities), so
  a whiskers server is a pure `Request => F[Response]`. Any instance can answer any request, behind a plain
  round-robin load balancer or on serverless.
- **Multi Round-Trip Requests in direct style.** `ctx.confirm("sure", "Delete it?") { ok => ... }` reads like a
  blocking question. Under the hood the server answers `input_required` and the client retries. Earlier answers
  travel in a `requestState` that you can sign with HMAC.
- **Both transports.** On **stdio**, each request runs on its own fiber and `notifications/cancelled` really
  cancels it. On **Streamable HTTP** (http4s), every mirrored header is checked against the body, and
  responses switch to SSE only when there is progress to stream.
- **A client that does the work.** `McpClient` handles MRTR rounds, follows cursors, caches lists for the
  `ttlMs` the server allows, and sends the `Mcp-Param-*` headers declared with `x-mcp-header`. It also falls
  back to the 2025 `initialize` handshake when a server is older, and runs the OAuth flow when a server asks for
  it.
- **The extensions too.** Tasks, Skills and the server side of MCP Apps.
- **Interoperable.** Verified against the official MCP TypeScript SDK v2 client over stdio and HTTP.
- **Typelevel stack.** Cats Effect 3, fs2, circe, http4s 0.23. Scala 2.13 and 3.

## Contents

- [Installing](#installing)
- [A server in 30 lines](#a-server-in-30-lines)
- [A client](#a-client)
- [Multi Round-Trip Requests](#multi-round-trip-requests)
- [Transports](#transports)
- [Testing your server](#testing-your-server)
- [Live updates: `subscriptions/listen`](#live-updates-subscriptionslisten)
- [Completion and pagination](#completion-and-pagination)
- [Talking to 2025 servers](#talking-to-2025-servers)
- [Authorization](#authorization)
- [Extensions](#extensions): Tasks, Skills, MCP Apps
- [Spec coverage](#spec-coverage)
- [Building and releasing](#building-and-releasing)

## Installing

```scala
libraryDependencies ++= Seq(
  "io.github.zakariahere" %% "whiskers"        % "0.2.0", // server, client, stdio
  "io.github.zakariahere" %% "whiskers-http4s" % "0.2.0"  // Streamable HTTP (optional)
)
```

The 0.2 features below (listen, completion, legacy fallback, authorization, extensions) are on `main` ahead of
the 0.2.0 release. To try them now, run `sbt +publishLocal` and depend on the version it prints.

With scala-cli:

```scala
//> using dep io.github.zakariahere::whiskers-http4s:0.2.0
```

| Artifact | Contents | Depends on |
|---|---|---|
| `whiskers-model` | Wire types and codecs: JSON-RPC, `_meta`, MRTR, tools, resources, prompts, header rules | cats-core, circe |
| `whiskers` | `McpServer`, `McpClient`, stdio transport | model, Cats Effect, fs2 |
| `whiskers-http4s` | `McpRoutes`, `HttpClientTransport`, `WhiskersEmber` | whiskers, http4s (Ember) |

## A server in 30 lines

```scala
import cats.effect.{IO, IOApp}
import io.circe.syntax._
import io.circe.{Decoder, Json, JsonObject}
import whiskers._
import whiskers.server._
import whiskers.stdio.StdioServer

object Hello extends IOApp.Simple {

  final case class Greet(name: String)
  implicit val greetDecoder: Decoder[Greet] = Decoder.forProduct1("name")(Greet.apply)

  val greet: Tool = Tool(
    "greet",
    "Says hello to someone",
    JsonObject(
      "type"       -> "object".asJson,
      "properties" -> Json.obj("name" -> Json.obj("type" -> "string".asJson)),
      "required"   -> List("name").asJson
    )
  )

  val server: McpServer[IO] = McpServer
    .builder[IO](Implementation("hello", "1.0.0"))
    .withInstructions("Greets people. Ask before resetting.")
    .withTool(ServerTool.simple[IO, Greet](greet)(g => IO.pure(CallToolResult.text(s"Hello, ${g.name}!"))))
    // Multi Round-Trip: ask the user first. Nothing is held in memory between the two requests.
    .tool(Tool("reset", "Forgets everyone", Tool.NoArguments)) { (_, ctx) =>
      ctx.confirm("sure", "Really forget everyone?") {
        case true  => IO.pure(Reply.complete(CallToolResult.text("Done. Who are you again?")))
        case false => IO.pure(Reply.complete(CallToolResult.text("Kept everyone.")))
      }
    }
    .build

  def run: IO[Unit] = StdioServer.run(server)
}
```

This is [`examples/Hello.scala`](examples/src/main/scala/whiskers/examples/Hello.scala), so the build compiles it.
To serve the same server over HTTP instead, replace `run` with
`WhiskersEmber.server(server).useForever`, which listens on `http://127.0.0.1:8080/mcp`.

Besides tools, a server can offer **resources** (`ServerResource.text`), **resource templates** such as
`notes://{id}` (`ServerResourceTemplate`), and **prompts** (`ServerPrompt.simple`). `server/discover`,
capability advertising, `ttlMs`/`cacheScope` (`.withListCache(CachePolicy.publicFor(...))`) and the spec's error
codes are handled for you.

There are two kinds of failure:

- **Tool failures** become `isError` results that the model can read and react to. Arguments that don't decode
  and exceptions thrown by your handler both end up here.
- **Protocol problems** become JSON-RPC errors with the spec's codes: an unknown tool or a missing `_meta` is
  `-32602`, an unsupported version is `-32022`, and a missing client capability is `-32021`.

## A client

```scala
import cats.effect.IO
import io.circe.JsonObject
import io.circe.syntax._
import org.http4s.implicits._
import whiskers._
import whiskers.client.InputHandler
import whiskers.http4s.WhiskersEmber

// How your app answers the server's questions: show a dialog, open a URL, ...
val ui = InputHandler.elicitation[IO]() { request =>
  IO.pure(ElicitResult.Accept(JsonObject("confirm" -> true.asJson)))
}

WhiskersEmber.client[IO](uri"http://127.0.0.1:8080/mcp", Implementation("my-app", "1.0.0")).use { mcp =>
  val client = mcp.withInputHandler(ui)
  for {
    info  <- client.discover            // optional: versions, capabilities, instructions
    tools <- client.listTools           // cached for the server's ttlMs
    hello <- client.callTool("greet", JsonObject("name" -> "Zak".asJson))
    reset <- client.callTool("reset")   // the confirmation round trip happens inside
  } yield (hello.text, reset.text)
}
```

There is no `connect` step and no session to keep alive. A client is ready as soon as it has a transport.

## Multi Round-Trip Requests

In 2026-07-28 a server can no longer send requests to the client in the middle of a call. When it needs input
(an elicitation, and the deprecated sampling or roots), it **returns** `input_required`. The client then sends
the original request again, adding the answers:

```mermaid
sequenceDiagram
    participant C as McpClient
    participant S as McpServer
    C->>S: tools/call reset (id 1)
    Note over S: ctx.confirm("sure", ...)<br/>no answer yet
    S-->>C: input_required {sure: elicitation/create}, requestState
    Note over C: InputHandler asks the user
    C->>S: tools/call reset (id 2) + inputResponses + requestState
    Note over S: handler runs again from the top,<br/>ctx.confirm now has its answer
    S-->>C: result: "Done."
```

`ctx.ask`, `ctx.elicit` and `ctx.confirm` all follow this pattern. If the answer is already present, your
continuation runs. If it isn't, the request ends right there with `input_required`. Several questions in a row
work because earlier answers ride along in `requestState`.

The spec treats `requestState` as attacker-controlled. In production, sign it:

```scala
McpServer.builder[IO](info).withRequestState(RequestState.signed(secretKey)) // 32+ bytes, shared by all instances
```

Signed state is bound to the method and the tool, prompt or resource name, and it expires (10 minutes by
default). A client cannot forge it, replay it later, or move it to another tool. If a client asks for something
it never declared (`elicitation` in its `clientCapabilities`), the server answers `-32021`, so a request can
never hang waiting for input that will not come.

## Transports

**stdio** is what desktop hosts such as Claude Code launch:

```scala
StdioServer.run(server)                                           // server side
StdioClient.process[IO]("java", List("-cp", cp, "my.Server"))     // client side: Resource[IO, ClientTransport[IO]]
```

Only protocol messages may go to stdout, so send your logs to stderr. Register a stdio server with Claude Code:

```powershell
claude mcp add hello -- java -cp "<classpath>" whiskers.examples.Hello
```

**Streamable HTTP** gets a single endpoint, one POST per message, and no GET stream or sessions (those return
405):

```scala
val routes: HttpRoutes[IO] = McpRoutes(server)                     // mount it in your own http4s app
WhiskersEmber.server(server, port = port"8080")                    // or let whiskers run Ember
HttpClientTransport(httpClient, uri, Headers(Authorization(...)))  // client side, with your auth header
```

On every request the routes check:

- **`MCP-Protocol-Version` / `Mcp-Method` / `Mcp-Name`** against the body. Gateways route on headers while the
  server acts on the body, so the two must never disagree. A mismatch is a `400` with `-32020`.
- **`Mcp-Param-*`** for tool parameters annotated with `x-mcp-header`, after decoding the
  `=?base64?…?=` sentinel and comparing integers numerically.
- **`Origin`**: loopback only by default, against DNS rebinding (`McpRoutes.Config(allowOrigin = ...)`).
  `WhiskersEmber.server` also binds to `127.0.0.1` by default.

## Testing your server

`ClientTransport.local` connects a client to a server in the same JVM. Every message still goes through JSON
text, so your tests exercise the real codecs, with no ports and no processes:

```scala
for {
  client <- McpClient(ClientTransport.local(server), Implementation("test", "0"))
  result <- client.callTool("greet", JsonObject("name" -> "cat".asJson))
} yield assertEquals(result.text, "Hello, cat!")
```

## Live updates: `subscriptions/listen`

Change notifications are opt-in and travel on one long-lived request. Attach a `ServerNotifier` and publish to it
whenever something changes. The server then advertises `listChanged` and `subscribe`:

```scala
for {
  notifier <- ServerNotifier[IO]()
  server    = McpServer.builder[IO](info).withNotifier(notifier).withDynamicTools(registry.get)./* ... */.build
  _        <- notifier.toolsListChanged            // after the registry changed
  _        <- notifier.resourceUpdated("notes://3") // reaches subscribers of notes://3 and of notes://
} yield ()
```

On the client, `listen` is a `Resource`. It is ready once the server has acknowledged the filter, and releasing
it closes the stream:

```scala
client.listen(SubscriptionFilter.empty.withToolsListChanged.withResources("notes://")).use { sub =>
  sub.events.evalMap(e => IO.println(s"changed: $e")).compile.drain
}
```

`sub.acknowledged` says which kinds the server agreed to send. A `ToolsListChanged` event also drops the client's
cached tool list. Over HTTP the stream is SSE with keep-alive comments (`McpRoutes.Config(keepAlive = ...)`).
Over stdio, several streams share the pipe and are told apart by their `subscriptionId`.

## Completion and pagination

```scala
ServerPrompt.simple[IO](review)(render).withArgumentValues("language")(_ => IO.pure(Seq("scala", "python")))
ServerResourceTemplate[IO](repos)(read)
  .withVariableValues("owner")(_ => IO.pure(owners))
  .withVariableValues("repo")(filled => reposOf(filled("owner")))  // sees the values already chosen

client.complete(CompletionRef.PromptRef("review"), "language", "sc") // Completion(List("scala"), ...)
```

`withVariableValues` and `withArgumentValues` keep the candidates that start with what the user typed, at most
100 of them. For full control, use `withCompletion(req => ...)`.

`.withPageSize(50)` splits every list into pages. Cursors are opaque and stateless (a list name plus an offset),
so any instance can serve the next page, and a forged cursor gets `-32602`. `McpClient.listTools` and friends
follow the cursors for you. `listPage` gets one page at a time.

## Talking to 2025 servers

Most MCP servers in the wild still speak the `initialize`-era revisions (2024-11-05 to 2025-11-25). Before its
first request, `McpClient` probes with `server/discover`. A server that answers it, or answers with a 2026 error
code, is modern. Anything else (another error, a non-JSON-RPC reply, silence) means a legacy server, and the
client performs the old handshake once and keeps using the same API:

```scala
client.protocolEra  // Era.Modern, or Era.Legacy("2025-11-25")
client.withEraProbeTimeout(3.seconds) // how long a silent server gets (default 10s)
client.assumeModern                   // skip the probe when you know
```

Against a legacy server, the server's own requests (elicitation, sampling, roots, ping) are answered by your
`InputHandler`, and over HTTP the `Mcp-Session-Id` session is kept for you. Two things have no 2025 equivalent:
`listen` fails with `-32601`, and a session the server drops (HTTP 404) is not re-established. This was checked
against the official `server-everything`, both its 2025 build and its 2026 build.

## Authorization

On Streamable HTTP, a server can require OAuth 2.1 access tokens. `ResourceAuth` serves the Protected Resource
Metadata (RFC 9728), answers `401` with `WWW-Authenticate: Bearer resource_metadata=...`, and answers `403`
`insufficient_scope` when a tool needs more scope than the token has:

```scala
val auth = new ResourceAuth[IO](
  ProtectedResource(uri"https://mcp.example.com/mcp", List("https://auth.example.com"), List("notes:read")),
  TokenValidator.introspection(http, uri"https://auth.example.com/introspect", uri"https://mcp.example.com/mcp"),
  ResourceAuth.scopesByTool(Map("delete_note" -> Set("notes:write")))
)
WhiskersEmber.server(server, auth = Some(auth))  // handlers read the caller from ctx.auth
```

Tokens are checked for their audience (RFC 8707): a token issued for another server is refused.

The client side handles the whole flow. It discovers the authorization server and checks that its metadata names
the exact `issuer`. It then registers (pre-registered credentials, a Client ID Metadata Document, or Dynamic
Client Registration as a fallback) and runs PKCE (S256) with `resource` indicators. The redirect is validated by
`iss` (RFC 9207) before `state`. Tokens are refreshed before they expire, and a `403` steps up to the union of
scopes:

```scala
WhiskersEmber.oauthClient[IO](
  uri"https://mcp.example.com/mcp",
  Implementation("my-app", "1.0.0"),
  OAuthConfig(Authorizer.loopbackRedirect(port"8765"), clientName = "My App"),
  Authorizer.loopback[IO](port"8765", open = Some(Authorizer.openInBrowser[IO](_)))
).use(client => client.listTools)
```

`Authorizer.loopback` opens the browser and catches the redirect on `127.0.0.1`. An OAuth failure is fatal, so
the client never falls back to the legacy protocol because of one. Authorization is for HTTP only: the spec says
stdio servers take credentials from their environment.

## Extensions

Extensions are negotiated per request in `capabilities.extensions`. whiskers implements the three official ones.

### Tasks (`io.modelcontextprotocol/tasks`)

Long-running tools return a task handle at once. The client polls `tasks/get`, or listens for
`notifications/tasks`, until the task is done. A task tool is written in direct style: `ctx.ask` *waits* for the
answer, because a task lives in one fiber:

```scala
TaskManager.inMemory[IO](notifier = Some(notifier)).use { tasks =>
  val server = McpServer.builder[IO](info).withNotifier(notifier).withTasks(tasks)
    .withTool(ServerTool.task[IO](Tool("deploy", "Deploys the app", Tool.NoArguments)) { (_, ctx) =>
      for {
        ok <- ctx.confirm("go", "Deploy to production?")  // the task sits in input_required meanwhile
        _  <- ctx.status("rolling out")                    // the statusMessage pollers see
      } yield CallToolResult.text(if (ok) "deployed" else "aborted")
    })
    .build
  /* ... */
}

client.withTasks().callTool("deploy")  // polls and answers input_required for you
client.withTasks().startTool("deploy") // Left(task): keep the id, then awaitTask / getTask / cancelTask
```

The same body also serves clients that don't declare the extension. It runs inline, and `ask` turns into MRTR
rounds. `ServerTool.task(tool, required = true)` refuses those clients with `-32021` instead. Cancelling the
fiber that waits on a task also sends `tasks/cancel`. Task ids are random UUIDs bound to the caller's token
(`sub` and `client_id`): any other caller is told the task does not exist. Over HTTP, `tasks/*` requests carry
`Mcp-Name: <taskId>` so that a load balancer can pin a task to the instance that runs it.

### Skills (`io.modelcontextprotocol/skills`)

Publish [Agent Skills](https://agentskills.io) as `skill://` resources. Each skill directory with a `SKILL.md`
becomes one:

```scala
SkillRegistry.fromDirectory[IO](Paths.get(sys.props("user.home"), ".claude", "skills")).map { skills =>
  McpServer.builder[IO](info).withSkills(skills).build
}
```

The server answers `skills/list` and `skills/get` with the frontmatter, parsed from YAML and passed on verbatim,
plus a manifest with each file's `sha256` digest and size. Files are served through `resources/read` (text or
blob), and directories through `resources/directory/read`. Skill names must match their directory, nested skills
count as files of their parent, and dotfiles are skipped. `SkillRegistry.of(Bundle(...))` builds a registry in
memory. On the client, `listSkills`, `getSkill` and `readDirectory` fetch the entries, and `Skill.verify(entry,
contents)` checks a file against its digest, which the spec requires before a host uses it.

### MCP Apps (`io.modelcontextprotocol/ui`)

A tool can name an HTML `ui://` resource that the host renders in a sandboxed iframe. Nearly all of this
extension happens in the host. On the server, you publish the HTML with its sandbox settings and point tools at
it:

```scala
.withResource(ServerResource.app[IO]("ui://weather/dashboard", "Weather",
  Apps.ResourceMeta(csp = Some(Apps.Csp(connectDomains = List("https://api.weather.example")))))(html))
.withTool(ServerTool.simple[IO, City](Tool(/* ... */).withApp("ui://weather/dashboard"))(forecast))
```

`Apps.supported(ctx.clientCapabilities)` tells you whether the host will render the app, and
`List(Apps.Visibility.App)` hides a tool from the model so that only the app can call it. This follows the
extension's stable revision, 2026-01-26.

## Spec coverage

| Feature | |
|---|---|
| Per-request `_meta`, `server/discover`, version errors (`-32022`) | ✅ |
| Tools, typed arguments, `isError` results, `structuredContent` | ✅ |
| Resources, URI templates (`{var}`, `{+var}`), prompts | ✅ |
| MRTR: `input_required`, `inputResponses`, `requestState` (HMAC-signed) | ✅ |
| Elicitation (form and URL); sampling and roots (deprecated by the spec) as input requests | ✅ |
| Progress notifications, cancellation | ✅ |
| `ttlMs` / `cacheScope`, deterministic list order | ✅ |
| stdio transport | ✅ |
| Streamable HTTP with header validation, `x-mcp-header`, Base64 sentinel, Origin checks | ✅ |
| `subscriptions/listen`: list changes, resource subscriptions, SSE keep-alive, stdio demultiplexing | ✅ 0.2 |
| `completion/complete`, opaque server-side pagination cursors, dynamic registries | ✅ 0.2 |
| Fallback to `initialize`-era (2025) servers over stdio and HTTP | ✅ 0.2 |
| Authorization: Protected Resource Metadata, audience checks, OAuth 2.1 + PKCE client, CIMD, DCR, RFC 9207 `iss`, step-up | ✅ 0.2 |
| Extension: Tasks (server and client, `notifications/tasks`, `Mcp-Name` routing) | ✅ 0.2 |
| Extension: Skills over MCP (`skills/list`, `skills/get`, `resources/directory/read`, digests) | ✅ 0.2 |
| Extension: MCP Apps, server side (`ui://` resources, `_meta.ui`, tool linkage; the host side is out of scope) | ✅ 0.2 |

**Interop.** The [examples](examples/src/main/scala/whiskers/examples) notes server has been driven by the
official `@modelcontextprotocol/client` 2.4.0 over stdio and Streamable HTTP. That run covered discovery, tools,
resource templates, prompts, an MRTR confirmation, and error codes.

## Try the examples

```powershell
sbt "examples/runMain whiskers.examples.NotesClient"
```

This starts the notes server on a local port and drives it with a whiskers client over real HTTP.
`NotesServer` on its own serves stdio, or HTTP when run with `http 8080`.

## Building and releasing

```powershell
sbt +test
```

The build uses [sbt-typelevel](https://typelevel.org/sbt-typelevel/). CI checks headers, formatting and binary
compatibility, and runs the tests on Scala 2.13 and 3 with JDK 17 and 21. Releases go to Maven Central when a
`v*` tag is pushed. The publish job needs these repository secrets: `SONATYPE_USERNAME`, `SONATYPE_PASSWORD`
(a Central Portal user token) and `PGP_SECRET` (a base64 armored signing key).

## License

Apache 2.0. See [LICENSE](LICENSE).
