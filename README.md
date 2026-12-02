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
  `ttlMs` the server allows, and sends the `Mcp-Param-*` headers declared with `x-mcp-header`.
- **Interoperable.** Verified against the official MCP TypeScript SDK v2 client over stdio and HTTP.
- **Typelevel stack.** Cats Effect 3, fs2, circe, http4s 0.23. Scala 2.13 and 3.

## Contents

- [Installing](#installing)
- [A server in 30 lines](#a-server-in-30-lines)
- [A client](#a-client)
- [Multi Round-Trip Requests](#multi-round-trip-requests)
- [Transports](#transports)
- [Testing your server](#testing-your-server)
- [Spec coverage](#spec-coverage)
- [Building and releasing](#building-and-releasing)

## Installing

```scala
libraryDependencies ++= Seq(
  "io.github.zakariahere" %% "whiskers"        % "0.1.0", // server, client, stdio
  "io.github.zakariahere" %% "whiskers-http4s" % "0.1.0"  // Streamable HTTP (optional)
)
```

With scala-cli:

```scala
//> using dep io.github.zakariahere::whiskers-http4s:0.1.0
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
| `subscriptions/listen` | 🚧 |
| `completion/complete`, server-side pagination cursors | 🚧 |
| Extensions: Tasks, MCP Apps, Skills over MCP | 🚧 |
| Authorization (OAuth 2.1, CIMD, `iss` validation) | 🚧 |
| Fallback to `initialize`-era (2025) servers | 🚧 |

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
