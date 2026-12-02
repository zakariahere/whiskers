# whiskers 🐱

A pure-Scala [Model Context Protocol](https://modelcontextprotocol.io) **client and server**, built on Cats Effect and fs2.
It speaks MCP revision **2026-07-28**, the stateless core people call "MCP 2.0".

> A cat's whiskers are how it senses the world around it. MCP is how a model does.

- **Stateless by design.** There is no `initialize` and no session: every request carries its own `_meta`
  (protocol version, client info, capabilities). A whiskers server is just `Request => F[Response]`, so any
  instance can answer any request behind a plain load balancer.
- **Multi Round-Trip Requests (MRTR)** in direct style: `ctx.confirm(...) { ok => ... }`. The server returns
  `input_required`, the client answers and retries, and earlier answers ride along in a (signable) `requestState`.
- **Both transports.** stdio, where each request runs on its own fiber and `notifications/cancelled` cancels it, and
  Streamable HTTP on http4s, which checks `MCP-Protocol-Version`, `Mcp-Method`, `Mcp-Name`, `Mcp-Param-*` and the
  Base64 sentinel encoding.
- **Cacheable lists**: `ttlMs` / `cacheScope` on discover and list results, and the client honours them.
- **Interoperable**: verified against the official MCP TypeScript SDK v2 client (2.4.0) over stdio and HTTP.
- Scala **2.13 and 3**.

| Artifact | What |
|---|---|
| `whiskers-model` | Wire types and codecs: JSON-RPC, `_meta`, MRTR, tools/resources/prompts. cats-core + circe only. |
| `whiskers` | `McpServer`, `McpClient`, stdio transport. Cats Effect + fs2. |
| `whiskers-http4s` | Streamable HTTP: `McpRoutes`, `HttpClientTransport`, `WhiskersEmber`. |

```scala
libraryDependencies ++= Seq(
  "io.github.zakariahere" %% "whiskers"        % "<version>",
  "io.github.zakariahere" %% "whiskers-http4s" % "<version>" // for Streamable HTTP
)
```

## A server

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

  val greet = Tool(
    "greet",
    "Says hello",
    JsonObject(
      "type"       -> "object".asJson,
      "properties" -> Json.obj("name" -> Json.obj("type" -> "string".asJson)),
      "required"   -> List("name").asJson
    )
  )

  val server = McpServer
    .builder[IO](Implementation("hello", "1.0.0"))
    .withInstructions("Greets people.")
    .withTool(ServerTool.simple[IO, Greet](greet)(g => IO.pure(CallToolResult.text(s"Hello, ${g.name}!"))))
    // MRTR: ask the user before doing something destructive. No state is held between rounds.
    .tool(Tool("reset", "Resets everything", Tool.NoArguments)) { (_, ctx) =>
      ctx.confirm("sure", "Really reset everything?") {
        case true  => IO.pure(Reply.complete(CallToolResult.text("Reset.")))
        case false => IO.pure(Reply.complete(CallToolResult.text("Left alone.")))
      }
    }
    .build

  def run: IO[Unit] = StdioServer.run(server) // or: WhiskersEmber.server(server).useForever
}
```

Tool failures (bad arguments, exceptions) come back as `isError` results that the model can read. Protocol
problems (unknown tool, bad `_meta`, unsupported version) become JSON-RPC errors with the spec's codes. In
production, sign MRTR state with `.withRequestState(RequestState.signed(key))`, so a client cannot forge it,
move it to another tool, or replay it after it expires.

## A client

```scala
import whiskers.client.InputHandler
import whiskers.http4s.WhiskersEmber
import org.http4s.implicits._

WhiskersEmber.client[IO](uri"http://127.0.0.1:8080/mcp", Implementation("my-app", "1.0.0")).use { client =>
  val ui = InputHandler.elicitation[IO]() { req => askTheUser(req) } // returns ElicitResult
  for {
    d     <- client.discover          // optional: versions, capabilities, instructions
    tools <- client.listTools         // cached for the server's ttlMs
    r     <- client.withInputHandler(ui).callTool("reset") // input_required rounds handled for you
  } yield r.text
}
```

Over stdio: `StdioClient.process[IO]("java", List("-cp", cp, "my.Server")).evalMap(McpClient(_, info))`.
In-process (tests, embedding): `McpClient(ClientTransport.local(server), info)`.

## Try it

```powershell
sbt "examples/runMain whiskers.examples.NotesClient"
```

That command starts the demo notes server on a local port and drives it over real HTTP. To use the server from
Claude Code over stdio, export a classpath with `sbt "export examples/Runtime/fullClasspath"` and register it:

```powershell
claude mcp add whiskers-notes -- java -cp "<classpath>" whiskers.examples.NotesServer
```

## Status

0.1 covers: `server/discover`, tools, resources (including templates), prompts, MRTR (elicitation, plus the
deprecated sampling and roots), progress, cancellation, cacheable results, stdio, and Streamable HTTP with full
header validation.

Not yet: `subscriptions/listen`, `completion/complete`, pagination cursors on the server side, the extensions
framework (Tasks, MCP Apps, Skills over MCP), OAuth (CIMD, `iss` validation), a backward-compatibility fallback
to `initialize`-era servers, and an anthropic4s bridge that exposes MCP tools to `ToolRunner`.

Licensed under Apache 2.0.
