// whiskers — a pure-Scala Model Context Protocol (MCP) client and server, built on Cats Effect and fs2.
// Targets protocol revision 2026-07-28 (the stateless core people call "MCP 2.0").

ThisBuild / tlBaseVersion := "0.2"
ThisBuild / description := "A pure-Scala Model Context Protocol (2026-07-28) client and server, built on Cats Effect and fs2"
ThisBuild / organization     := "io.github.zakariahere"
ThisBuild / organizationName := "whiskers contributors"
ThisBuild / startYear        := Some(2026)
ThisBuild / licenses         := Seq(License.Apache2)
ThisBuild / developers       := List(tlGitHubDev("zakariahere", "Zakaria"))
// Maven Central requires url, scm, licenses and developers in every POM. Spelled out rather than derived
// from the git remote, so `makePom` is complete on any checkout.
ThisBuild / homepage := Some(url("https://github.com/zakariahere/whiskers"))
ThisBuild / scmInfo  := Some(
  ScmInfo(url("https://github.com/zakariahere/whiskers"), "scm:git@github.com:zakariahere/whiskers.git")
)
// Releases are cut by pushing a `v*` tag (`tlCiRelease` signs and uploads to Maven Central);
// no snapshots are published from branches.
ThisBuild / tlCiReleaseBranches    := Seq.empty
ThisBuild / tlCiDependencyGraphJob := false

val Scala213 = "2.13.18"
val Scala3   = "3.3.6" // the LTS line
ThisBuild / scalaVersion               := Scala213
ThisBuild / crossScalaVersions         := Seq(Scala213, Scala3)
ThisBuild / githubWorkflowJavaVersions := Seq(JavaSpec.temurin("17"), JavaSpec.temurin("21"))

val V = new {
  val cats            = "2.13.0"
  val catsEffect      = "3.7.1"
  val fs2             = "3.16.0"
  val http4s          = "0.23.39"
  val circe           = "0.14.17"
  val munit           = "1.3.6"
  val munitCatsEffect = "2.2.1"
}

// `-Xsource:3-cross` makes a case class with a private constructor get a private `apply` and `copy` too.
// The spec types rely on that: new protocol fields are added through `withX` methods, which keeps
// already-compiled user code binary compatible when MCP grows (and it grows every revision).
val commonSettings = Seq(
  scalacOptions ++= {
    if (scalaBinaryVersion.value == "2.13") Seq("-Xsource:3-cross") else Seq.empty
  },
  libraryDependencies += "org.scalameta" %% "munit" % V.munit % Test
)

lazy val root = project
  .in(file("."))
  .enablePlugins(NoPublishPlugin)
  .aggregate(model, core, http4s, examples)

// The wire model: JSON-RPC envelope, `_meta`, MRTR, tools/resources/prompts. No effects, no macros.
lazy val model = project
  .in(file("model"))
  .settings(commonSettings)
  .settings(
    name := "whiskers-model",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-core"    % V.cats,
      "io.circe"      %% "circe-core"   % V.circe,
      "io.circe"      %% "circe-parser" % V.circe
    )
  )

// Server and client engines plus the stdio transport. Depends on Cats Effect and fs2, nothing HTTP.
lazy val core = project
  .in(file("core"))
  .dependsOn(model)
  .settings(commonSettings)
  .settings(
    name := "whiskers",
    libraryDependencies ++= Seq(
      "org.typelevel" %% "cats-effect"         % V.catsEffect,
      "co.fs2"        %% "fs2-core"            % V.fs2,
      "co.fs2"        %% "fs2-io"              % V.fs2,
      "org.snakeyaml"  % "snakeyaml-engine"    % "2.10", // SKILL.md frontmatter (Skills extension)
      "org.typelevel" %% "munit-cats-effect"   % V.munitCatsEffect % Test,
      "org.typelevel" %% "cats-effect-testkit" % V.catsEffect      % Test
    )
  )

// The Streamable HTTP transport: http4s routes for servers, an http4s client transport, Ember helpers.
lazy val http4s = project
  .in(file("http4s"))
  .dependsOn(core % "compile->compile;test->test") // reuses core's test fixtures
  .settings(commonSettings)
  .settings(
    name := "whiskers-http4s",
    libraryDependencies ++= Seq(
      "org.http4s"    %% "http4s-server"       % V.http4s,
      "org.http4s"    %% "http4s-client"       % V.http4s,
      "org.http4s"    %% "http4s-circe"        % V.http4s,
      "org.http4s"    %% "http4s-ember-server" % V.http4s,
      "org.http4s"    %% "http4s-ember-client" % V.http4s,
      "org.typelevel" %% "munit-cats-effect"   % V.munitCatsEffect % Test
    )
  )

// Runnable examples. They are compiled with the build, which keeps the documentation honest.
lazy val examples = project
  .in(file("examples"))
  .enablePlugins(NoPublishPlugin)
  .dependsOn(core, http4s)
  .settings(commonSettings)
  .settings(
    name                              := "whiskers-examples",
    libraryDependencies += "org.slf4j" % "slf4j-nop" % "1.7.36", // stdout belongs to the protocol
    run / fork                        := true,
    run / javaOptions ++= Seq("-Dfile.encoding=UTF-8", "-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8")
  )
