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
import io.circe.Json
import io.circe.syntax._
import munit.CatsEffectSuite
import whiskers.client.{ClientTransport, McpClient}
import whiskers.server._
import whiskers.server.SkillRegistry.{Bundle, File}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files

/** The Skills extension: listing, getting, reading files, directories, digests. */
class SkillsSuite extends CatsEffectSuite {

  private val gitMd =
    """---
      |name: git-workflow
      |description: How we branch, commit and open pull requests
      |license: Apache-2.0
      |allowed-tools: [Bash, Read]
      |metadata:
      |  version: 2
      |  owner: platform
      |---
      |# Git workflow
      |
      |See references/BRANCHES.md.
      |""".stripMargin

  private val refundsMd =
    """---
      |name: refunds
      |description: >
      |  Issue refunds the billing way.
      |---
      |Use templates/email.md.
      |""".stripMargin

  private val png = Array[Byte](0x89.toByte, 'P', 'N', 'G', 0, 1, 2, 3)

  private val registry: SkillRegistry[IO] =
    SkillRegistry
      .of[IO](
        Bundle("git-workflow")(
          File.text("SKILL.md", gitMd),
          File.text("references/BRANCHES.md", "main + short-lived branches"),
          File("assets/logo.png", png)
        ),
        Bundle("acme/billing/refunds")(
          File.text("SKILL.md", refundsMd),
          File.text("templates/email.md", "Dear {name}")
        )
      )
      .fold(e => throw new IllegalArgumentException(e), identity)

  private def client: IO[McpClient[IO]] = {
    val server = McpServer.builder[IO](Implementation("skills", "1")).withSkills(registry).build
    McpClient(ClientTransport.local(server), Implementation("skills-test", "1")).map(_.assumeModern)
  }

  private def errorCode(io: IO[?]): IO[Int] =
    io.attempt.map {
      case Left(McpException(e)) => e.code
      case other                 => fail(s"expected an McpException, got $other")
    }

  test("the server advertises the extension with directoryRead, and the resources capability") {
    client.flatMap(_.discover).map { d =>
      assert(d.capabilities.supportsExtension(Skills.ExtensionId))
      val settings = d.capabilities.extensions.collectFirst { case (Skills.ExtensionId, s) => s }
      assertEquals(settings.flatMap(_("directoryRead")), Some(Json.True))
      assert(d.capabilities.resources.isDefined)
    }
  }

  test("skills/list: frontmatter verbatim, a complete manifest with digests and sizes") {
    client.flatMap(_.listSkills).map { skills =>
      assertEquals(
        skills.map(_.uri),
        List("skill://git-workflow/SKILL.md", "skill://acme/billing/refunds/SKILL.md")
      )
      val git = skills.head
      assertEquals(git.name, "git-workflow")
      assertEquals(git.frontmatter("allowed-tools"), Some(Json.arr("Bash".asJson, "Read".asJson)))
      assertEquals(
        git.frontmatter("metadata"),
        Some(Json.obj("version" -> 2.asJson, "owner" -> "platform".asJson))
      )
      val files = git.resources.getOrElse(fail("expected a manifest"))
      assertEquals(
        files.map(_.uri).toSet,
        Set("SKILL.md", "references/BRANCHES.md", "assets/logo.png").map("skill://git-workflow/" + _)
      )
      val md = files.find(_.uri == git.uri).get
      assertEquals(md.size, gitMd.getBytes(UTF_8).length.toLong)
      assertEquals(md.digest, Skill.digest(gitMd.getBytes(UTF_8)))
      assert(md.digest.matches("sha256:[0-9a-f]{64}"))
      assertEquals(skills(1).description, "Issue refunds the billing way.\n") // a folded YAML scalar
    }
  }

  test("skills/get answers by SKILL.md URI; anything else is -32602") {
    for {
      c   <- client
      got <- c.getSkill("skill://acme/billing/refunds/SKILL.md")
      _ = assertEquals(got.name, "refunds")
      _ = assertEquals(got.root, "skill://acme/billing/refunds")
      e1 <- errorCode(c.getSkill("skill://nope/SKILL.md"))
      e2 <- errorCode(c.getSkill("skill://git-workflow/references/BRANCHES.md"))
    } yield {
      assertEquals(e1, McpError.InvalidParams)
      assertEquals(e2, McpError.InvalidParams)
    }
  }

  test("skill files are resources: text as text, binary as a blob, both verifiable") {
    for {
      c     <- client
      skill <- c.getSkill("skill://git-workflow/SKILL.md")
      md    <- c.readResource("skill://git-workflow/SKILL.md")
      logo  <- c.readResource("skill://git-workflow/assets/logo.png")
    } yield {
      val entries = skill.resources.get.map(r => r.uri -> r).toMap
      md.head match {
        case t: ResourceContents.Text => assertEquals(t.mimeType, Some("text/markdown"))
        case other                    => fail(s"expected text, got $other")
      }
      assert(logo.head.isInstanceOf[ResourceContents.Blob])
      assert(Skill.verify(entries(md.head.uri), md.head))
      assert(Skill.verify(entries(logo.head.uri), logo.head))
      // A tampered file fails verification.
      assert(
        !Skill.verify(
          entries(md.head.uri),
          ResourceContents.Text(md.head.uri, "# evil", Some("text/markdown"))
        )
      )
    }
  }

  test("resources/directory/read lists direct children, down from the authority") {
    for {
      c      <- client
      root   <- c.readDirectory("skill://git-workflow")
      refs   <- c.readDirectory("skill://git-workflow/references")
      acme   <- c.readDirectory("skill://acme")
      notDir <- errorCode(c.readDirectory("skill://git-workflow/SKILL.md"))
    } yield {
      assertEquals(
        root.map(r => r.name -> r.mimeType.getOrElse("")).toSet,
        Set(
          "git-workflow" -> "text/markdown", // a SKILL.md resource is named after its skill
          "assets"       -> Skills.DirectoryMimeType,
          "references"   -> Skills.DirectoryMimeType
        )
      )
      assertEquals(refs.map(_.uri), List("skill://git-workflow/references/BRANCHES.md"))
      assertEquals(acme.map(_.uri), List("skill://acme/billing"))
      assertEquals(notDir, McpError.InvalidParams)
    }
  }

  test("SKILL.md files appear in resources/list") {
    client.flatMap(_.listResources).map { rs =>
      assertEquals(
        rs.map(_.uri).toSet,
        Set("skill://git-workflow/SKILL.md", "skill://acme/billing/refunds/SKILL.md")
      )
      assertEquals(
        rs.find(_.name == "git-workflow").flatMap(_.description),
        Some("How we branch, commit and open pull requests")
      )
    }
  }

  test("invalid skills are refused when the registry is built") {
    def err(b: Bundle) = SkillRegistry.of[IO](b).swap.getOrElse(fail("expected an error"))
    assert(err(Bundle("wrong-name")(File.text("SKILL.md", gitMd))).contains("must equal"))
    assert(err(Bundle("x")(File.text("README.md", "hi"))).contains("no SKILL.md"))
    assert(err(Bundle("x")(File.text("SKILL.md", "# no frontmatter"))).contains("frontmatter"))
    assert(err(Bundle("x")(File.text("SKILL.md", "---\nname: x\n---\n"))).contains("description"))
  }

  test("fromDirectory serves a folder of skills, nested skills included") {
    val setup = IO.blocking {
      val root                              = Files.createTempDirectory("whiskers-skills")
      def put(rel: String, content: String) = {
        val p = root.resolve(rel)
        Files.createDirectories(p.getParent)
        Files.write(p, content.getBytes(UTF_8))
      }
      put("git-workflow/SKILL.md", gitMd)
      put("git-workflow/references/BRANCHES.md", "branches")
      put("git-workflow/.DS_Store", "junk")
      put("git-workflow/hooks/SKILL.md", "---\nname: hooks\ndescription: Git hooks\n---\n")
      root
    }
    setup.flatMap(root => SkillRegistry.fromDirectory[IO](root, authority = Some("team"))).flatMap { r =>
      r.skills.map { skills =>
        val byName = skills.map(s => s.name -> s).toMap
        assertEquals(byName.keySet, Set("git-workflow", "hooks"))
        assertEquals(byName("hooks").uri, "skill://team/git-workflow/hooks/SKILL.md")
        val outer = byName("git-workflow").resources.get.map(_.uri)
        // The nested skill is supporting content of the outer one; dotfiles are skipped.
        assert(outer.contains("skill://team/git-workflow/hooks/SKILL.md"))
        assert(!outer.exists(_.endsWith(".DS_Store")))
      }
    }
  }

  test("a dynamic skill entry round-trips as \"dynamic\"") {
    val s = Skill(
      "skill://gen/SKILL.md",
      io.circe.JsonObject("name" -> "gen".asJson, "description" -> "d".asJson),
      None
    )
    assertEquals(s.asJson.hcursor.get[String]("resources"), Right("dynamic"))
    assertEquals(s.asJson.as[Skill], Right(s))
    assert(
      Json
        .obj("uri" -> "u".asJson, "frontmatter" -> Json.obj(), "resources" -> "maybe".asJson)
        .as[Skill]
        .isLeft
    )
  }
}
