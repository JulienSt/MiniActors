// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

import sbtcrossproject.CrossPlugin.autoImport.{crossProject, CrossType}

ThisBuild / organization      := "com.julienstengel"
ThisBuild / version           := IO.read((ThisBuild / baseDirectory).value / "version.txt").trim
ThisBuild / scalaVersion      := "3.9.0"
ThisBuild / publishMavenStyle := true
ThisBuild / licenses          := Seq("GPL-3.0-only WITH Classpath-exception-2.0" -> url("https://www.gnu.org/licenses/gpl-3.0.html"))

ThisBuild / scalacOptions ++= Seq(
  "-deprecation",
  "-feature",
  "-unchecked",
  "-Wunused:all",
)

lazy val scalatest = Def.setting(
  "org.scalatest" %%% "scalatest" % "3.2.19" % Test
)

// Property-based tests for the algebraic surfaces (mailbox policies, routing arithmetic, capacity rounding, key
// equality): example-based specs pin single scenarios, the properties sweep the input space for the edge cases a
// hand-picked example misses.
lazy val scalacheck = Def.setting(
  "org.scalatestplus" %%% "scalacheck-1-18" % "3.2.19.0" % Test
)

// The publish target and its credentials come from the environment, so this build names no repository of its own and
// loads for anyone. MINIACTORS_PUBLISH_URL is the Maven repository to publish to; MINIACTORS_PUBLISH_CREDENTIALS, when
// set, is the path of an sbt credentials file for that repository. Without the URL, `publish` has no target and only
// `publishLocal` works.
lazy val publishSettings = Seq(
  publishTo              := sys.env.get("MINIACTORS_PUBLISH_URL").map(url => "MiniActors repository".at(url)),
  credentials ++= sys.env.get("MINIACTORS_PUBLISH_CREDENTIALS").map(path => Credentials(file(path))).toSeq,
  pomIncludeRepository   := (_ => false),
  Test / publishArtifact := false
)

lazy val checkSpdxHeaders =
  taskKey[Seq[File]]("Fail unless every Scala, Java, C and sbt source starts with the SPDX license header.")

val spdxHeader = "// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0"

lazy val core = crossProject(JVMPlatform, JSPlatform, NativePlatform)
  .crossType(CrossType.Pure)
  .in(file("core"))
  .settings(publishSettings)
  .settings(
    name := "miniactors-core",
    libraryDependencies += scalatest.value,
    libraryDependencies += scalacheck.value,
  )

lazy val coreJVM    = core.jvm
lazy val coreJS     = core.js
lazy val coreNative = core.native

// The Native runtime compiles the shared threaded runtime from platform-threaded next to its own sources. The
// threaded sources are not a module of their own: they are only ever built as part of a platform artifact.
lazy val platformNative = project
  .in(file("platform-native"))
  .enablePlugins(ScalaNativePlugin)
  .settings(publishSettings)
  .settings(
    name := "miniactors-native",
    Compile / unmanagedSourceDirectories += (ThisBuild / baseDirectory).value / "platform-threaded" / "src" / "main" / "scala",
    Test / unmanagedSourceDirectories += (ThisBuild / baseDirectory).value / "platform-threaded" / "src" / "test" / "scala",
    libraryDependencies += "org.scalatest" %%% "scalatest" % "3.2.19" % Test,
    libraryDependencies += scalacheck.value,
    // Scala Native test runs execute the linked binary, never a forked JVM; the plugin refuses `test` when fork
    // resolves to true here. Pin it off explicitly.
    Test / fork := false,
  )
  .dependsOn(coreNative)

lazy val root = project
  .in(file("."))
  .aggregate(coreJVM, coreJS, coreNative, platformNative)
  .settings(
    name           := "miniactors",
    publish / skip := true,
    checkSpdxHeaders := {
      val base        = (ThisBuild / baseDirectory).value
      val buildOutput = "target" || ".git" || ".bsp" || ".bloop" || ".metals" || ".idea" || ".scala-build"
      val sources = base
        .descendantsExcept("*.scala" || "*.java" || "*.c" || "*.h" || "*.sbt", buildOutput)
        .get
        .filter { file =>
          val path = IO.relativize(base, file).getOrElse(file.getPath)
          !path.startsWith("project/project/") && file.getName != "metals.sbt"
        }
      val missing = sources.filterNot(file => IO.readLines(file).headOption.contains(spdxHeader))
      if (missing.nonEmpty)
        sys.error(s"${missing.size} sources lack the line '$spdxHeader':\n" + missing.sorted.mkString("\n"))
      sources
    },
    // Aggregating `test` lets sbt link every Scala Native test binary concurrently, which can exhaust the build JVM
    // before a test starts. The root command runs the module suites one after another instead.
    Test / test / aggregate := false,
    Test / test := Def
      .sequential(
        checkSpdxHeaders,
        coreJVM / Test / test,
        coreJS / Test / test,
        coreNative / Test / test,
        platformNative / Test / test
      )
      .value,
  )
