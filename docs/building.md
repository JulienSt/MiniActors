# Building and publishing MiniActors

MiniActors is currently distributed from source. It uses Scala 3.9.0, with the version recorded in [version.txt](../version.txt).

## Requirements

- A JDK and `sbt`
- Node.js for Scala.js tests
- A working Scala Native toolchain (`clang` and `lld`) for Native builds and tests

## Local install

From the repository root:

```sh
sbt publishLocal
```

This publishes the cross-built core and the Scala Native runtime to your local cache. In a Scala Native sbt project, add:

```scala
libraryDependencies ++= Seq(
  "com.julienstengel" %%% "miniactors-core"   % "0.6.0",
  "com.julienstengel" %%% "miniactors-native" % "0.6.0",
)
```

These coordinates are not on Maven Central. The public repository contains the shared JVM/JS/Native core and the Native worker runtime, but not the JVM or JavaScript runtime implementations.

## Tests

```sh
sbt coreJVM/test
sbt test
```

`sbt test` runs the core tests on JVM, JavaScript, and Native followed by the Native runtime suite. The root build runs these suites sequentially to avoid linking several Native test binaries at once.

## Source layout

| Directory | Contents |
| --- | --- |
| `core` | Typed behaviors, references, mailboxes, and runtime interfaces |
| `platform-native` | Scala Native worker system, pools, and platform code |
| `platform-threaded` | Shared threaded implementation compiled into the Native runtime |

## Publishing to a Maven repository

Set `MINIACTORS_PUBLISH_URL` to the destination Maven repository and run `sbt publish`. If authentication is required, `MINIACTORS_PUBLISH_CREDENTIALS` must point to an sbt credentials file. Without a publishing URL, use `publishLocal`.
