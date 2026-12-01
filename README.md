# MiniActors

MiniActors is a typed actor library for Scala 3. An actor handles one message at a time, while independent actors can run concurrently. A `Behavior` handles messages, a `WorkerSystem` runs actors, and a `WorkerRef` sends them messages.

The core cross-builds for JVM, Scala.js, and Scala Native. This repository includes the **Scala Native runtime**; the JVM and JavaScript runtimes are not public here.

## Install locally

MiniActors is not published to Maven Central. Build it from source:

```sh
sbt publishLocal
```

Then, in a Scala Native–enabled sbt project using Scala 3.9.0:

```scala
libraryDependencies ++= Seq(
  "com.julienstengel" %%% "miniactors-core"   % "0.6.0",
  "com.julienstengel" %%% "miniactors-native" % "0.6.0",
)
```

The current version is in [version.txt](version.txt). See [building and publishing](docs/building.md) for toolchain requirements and repository publishing.

## Example

This actor prints messages sent to it. Each message is handled serially, even when several threads send to the same reference. Save it as `src/main/scala/LogExample.scala` in your Scala Native project:

```scala
import com.julienstengel.miniactors.*

@main def logExample(): Unit = {
  val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 32))

  try {
    val logger = system.spawnSingle(
      name = "log",
      capacity = 64,
      overflowPolicy = OverflowPolicy.RejectNew,
      behavior = Behavior.receiveMessage[String] { message =>
        println(message)
        Behavior.same
      },
    )

    assert(logger.send("Hello from MiniActors") == SendResult.Enqueued)
  } finally {
    system.shutdown(ShutdownMode.GracefulDrain)
    require(system.hasTerminated(5000), "Actor system did not stop")
  }
}
```

Run `sbt 'set Compile / mainClass := Some("logExample")' run`. It prints `Hello from MiniActors`.

`Behavior.same` keeps the handler for the next message. `send` reports whether the mailbox accepted the message, not whether it has run; graceful shutdown drains accepted work.

For stateful actors and request/reply, see the [shopping-cart example](docs/actors.md).

## What it provides

- Typed messages and behaviors that can change after each message.
- Bounded or growable mailboxes with explicit delivery results.
- Request/reply via `ReplyRef`, and configurable handling of actor failures.
- Graceful or immediate shutdown of the Native worker system.

See [actor behavior and lifecycle](docs/actors.md) for mailbox, reply, and shutdown details.

## Development

```sh
sbt coreJVM/test
sbt test
```

The full suite tests the core on JVM, Scala.js, and Native, plus the Native runtime. See [build requirements](docs/building.md) and [CONTRIBUTING.md](CONTRIBUTING.md).

## License

[GPL-3.0-only with the Classpath Exception](LICENSE). The exception allows applications under other licenses to link MiniActors; changes to MiniActors remain subject to the GPL when distributed.

"MiniActors" is a trademark of Julien Stengel.
