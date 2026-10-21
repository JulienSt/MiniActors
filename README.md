# MiniActors

Typed actors for Scala 3. An actor owns its state and handles one message at a
time. You define its messages and a `Behavior`; a `WorkerSystem` runs it, and a
`WorkerRef` lets other code send it messages.

The core builds for JVM, Scala.js and Scala Native. This repository includes
the Scala Native runtime. The JVM and JavaScript runtimes live in a separate,
private repository.

**There is no publicly published library.** Build from source and publish to
your local Ivy cache before adding MiniActors to another project.

## Use it locally

From this repository's root:

```sh
sbt publishLocal
```

Then add these dependencies to an sbt project with Scala Native enabled, using
the same Scala version as this build (currently `3.9.0`):

```scala
libraryDependencies ++= Seq(
  "com.julienstengel" %%% "miniactors-core"   % "0.6.0",
  "com.julienstengel" %%% "miniactors-native" % "0.6.0",
)
```

The version is recorded in [version.txt](version.txt). These coordinates resolve
locally after `publishLocal`; they are not available from Maven Central.

## Example 1: a log actor

Several parts of an application can send log messages to the same actor. Its
handler prints them one at a time. `Behavior.same` keeps that handler for the
next message.

Save this as `src/main/scala/LogExample.scala` in your Scala Native project:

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
        println(s"[app] $message")
        Behavior.same
      },
    )

    assert(logger.send("Application started") == SendResult.Enqueued)
    assert(logger.send("Configuration loaded") == SendResult.Enqueued)
  } finally {
    system.shutdown(ShutdownMode.GracefulDrain)
    require(system.hasTerminated(5000), "Actor system did not stop in time")
  }
}
```

Run `sbt 'set Compile / mainClass := Some("logExample")' run`. The handler prints:

```text
[app] Application started
[app] Configuration loaded
```

`send` reports whether a message was admitted, not whether it was processed.
Here, graceful shutdown lets queued messages finish before the program exits.
The assertions check admission for this small example; an application decides
how to handle a full mailbox or a stopped actor.

## Example 2: a shopping cart with a reply

The cart keeps item quantities in an immutable map. Adding an item returns a
new behavior with the updated map. Reading the cart replies through a
`ReplyRef`, then keeps the current behavior.

Save this as `src/main/scala/CartExample.scala`:

```scala
import com.julienstengel.miniactors.*
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.util.Try

object Cart {
  enum Command {
    case AddItem(sku: String)
    case GetItems(replyTo: ReplyRef[Map[String, Int]])
  }

  def apply(items: Map[String, Int] = Map.empty): Behavior[Command] =
    Behavior.receiveMessage[Command] {
      case Command.AddItem(sku) =>
        Cart(items.updated(sku, items.getOrElse(sku, 0) + 1))
      case Command.GetItems(replyTo) =>
        replyTo.succeed(items)
        Behavior.same
    }
}

@main def cartExample(): Unit = {
  val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 32))

  try {
    val cart = system.spawnSingle(
      name = "cart",
      capacity = 32,
      overflowPolicy = OverflowPolicy.RejectNew,
      behavior = Cart(),
    )

    assert(cart.send(Cart.Command.AddItem("coffee")) == SendResult.Enqueued)
    assert(cart.send(Cart.Command.AddItem("coffee")) == SendResult.Enqueued)

    val response = ReplyRef.request[Map[String, Int]] { replyTo =>
      Try(cart.send(Cart.Command.GetItems(replyTo)))
    }

    val items = Await.result(response, 3.seconds).get
    assert(items == Map("coffee" -> 2))
    println(items) // Map(coffee -> 2)
  } finally {
    system.shutdown(ShutdownMode.GracefulDrain)
    require(system.hasTerminated(5000), "Actor system did not stop in time")
  }
}
```

Run `sbt 'set Compile / mainClass := Some("cartExample")' run`.
The read follows both additions in the same mailbox, so the reply contains two
coffees. Each actor processes its messages serially; separate actors can run
concurrently on the pool.

`ReplyRef.request` returns `Future[Try[A]]`. A reply can succeed or fail, and
refused delivery completes it with a failure. An admitted request still needs
the actor to reply. Use a non-dropping mailbox for requests. There is no built-in
timeout or retry; the three-second limit above only bounds the caller's wait.
Keep blocking waits such as `Await.result` outside actor handlers.

## Mailboxes and shutdown

- `spawnSingle` uses a bounded mailbox. With `RejectNew`, a full mailbox returns
  `SendResult.RejectedFull`; sending to a stopped actor returns `RejectedStopped`.
- `spawnGrowableSingle(name, behavior)` grows its queue with the backlog. It has
  no configured capacity limit, so a slow consumer can exhaust memory.
- A thrown handler exception stops the actor by default. A `failureHandler`
  can choose `FailureDirective.Restart` instead.
- `GracefulDrain` closes admission and drains queued work. `Immediate` discards
  queued work after the active handler returns. Neither interrupts a blocked
  handler. `shutdown` starts shutdown; `hasTerminated` waits for it to finish.

## Build and test

The standalone build uses public sbt plugins. Scala.js tests need Node.js;
Scala Native needs a working native toolchain.

```sh
sbt coreJVM/test  # core tests on the JVM
sbt test          # core on JVM/JS/Native, then the Native runtime
```

| Directory | Contents |
| --- | --- |
| `core` | Behaviors, message and reply references, mailbox and runtime interfaces |
| `platform-native` | Scala Native runtime and thread pools |
| `platform-threaded` | Shared threaded implementation, compiled into the runtime |

To publish to your own Maven repository, set `MINIACTORS_PUBLISH_URL` and run
`sbt publish`. If authentication is needed, `MINIACTORS_PUBLISH_CREDENTIALS`
accepts the path to an sbt credentials file.

## License

[GPL-3.0-only WITH Classpath-exception-2.0](LICENSE).
See [CONTRIBUTING.md](CONTRIBUTING.md) for the contributor agreement.
"MiniActors" is a trademark of Julien Stengel; the license covers the code,
not the name.
