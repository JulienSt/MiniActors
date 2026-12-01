# Actors, messages, and lifecycle

MiniActors uses typed messages and behaviors. A `WorkerRef[A]` accepts messages of type `A`; a `Behavior[A]` processes each message and chooses the behavior for the next one. An actor processes its own mailbox serially, while separate actors can run concurrently.

## A stateful actor with a reply

This cart keeps quantities in an immutable map. `AddItem` replaces the current behavior with one holding the updated map. `GetItems` sends the current map to a `ReplyRef` and keeps the behavior unchanged.

Save as `src/main/scala/CartExample.scala` in a Scala Native project with the [local dependencies](../README.md#install-locally):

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
    println(items)
  } finally {
    system.shutdown(ShutdownMode.GracefulDrain)
    require(system.hasTerminated(5000), "Actor system did not stop in time")
  }
}
```

Run it from the consuming project with `sbt 'set Compile / mainClass := Some("cartExample")' run`. It prints `Map(coffee -> 2)`. The reply follows both additions in the same mailbox, so the read observes them in order.

## Delivery and mailboxes

- `spawnSingle` creates a bounded mailbox. With `OverflowPolicy.RejectNew`, a full mailbox returns `SendResult.RejectedFull`. A stopped actor returns `RejectedStopped`.
- Other overflow policies may drop messages. Check the `SendResult` rather than assuming `send` implies processing.
- `spawnGrowableSingle(name, behavior)` has no configured backlog limit. A slow consumer can exhaust memory.
- `sendAdmin` is for rare control messages, not general work; its control lane is unbounded.

## Requests and replies

`ReplyRef.request` returns `Future[Try[A]]`. An unsuccessful send completes it with a failure, but an accepted request still needs the actor to reply. Use a non-dropping mailbox for requests.

There is no built-in request timeout or retry. The three-second `Await.result` limit above bounds only the caller's wait. Do not block inside an actor handler.

## Failures and shutdown

A thrown handler exception stops the actor by default. Supply a `failureHandler` if you want `FailureDirective.Restart`.

- `GracefulDrain` stops accepting work and processes messages already queued.
- `Immediate` discards queued work after the active handler returns.
- Neither mode interrupts a blocked handler. `shutdown` initiates shutdown; `hasTerminated` waits for it to complete.

Keep shutdown in `finally` so the worker pool and scheduler are released even when application code fails.
