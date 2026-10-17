// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.funsuite.AnyFunSuite
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.util.{Failure, Success}

/** Actual worker lifecycle through the public Try-valued stop API on both threaded platforms. */
trait ScopedStopContract extends AnyFunSuite {
  protected def createStopSystem(): WorkerSystem

  test("a cleanup thunk throwing before Try becomes the original failed datum without skipping remaining cleanup") {
    val system = createStopSystem()
    val original = new LinkageError("before cleanup Try returned")
    val cleaned = Collector[String](2)
    val worker = system.spawnSingle[Int]("try-scoped-thrown", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int](_ => Behavior.stopped)
        .receiveScopedStop(() => { cleaned.succeed("remaining typed"); Success(1) })
        .receiveScopedStop(() => throw original)
        .receiveSignal { case (_, Signal.PostStop) => cleaned.succeed("remaining signal"); Behavior.same })
    try {
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(cause))) => assert(cause eq original)
        case other => fail(s"thrown cleanup cause lost: $other")
      }
      assert(cleaned.successes.toSet == Set("remaining typed", "remaining signal"))
      assert(cleaned.successes.size == 2)
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("actual Try cleanup failure preserves the identical original cause and still runs outer cleanup") {
    val system = createStopSystem()
    val original = new LinkageError("actual Try cleanup cause") {
      override def toString: String = throw new AssertionError("cleanup forced original text")
    }
    val outer = Collector[String](1)
    val cleanup = Collector[String](1)
    val worker = system.spawnSingle[Int]("try-scoped-original", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int](_ => Behavior.stopped).receiveScopedStop(() => {
        cleanup.succeed("actual")
        Failure(original)
      }).receiveSignal { case (_, Signal.PostStop) => outer.succeed("outer"); Behavior.same })
    try {
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(reason, Some(cause))) =>
          assert(cause eq original)
          assert(reason == "actual Try cleanup cause")
        case other => fail(s"actual cleanup failure lost: $other")
      }
      assert(cleanup.successes == Seq("actual"))
      assert(outer.successes == Seq("outer"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("blocked typed cleanup retains both real completion fences and an earlier primary cause") {
    val system = createStopSystem()
    val original = new LinkageError("primary before cleanup")
    val cleanupFailure = new IllegalStateException("secondary cleanup datum")
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val worker = system.spawnSingle[Int]("try-scoped-fence", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int](_ => Behavior.failed(original)).receiveScopedStop(() => {
        entered.countDown()
        assert(release.await(5L, TimeUnit.SECONDS))
        Failure(cleanupFailure)
      }))
    try {
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      assert(entered.await(2L, TimeUnit.SECONDS))
      assert(worker.pollCompletion.isEmpty)
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(!system.hasTerminated(0L))
      release.countDown()
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(cause))) => assert(cause eq original)
        case other => fail(s"primary cause lost: $other")
      }
      assert(system.hasTerminated(2000L))
    } finally {
      release.countDown()
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("failed setup keeps old and already reached new typed cleanup while a plain live transition releases old cleanup") {
    Vector(false, true).foreach { reached =>
      val system = createStopSystem()
      val cause = new IllegalStateException("actual failing setup")
      val cleaned = Collector[String](2)
      val factory = Behavior.initialize[String](_ => throw cause)
      val candidate = if (reached) factory.receiveScopedStop(() => { cleaned.succeed("new"); Success(1) }) else factory
      val worker = system.spawnSingle[String]("try-scoped-setup", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[String](_ => candidate).receiveScopedStop(() => { cleaned.succeed("old"); Success(2) }))
      try {
        assert(worker.sealWithTerminal("setup") == SendResult.Enqueued)
        worker.awaitCompletion(2000L) match {
          case Some(WorkerCompletion.Failed(_, Some(actual))) => assert(actual eq cause)
          case other => fail(s"actual setup cause lost: $other")
        }
        assert(cleaned.successes.toSet == (if (reached) Set("old", "new") else Set("old")))
        assert(cleaned.successes.size == (if (reached) 2 else 1))
      } finally {
        system.shutdown(ShutdownMode.GracefulDrain)
        assert(system.hasTerminated(2000L))
      }
    }
    val system = createStopSystem()
    val cleaned = Collector[Int](1)
    val worker = system.spawnSingle[Int]("try-scoped-plain", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int](_ => Behavior.receiveMessage[Int](_ => Behavior.stopped))
        .receiveScopedStop(() => { cleaned.succeed(1); Success(1) }))
    try {
      assert(worker.send(1) == SendResult.Enqueued)
      assert(worker.sealWithTerminal(2) == SendResult.Enqueued)
      assert(worker.awaitCompletion(2000L).contains(WorkerCompletion.TerminalProcessed))
      assert(cleaned.successes.isEmpty)
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("many successful state changes retain exactly the current Try cleanup with persistent outer cleanup") {
    val system = createStopSystem()
    val cleanup = Collector[Int](1)
    val outer = Collector[String](1)
    def active(index: Int): Behavior[String] = Behavior.receiveMessage[String] {
      case "next" => active(index + 1)
      case "same" => Behavior.same
      case "unhandled" => Behavior.unhandled
      case _ => Behavior.stopped
    }.receiveScopedStop(() => { cleanup.succeed(index); Success(index) })
    val worker = system.spawnSingle[String]("try-scoped-stop", 128, OverflowPolicy.RejectNew,
      active(0).receiveScopedSignal { case (_, Signal.PostStop) => Behavior.failed("ignored scoped signal return") }
        .receiveSignal { case (_, Signal.PostStop) => outer.succeed("persistent"); Behavior.failed("ignored persistent signal return") })
    try {
      (1 to 64).foreach(_ => assert(worker.send("next") == SendResult.Enqueued))
      assert(worker.send("same") == SendResult.Enqueued)
      assert(worker.send("unhandled") == SendResult.Enqueued)
      assert(worker.sealWithTerminal("stop") == SendResult.Enqueued)
      assert(worker.awaitCompletion(2000L).contains(WorkerCompletion.TerminalProcessed))
      assert(cleanup.successes == Seq(64))
      assert(outer.successes == Seq("persistent"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }
}
