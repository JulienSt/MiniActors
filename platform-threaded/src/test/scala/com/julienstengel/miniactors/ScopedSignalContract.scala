// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.scalatest.funsuite.AnyFunSuite

/** Actual interpreter ownership, cleanup and physical fences shared by JVM and Native. */
trait ScopedSignalContract extends AnyFunSuite {
  protected def createScopedSystem(): WorkerSystem

  test("nested current guards compose with persistent outer cleanup across same unhandled and terminal cause") {
    val system = createScopedSystem()
    val cleanup = Collector[(Int, String)](2)
    val outer = Collector[String](1)
    val cause = new LinkageError("scoped terminal datum")
    def active(index: Int): Behavior[String] = Behavior.receiveMessage[String] {
      case "advance" => active(index + 1)
      case "same" => Behavior.same
      case "unhandled" => Behavior.unhandled
      case _ => Behavior.failed(cause)
    }.receiveScopedSignal { case (_, Signal.PostStop) => cleanup.succeed((index, "inner")); Behavior.same }
      .receiveScopedSignal { case (_, Signal.PostStop) => cleanup.succeed((index, "outer")); Behavior.same }
    val worker = system.spawnSingle[String]("scoped-nested", 8, OverflowPolicy.RejectNew,
      active(0).receiveSignal { case (_, Signal.PostStop) => outer.succeed("persistent"); Behavior.same })
    try {
      Vector("advance", "same", "unhandled").foreach(message => assert(worker.send(message) == SendResult.Enqueued))
      assert(worker.sealWithTerminal("failed") == SendResult.Enqueued)
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(actual))) => assert(actual eq cause)
        case other => fail(s"real terminal cause lost: $other")
      }
      assert(cleanup.successes.toSet == Set((1, "inner"), (1, "outer")))
      assert(cleanup.successes.size == 2)
      assert(outer.successes == Seq("persistent"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("successful nonterminal state without scoped guards releases the previous guard layer") {
    val system = createScopedSystem()
    val old = Collector[String](1)
    val outer = Collector[String](1)
    val worker = system.spawnSingle[String]("scoped-plain-state", 8, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](_ => Behavior.receiveMessage[String](_ => Behavior.stopped))
        .receiveScopedSignal { case (_, Signal.PostStop) => old.succeed("obsolete"); Behavior.same }
        .receiveSignal { case (_, Signal.PostStop) => outer.succeed("persistent"); Behavior.same })
    try {
      assert(worker.send("become-plain") == SendResult.Enqueued)
      assert(worker.sealWithTerminal("stop") == SendResult.Enqueued)
      assert(worker.awaitCompletion(2000L).contains(WorkerCompletion.TerminalProcessed))
      assert(old.successes.isEmpty)
      assert(outer.successes == Seq("persistent"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("factory failure before a new scoped guard keeps the actual current resource cleanup") {
    withFailedSetup(reachNewGuard = false)
  }

  test("factory failure after a reached scoped guard keeps current and newly acquired cleanup until terminal fence") {
    withFailedSetup(reachNewGuard = true)
  }

  test("real handler crash retains the current scoped state and its original failure identity") {
    val system = createScopedSystem()
    val cleanup = Collector[String](1)
    val cause = new IllegalArgumentException("actual scoped handler crash")
    val worker = system.spawnSingle[String]("scoped-crash", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](_ => throw cause)
        .receiveScopedSignal { case (_, Signal.PostStop) => cleanup.succeed("current"); Behavior.same })
    try {
      assert(worker.sealWithTerminal("crash") == SendResult.Enqueued)
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(actual))) => assert(actual eq cause)
        case other => fail(s"real crash cause lost: $other")
      }
      assert(cleanup.successes == Seq("current"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("blocked scoped PostStop preserves worker and physical system fences and primary terminal failure") {
    val system = createScopedSystem()
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val outer = Collector[String](1)
    val primary = new LinkageError("primary scoped failure")
    val secondary = new IllegalStateException("secondary scoped cleanup failure")
    val worker = system.spawnSingle[String]("scoped-physical-fence", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](_ => Behavior.failed(primary))
        .receiveScopedSignal { case (_, Signal.PostStop) =>
          entered.countDown()
          assert(release.await(5L, TimeUnit.SECONDS))
          throw secondary
        }.receiveSignal { case (_, Signal.PostStop) => outer.succeed("outer cleaned"); Behavior.same })
    try {
      assert(worker.sealWithTerminal("terminal") == SendResult.Enqueued)
      assert(entered.await(2L, TimeUnit.SECONDS))
      assert(worker.pollCompletion.isEmpty)
      assert(system.shutdown(ShutdownMode.GracefulDrain) == 1)
      assert(!system.hasTerminated(0L))
      assert(outer.successes.isEmpty)
      release.countDown()
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(actual))) => assert(actual eq primary)
        case other => fail(s"primary cause changed during physical cleanup: $other")
      }
      assert(outer.successes == Seq("outer cleaned"))
      assert(system.hasTerminated(2000L))
    } finally {
      release.countDown()
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  private def withFailedSetup(reachNewGuard: Boolean): Unit = {
    val system = createScopedSystem()
    val cleanup = Collector[String](if (reachNewGuard) 2 else 1)
    val outer = Collector[String](1)
    val cause = new LinkageError("actual scoped setup failure")
    val next = Behavior.initialize[String](_ => throw cause)
    val candidate = if (reachNewGuard) next.receiveScopedSignal {
      case (_, Signal.PostStop) => cleanup.succeed("candidate"); Behavior.same
    } else next
    val worker = system.spawnSingle[String](s"scoped-setup-$reachNewGuard", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](_ => candidate)
        .receiveScopedSignal { case (_, Signal.PostStop) => cleanup.succeed("current"); Behavior.same }
        .receiveSignal { case (_, Signal.PostStop) => outer.succeed("persistent"); Behavior.same })
    try {
      assert(worker.sealWithTerminal("advance") == SendResult.Enqueued)
      worker.awaitCompletion(2000L) match {
        case Some(WorkerCompletion.Failed(_, Some(actual))) => assert(actual eq cause)
        case other => fail(s"actual setup failure lost: $other")
      }
      val expected = if (reachNewGuard) Seq("candidate", "current") else Seq("current")
      assert(cleanup.successes == expected)
      assert(outer.successes == Seq("persistent"))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("many successful state changes retain exactly the current scoped cleanup and persistent outer guard") {
    val system = createScopedSystem()
    val cleanup = Collector[Int](1)
    val outer = Collector[String](1)
    def active(index: Int): Behavior[Int] = Behavior.receiveMessage[Int] { next =>
      if (next < 0) Behavior.stopped else active(next)
    }.receiveScopedSignal { case (_, Signal.PostStop) => cleanup.succeed(index); Behavior.same }
    val worker = system.spawnSingle[Int]("scoped-current", 128, OverflowPolicy.RejectNew,
      active(0).receiveSignal { case (_, Signal.PostStop) => outer.succeed("persistent"); Behavior.same })
    try {
      (1 to 64).foreach(index => assert(worker.send(index) == SendResult.Enqueued))
      assert(worker.sealWithTerminal(-1) == SendResult.Enqueued)
      assert(worker.awaitCompletion(2000L).contains(WorkerCompletion.TerminalProcessed))
      assert(cleanup.successes == Seq(64), "historical state guards retained real resource snapshots")
      assert(outer.successes == Seq("persistent"))
      assert(!system.hasTerminated(0L))
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }
}
