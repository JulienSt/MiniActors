// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.funsuite.AnyFunSuite

/** Same actual single-pool lifecycle controls run on JVM and Native. Fatal
  * objects are supplied data; these fixtures never throw them or claim recovery.
  */
abstract class FailedCauseContract extends AnyFunSuite {
  protected def createSystem(): WorkerSystem

  private def withSystem(run: WorkerSystem => Unit): Unit = {
    val system = createSystem()
    try run(system)
    finally {
      system.shutdown(ShutdownMode.Immediate)
      assert(system.hasTerminated(5000L))
    }
  }

  private def assertCause(ref: WorkerRef[Int], original: Throwable, reason: String): Unit = {
    ref.awaitCompletion(5000L) match {
      case Some(WorkerCompletion.Failed(actualReason, Some(actualCause))) =>
        assert(actualReason == reason)
        assert(actualCause eq original)
      case other => fail(s"Expected genuine failed completion with original cause, got $other")
    }
  }

  test("terminal cause is published only after genuine PostStop and physical shutdown finishes") {
    withSystem { system =>
      val cause = new IllegalStateException("terminal input refused")
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val handled = new AtomicInteger()
      val supervised = new AtomicInteger()
      val behavior = Behavior.receiveMessage[Int] { _ =>
        handled.incrementAndGet()
        Behavior.failed(cause)
      }.receiveSignal { case (_, Signal.PostStop) =>
        entered.countDown()
        assert(release.await(5, TimeUnit.SECONDS))
        Behavior.same
      }
      val worker = system.spawnSingle("cause-fence", 4, OverflowPolicy.RejectNew,
        behavior, _ => { supervised.incrementAndGet(); FailureDirective.Restart })
      try {
        assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
        assert(entered.await(5, TimeUnit.SECONDS))
        assert(worker.pollCompletion.isEmpty)
        assert(worker.send(2) == SendResult.RejectedStopped)
        assert(worker.sendAdmin(3) == SendResult.RejectedStopped)
        assert(system.replaceBehavior(worker, Behavior.same) == 0)
        assert(system.shutdown(ShutdownMode.GracefulDrain) == 1)
        assert(!system.hasTerminated(0L))
        release.countDown()
        assertCause(worker, cause, "terminal input refused")
        assert(system.hasTerminated(5000L))
        assert(handled.get() == 1)
        assert(supervised.get() == 0)
      } finally release.countDown()
    }
  }

  test("primary terminal cause survives secondary PostStop failure and cleanup continues") {
    withSystem { system =>
      val primary = new IllegalArgumentException("original terminal failure")
      val secondary = new LinkageError("secondary stop failure")
      val survivingStop = new AtomicInteger()
      val behavior = Behavior.receiveMessage[Int](_ => Behavior.failed(primary))
        .receiveSignal { case (_, Signal.PostStop) => throw secondary }
        .receiveSignal { case (_, Signal.PostStop) =>
          survivingStop.incrementAndGet()
          Behavior.same
        }
      val worker = system.spawnSingle("cause-precedence", 4, OverflowPolicy.RejectNew,
        behavior, _ => fail("Explicit failure must not invoke supervision"))
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      assertCause(worker, primary, "original terminal failure")
      assert(survivingStop.get() == 1)
      assert(worker.send(2) == SendResult.RejectedStopped)
    }
  }

  test("poison toString stays unevaluated and throwing supervision is never invoked") {
    withSystem { system =>
      val cause = new IllegalArgumentException("original processing failure") {
        override def toString: String = throw new AssertionError("deferred failure text was evaluated")
      }
      val worker = system.spawnSingle("cause-deferred-text", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int](_ => Behavior.failed(cause)),
        _ => throw new AssertionError("Explicit failure invoked supervision"))
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      assertCause(worker, cause, "original processing failure")
    }
  }

  test("broken message metadata cannot replace the original terminal cause") {
    withSystem { system =>
      val cause = new IllegalStateException("unreadable message") {
        override def getMessage(): String = throw new AssertionError("message read failed")
        override def toString: String = throw new AssertionError("fallback forced text")
      }
      val worker = system.spawnSingle("cause-broken-message", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int](_ => Behavior.failed(cause)),
        _ => fail("Explicit failure must not invoke supervision"))
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      assertCause(worker, cause, cause.getClass.getName)
    }
  }

  test("initial typed failure completes before any terminal command") {
    withSystem { system =>
      val cause = new IllegalStateException("initial cause")
      val stopped = new AtomicInteger()
      val worker = system.spawnSingle("cause-initial", 4, OverflowPolicy.RejectNew,
        Behavior.failed[Int](cause).receiveSignal { case (_, Signal.PostStop) =>
          stopped.incrementAndGet()
          Behavior.same
        }, _ => fail("Explicit failure must not invoke supervision"))
      assertCause(worker, cause, "initial cause")
      assert(stopped.get() == 1)
      assert(worker.sealWithTerminal(1) == SendResult.RejectedStopped)
    }
  }

  test("replacement typed failure follows the same real terminal cleanup") {
    withSystem { system =>
      val cause = new IllegalStateException("replacement cause")
      val worker = system.spawnSingle("cause-replacement", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int](_ => Behavior.same),
        _ => fail("Explicit failure must not invoke supervision"))
      assert(system.replaceBehavior(worker, Behavior.failed[Int](cause)) == 1)
      assertCause(worker, cause, "replacement cause")
      assert(worker.send(1) == SendResult.RejectedStopped)
    }
  }

  test("linkage VM thread-death interruption and control causes are terminal data") {
    withSystem { system =>
      val causes: List[Throwable] = List(
        new LinkageError("linkage datum"),
        new VirtualMachineError("VM datum") {},
        new ThreadDeath(),
        new InterruptedException("interruption datum"),
        new scala.util.control.ControlThrowable {},
      )
      causes.zipWithIndex.foreach { (cause, index) =>
        val worker = system.spawnSingle(s"cause-data-$index", 4, OverflowPolicy.RejectNew,
          Behavior.receiveMessage[Int](_ => Behavior.failed(cause)),
          _ => fail("Explicit failure must not invoke supervision"))
        assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
        val reason = Option(cause.getMessage).getOrElse(cause.getClass.getName)
        assertCause(worker, cause, reason)
      }
      val handled = new CountDownLatch(1)
      val healthy = system.spawnSingle("healthy-after-cause-data", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { _ =>
          assert(!Thread.currentThread().isInterrupted)
          handled.countDown()
          Behavior.stopped
        })
      assert(healthy.sealWithTerminal(1) == SendResult.Enqueued)
      assert(healthy.awaitCompletion(5000L).contains(WorkerCompletion.TerminalProcessed))
      assert(handled.getCount == 0L)
    }
  }

  test("String terminal failure retains reason-only priority over later PostStop failure") {
    withSystem { system =>
      val worker = system.spawnSingle("string-failure-unchanged", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int](_ => Behavior.failed("original reason"))
          .receiveSignal { case (_, Signal.PostStop) =>
            throw new IllegalStateException("later stop cause")
          })
      assert(worker.sealWithTerminal(1) == SendResult.Enqueued)
      assert(worker.awaitCompletion(5000L).contains(WorkerCompletion.Failed("original reason")))
    }
  }
}
