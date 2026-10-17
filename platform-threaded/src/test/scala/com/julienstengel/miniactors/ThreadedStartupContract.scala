// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import org.scalatest.funsuite.AnyFunSuite

/** Failure injection is at the actual production Thread.start boundary, on real pool threads. */
trait ThreadedStartupContract extends AnyFunSuite {
  protected def startupWaits: ThreadedWaits

  test("cold system retains all resources before starting the original pool and single scheduler") {
    val retained = new AtomicReference(Vector.empty[Thread])
    val startThread: Thread => Unit = thread => { retained.updateAndGet(_ :+ thread); thread.start() }
    val system = new ThreadedWorkerSystem[Int, ThreadedWorkerPool](2,
      count => new ThreadedWorkerPool(1, count, startupWaits, false, startThread),
      new ThreadedScheduler(startupWaits, false, startThread))
    try {
      assert(retained.get().isEmpty)
      assert(system.startPreparedSystem().toOption.contains(3))
      assert(retained.get().count(_.getName == "miniactors-scheduler") == 1)
      assert(retained.get().count(_.getName.startsWith("miniactors-pool-")) == 2)
      assert(retained.get().forall(_.isAlive))
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      assert(system.hasTerminated(2000L))
      assert(retained.get().forall(!_.isAlive))
    }
  }

  test("partial actual pool start retains every thread and finishes rollback before constructor failure escapes") {
    val retained = new AtomicReference(Vector.empty[Thread])
    val cause = new LinkageError("second actual pool start refused")
    val startThread: Thread => Unit = thread => {
      val threads = retained.updateAndGet(_ :+ thread)
      if (threads.size == 2) throw cause
      thread.start()
    }
    try {
      val observed = intercept[LinkageError] {
        new ThreadedWorkerPool(1, 2, startupWaits, true, startThread)
      }
      assert(observed eq cause)
      assert(retained.get().size == 2)
      assert(retained.get().forall(!_.isAlive), "the first real pool thread escaped constructor rollback")
    } finally {
      retained.get().foreach { thread =>
        if (thread.isAlive) thread.interrupt()
        thread.join(2000L)
        assert(!thread.isAlive)
      }
    }
  }
}
