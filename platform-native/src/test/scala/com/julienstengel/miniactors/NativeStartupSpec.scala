// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference

class NativeStartupSpec extends ThreadedStartupContract {
  protected def startupWaits: ThreadedWaits = NativeWaits

  test("ordinary Native construction fences both actual partial pool start and scheduler before exposing original failure") {
    val retained = new AtomicReference(Vector.empty[Thread])
    val cause = new LinkageError("actual third Native start failed after start")
    val startThread: Thread => Unit = thread => {
      val threads = retained.updateAndGet(_ :+ thread)
      thread.start()
      if (threads.size == 3) throw cause
    }
    val observed = intercept[LinkageError] {
      new NativeWorkerSystem(NativePoolConfig.blocking(2), false, startThread)
    }
    assert(observed eq cause)
    assert(retained.get().size == 3)
    assert(retained.get().count(_.getName == "miniactors-scheduler") == 1)
    assert(retained.get().forall(!_.isAlive))
  }

  test("Native cold acquisition creates no running threads before its actual system is retained") {
    val retained = new AtomicReference(Vector.empty[Thread])
    val startThread: Thread => Unit = thread => { retained.updateAndGet(_ :+ thread); thread.start() }
    val system = new NativeWorkerSystem(NativePoolConfig.blocking(2), true, startThread)
    try {
      assert(retained.get().isEmpty, "cold construction started actual resources before the owner retained its system")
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
}
