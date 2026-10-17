// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the noop hook's documented contract: it records nothing and answers 0
  * on every callback, so instrumented call sites summing recorded-counts see a
  * clean zero when no real hook is installed.
  */
class InstrumentationHookSpec extends AnyFlatSpec with Matchers {

  "InstrumentationHook.noop" should "answer 0 on every callback" in {
    val hook = InstrumentationHook.noop
    hook.recordMessageEnqueued("w", isAdmin = false) shouldBe 0
    hook.recordMessageEnqueued("w", isAdmin = true) shouldBe 0
    hook.recordMessageProcessed("w", isAdmin = false) shouldBe 0
    hook.recordMessageProcessed("w", isAdmin = true) shouldBe 0
    hook.recordMessageDropped("w") shouldBe 0
    hook.recordMessageRejected("w", isAdmin = false) shouldBe 0
    hook.recordMessageRejected("w", isAdmin = true) shouldBe 0
    hook.recordBehaviorReplaced("w") shouldBe 0
    hook.recordWorkerStopped("w") shouldBe 0
  }

  it should "stay at 0 across repeated calls" in {
    val hook = InstrumentationHook.noop
    (1 to 5).map(_ => hook.recordMessageProcessed("w", isAdmin = false)).sum shouldBe 0
  }

  "a counting hook" should "report 1 per recorded event so call sites can sum coverage" in {
    val counter = new java.util.concurrent.atomic.AtomicInteger(0)
    val hook = new InstrumentationHook {
      def recordMessageEnqueued(workerName: String, isAdmin: Boolean): Int = { counter.incrementAndGet(); 1 }
      def recordMessageProcessed(workerName: String, isAdmin: Boolean): Int = { counter.incrementAndGet(); 1 }
      def recordMessageDropped(workerName: String): Int = { counter.incrementAndGet(); 1 }
      def recordMessageRejected(workerName: String, isAdmin: Boolean): Int = { counter.incrementAndGet(); 1 }
      def recordBehaviorReplaced(workerName: String): Int = { counter.incrementAndGet(); 1 }
      def recordWorkerStopped(workerName: String): Int = { counter.incrementAndGet(); 1 }
    }

    val recorded = hook.recordMessageEnqueued("w", isAdmin = false) +
      hook.recordMessageDropped("w") +
      hook.recordWorkerStopped("w")

    recorded shouldBe 3
    counter.get() shouldBe 3
  }
}
