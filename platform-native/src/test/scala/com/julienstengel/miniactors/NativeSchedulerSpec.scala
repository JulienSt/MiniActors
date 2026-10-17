// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class NativeSchedulerSpec extends AnyFlatSpec with Matchers {

  /** A WorkerRef that counts sends instead of enqueuing to a real mailbox. */
  private class CountingRef(val name: String) extends WorkerRef[String] {
    val count: AtomicInteger = new AtomicInteger(0)
    def send(msg: String): SendResult = {
      count.incrementAndGet()
      SendResult.Enqueued
    }
    def sendAdmin(msg: String): SendResult = send(msg)
  }

  private def withScheduler(f: NativeScheduler => Unit): Unit = {
    val scheduler = new NativeScheduler()
    try {
      f(scheduler)
    } finally {
      scheduler.shutdown()
      scheduler.hasTerminated(2000)
    }
  }

  // --- schedule (one-shot) ---

  "NativeScheduler" should "deliver a delayed message" in withScheduler { scheduler =>
    val ref = new CountingRef("delayed")
    scheduler.schedule(50, ref, "tick")

    ref.count.get() shouldBe 0
    Thread.sleep(150)
    ref.count.get() shouldBe 1
  }

  it should "not deliver before the delay" in withScheduler { scheduler =>
    val ref = new CountingRef("early")
    scheduler.schedule(200, ref, "tick")

    Thread.sleep(50)
    ref.count.get() shouldBe 0
  }

  it should "deliver only once for a one-shot schedule" in withScheduler { scheduler =>
    val ref = new CountingRef("once")
    scheduler.schedule(30, ref, "tick")

    Thread.sleep(200)
    ref.count.get() shouldBe 1
  }

  // --- scheduleRepeatedly ---

  it should "deliver messages repeatedly at fixed intervals" in withScheduler { scheduler =>
    val ref = new CountingRef("repeating")
    scheduler.scheduleRepeatedly(30, 50, ref, "tick")

    Thread.sleep(300)
    val hits = ref.count.get()
    // Should have fired multiple times: initial at 30ms, then every 50ms
    hits should be >= 3
    hits should be <= 8
  }

  // --- Cancellable ---

  it should "cancel a one-shot schedule before it fires" in withScheduler { scheduler =>
    val ref = new CountingRef("cancel-once")
    val c = scheduler.schedule(200, ref, "tick")

    c.cancel() shouldBe 1
    Thread.sleep(300)
    ref.count.get() shouldBe 0
  }

  it should "cancel a repeating schedule" in withScheduler { scheduler =>
    val ref = new CountingRef("cancel-repeat")
    val c = scheduler.scheduleRepeatedly(30, 30, ref, "tick")

    Thread.sleep(100)
    val countAtCancel = ref.count.get()
    countAtCancel should be >= 1

    c.cancel() shouldBe 1
    Thread.sleep(150)
    // Should not have fired many more times after cancel
    ref.count.get() should be <= (countAtCancel + 1)
  }

  it should "return 0 on second cancel" in withScheduler { scheduler =>
    val ref = new CountingRef("double-cancel")
    val c = scheduler.schedule(500, ref, "tick")

    c.cancel() shouldBe 1
    c.cancel() shouldBe 0
  }

  // --- Multiple timers ---

  it should "handle multiple concurrent timers" in withScheduler { scheduler =>
    val ref1 = new CountingRef("multi-1")
    val ref2 = new CountingRef("multi-2")
    val ref3 = new CountingRef("multi-3")

    scheduler.schedule(30, ref1, "a")
    scheduler.schedule(60, ref2, "b")
    scheduler.schedule(90, ref3, "c")

    Thread.sleep(200)
    ref1.count.get() shouldBe 1
    ref2.count.get() shouldBe 1
    ref3.count.get() shouldBe 1
  }

  // --- Shutdown ---

  it should "not deliver after shutdown" in {
    val scheduler = new NativeScheduler()
    val ref = new CountingRef("post-shutdown")
    scheduler.schedule(100, ref, "tick")

    scheduler.shutdown()
    scheduler.hasTerminated(2000) shouldBe true
    Thread.sleep(200)
    ref.count.get() shouldBe 0
  }

  it should "terminate cleanly" in {
    val scheduler = new NativeScheduler()
    scheduler.shutdown()
    scheduler.hasTerminated(2000) shouldBe true
  }
}
