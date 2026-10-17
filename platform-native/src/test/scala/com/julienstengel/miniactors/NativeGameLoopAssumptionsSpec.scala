// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the same foundational guarantees on the Native runtime that
  * [[JsGameLoopAssumptionsSpec]] pins on the browser side: single-producer
  * FIFO processing, keyed one-shot timer replacement and re-arming, and the
  * cancellation counting contract. The scenarios stay free of any game logic;
  * timing uses generous deadlines because pool threads race the assertions.
  */
class NativeGameLoopAssumptionsSpec extends AnyFlatSpec with Matchers {

  private case object TickKey extends TimerKey

  private def withSystem(f: NativeWorkerSystem => Unit): Unit = {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      f(system)
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  private def awaitCondition(deadlineMs: Long)(condition: => Boolean): Boolean = {
    val deadline = System.currentTimeMillis() + deadlineMs
    var met = condition
    while (!met && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
      met = condition
    }
    met
  }

  "message processing" should "preserve single-producer FIFO order" in withSystem { system =>
    val seen = new ConcurrentLinkedQueue[Int]()
    val ref = system.spawnSingle(
      "fifo", 256, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int] { n =>
        seen.add(n)
        Behavior.same
      },
    )

    (1 to 100).foreach { n => ref.send(n) shouldBe SendResult.Enqueued }

    awaitCondition(3000) { seen.size == 100 } shouldBe true
    seen.toArray.toList shouldBe (1 to 100).toList
  }

  "keyed one-shot timers" should "replace the pending timer when re-armed under the same key" in withSystem { system =>
    val seen = new ConcurrentLinkedQueue[String]()
    val timerHolder = new java.util.concurrent.atomic.AtomicReference[TimerScheduler[String]]()

    system.spawnSingle(
      "replacer", 16, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { scheduler =>
        timerHolder.set(scheduler)
        Behavior.receiveMessage[String] { msg =>
          seen.add(msg)
          Behavior.same
        }
      },
    )

    awaitCondition(2000) { timerHolder.get() != null } shouldBe true
    timerHolder.get().startSingleTimer(TickKey, "first", delayMs = 80)
    timerHolder.get().startSingleTimer(TickKey, "second", delayMs = 80)

    awaitCondition(2000) { seen.size == 1 } shouldBe true
    Thread.sleep(200)
    seen.toArray.toList shouldBe List("second")
  }

  it should "support the re-arm loop: each delivery schedules the next tick" in withSystem { system =>
    val ticks = new AtomicInteger(0)
    val timerHolder = new java.util.concurrent.atomic.AtomicReference[TimerScheduler[String]]()

    system.spawnSingle(
      "gravity", 16, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { scheduler =>
        timerHolder.set(scheduler)
        Behavior.receiveMessage[String] { _ =>
          if (ticks.incrementAndGet() < 3) {
            timerHolder.get().startSingleTimer(TickKey, "tick", delayMs = 30)
          }
          Behavior.same
        }
      },
    )

    awaitCondition(2000) { timerHolder.get() != null } shouldBe true
    timerHolder.get().startSingleTimer(TickKey, "tick", delayMs = 30)

    awaitCondition(3000) { ticks.get() == 3 } shouldBe true
    Thread.sleep(200)
    // The loop re-armed itself twice and then stopped: exactly three ticks,
    // and the fired one-shot retired its registration.
    ticks.get() shouldBe 3
    timerHolder.get().isTimerActive(TickKey) shouldBe false
  }

  it should "count cancellations by key and by handle" in withSystem { system =>
    val seen = new ConcurrentLinkedQueue[String]()
    val timerHolder = new java.util.concurrent.atomic.AtomicReference[TimerScheduler[String]]()

    system.spawnSingle(
      "cancelling", 16, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { scheduler =>
        timerHolder.set(scheduler)
        Behavior.receiveMessage[String] { msg =>
          seen.add(msg)
          Behavior.same
        }
      },
    )

    awaitCondition(2000) { timerHolder.get() != null } shouldBe true
    val scheduler = timerHolder.get()

    scheduler.startSingleTimer(TickKey, "by-key", delayMs = 500)
    scheduler.isTimerActive(TickKey) shouldBe true
    scheduler.cancel(TickKey) shouldBe 1
    scheduler.cancel(TickKey) shouldBe 0
    scheduler.isTimerActive(TickKey) shouldBe false

    val handle = scheduler.startSingleTimer(TickKey, "by-handle", delayMs = 500)
    handle.cancel() shouldBe 1
    handle.cancel() shouldBe 0

    Thread.sleep(700)
    seen.isEmpty shouldBe true
  }

  it should "report how many active timers a sweep cancels" in withSystem { system =>
    val timerHolder = new java.util.concurrent.atomic.AtomicReference[TimerScheduler[String]]()

    system.spawnSingle(
      "sweeping", 16, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { scheduler =>
        timerHolder.set(scheduler)
        Behavior.receiveMessage[String] { _ => Behavior.same }
      },
    )

    awaitCondition(2000) { timerHolder.get() != null } shouldBe true
    val scheduler = timerHolder.get()

    scheduler.startSingleTimer(TimerKey("a"), "a", delayMs = 5000)
    scheduler.startSingleTimer(TimerKey("b"), "b", delayMs = 5000)
    scheduler.startSingleTimer(TimerKey("c"), "c", delayMs = 5000)

    scheduler.cancelActive() shouldBe 3
    scheduler.cancelActive() shouldBe 0
  }

  "system shutdown" should "report the initiating call and reject later sends" in withSystem { system =>
    val ref = system.spawnSingle(
      "short-lived", 16, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int] { _ => Behavior.same },
    )

    system.shutdown(ShutdownMode.Immediate) shouldBe 1
    system.shutdown(ShutdownMode.Immediate) shouldBe 0
    system.hasTerminated(5000) shouldBe true
    ref.send(1) shouldBe SendResult.RejectedStopped
  }
}
