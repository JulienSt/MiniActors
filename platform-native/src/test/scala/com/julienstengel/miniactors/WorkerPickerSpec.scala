// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class WorkerPickerSpec extends AnyFlatSpec with Matchers {

  // --- RoundRobin ---

  "RoundRobin" should "cycle through workers in order" in {
    val picker = WorkerPicker.roundRobin
    val picks = (0 until 9).map(_ => picker.pick(3))
    picks shouldBe Seq(0, 1, 2, 0, 1, 2, 0, 1, 2)
  }

  it should "distribute evenly over many picks" in {
    val picker = WorkerPicker.roundRobin
    val counts = new Array[Int](4)
    (0 until 10000).foreach { _ => counts(picker.pick(4)) += 1 }
    counts.foreach { c => c shouldBe 2500 }
  }

  // --- Random ---

  "Random" should "stay within bounds" in {
    val picker = WorkerPicker.random
    (0 until 10000).foreach { _ =>
      val idx = picker.pick(5)
      idx should be >= 0
      idx should be < 5
    }
  }

  it should "distribute roughly evenly" in {
    val picker = WorkerPicker.random
    val counts = new Array[Int](4)
    (0 until 40000).foreach { _ => counts(picker.pick(4)) += 1 }
    // Each should get ~10000, allow 20% tolerance
    counts.foreach { c =>
      c should be >= 7000
      c should be <= 13000
    }
  }

  // --- XorShift ---

  "XorShift" should "stay within bounds" in {
    val picker = WorkerPicker.xorShift
    (0 until 10000).foreach { _ =>
      val idx = picker.pick(7)
      idx should be >= 0
      idx should be < 7
    }
  }

  it should "distribute roughly evenly" in {
    val picker = WorkerPicker.xorShift
    val counts = new Array[Int](4)
    (0 until 40000).foreach { _ => counts(picker.pick(4)) += 1 }
    counts.foreach { c =>
      c should be >= 7000
      c should be <= 13000
    }
  }

  // --- ThreadSticky ---

  "ThreadSticky" should "stay on same worker within burst" in {
    val picker = WorkerPicker.threadSticky(burstSize = 4)
    val first = picker.pick(10)
    (1 until 4).foreach { _ =>
      picker.pick(10) shouldBe first
    }
  }

  it should "potentially switch after burst expires" in {
    val picker = WorkerPicker.threadSticky(burstSize = 2)
    val first = picker.pick(100)
    picker.pick(100) shouldBe first // still in burst
    // After burst, reseeds — may or may not change (random)
    // Just verify it stays in bounds
    val next = picker.pick(100)
    next should be >= 0
    next should be < 100
  }

  it should "stay within bounds" in {
    val picker = WorkerPicker.threadSticky(burstSize = 8)
    (0 until 10000).foreach { _ =>
      val idx = picker.pick(5)
      idx should be >= 0
      idx should be < 5
    }
  }

  // --- Integration with NativeDispatcher ---

  "NativeDispatcher with picker" should "use the provided picker strategy" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      val perWorker = Array.fill(4)(new AtomicInteger(0))

      val dispatcher = system.spawnGroupOn(
        system.createPool(NativePoolConfig(threadCount = 2)),
        WorkerConfig(name = "picker-test", workerCount = 4, capacity = 256),
        Behavior.receive[String] { (ctx, _) =>
          perWorker(ctx.workerIndex).incrementAndGet()
          Behavior.same
        },
        picker = WorkerPicker.xorShift,
      )

      // Count what the mailboxes actually accepted: with capacity 256 and four
      // workers, a transiently slow consumer can push single mailboxes into
      // RejectNew territory, so asserting a hard 1000 races the drain speed.
      val enqueued = (0 until 1000).count { i => dispatcher.route(s"msg-$i") == SendResult.Enqueued }
      Thread.sleep(500)

      val total = perWorker.map(_.get()).sum
      total shouldBe enqueued
      // XorShift should spread roughly evenly
      perWorker.foreach { c =>
        c.get() should be >= 150
        c.get() should be <= 350
      }
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }
}
