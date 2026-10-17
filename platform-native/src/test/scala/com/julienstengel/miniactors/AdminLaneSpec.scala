// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class AdminLaneSpec extends AnyFlatSpec with Matchers {

  private def withSystem(
      poolConfig: NativePoolConfig = NativePoolConfig(threadCount = 2),
  )(f: NativeWorkerSystem => Unit): Unit = {
    val system = new NativeWorkerSystem(poolConfig)
    try { f(system) }
    finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Admin processed before data under flood ---

  "admin lane" should "process admin messages before data under flood" in withSystem(
    NativePoolConfig(threadCount = 2, throughput = 8),
  ) { system =>
    val order = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    val ref = system.spawnSingle(
      "priority", 8192, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        // Slow processing so messages pile up
        var x = 0; (0 until 200).foreach { i => x += i }
        order.add(msg)
        Behavior.same
      },
      adminBurstLimit = 1024,
    )

    // Flood data lane
    (0 until 2000).foreach { i => ref.send(s"data-$i") }

    // Now send admin — should be processed before remaining data
    ref.sendAdmin("ADMIN-STOP")

    // Wait for all processing
    val deadline = System.currentTimeMillis() + 10000
    while (order.size() < 2001 && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }

    val list = new java.util.ArrayList[String]()
    order.forEach(v => list.add(v))

    val adminIdx = list.indexOf("ADMIN-STOP")
    adminIdx should be >= 0
    // Admin should appear early — within the first few batches
    // throughput=8 means at most 8 data per batch before admin check
    // With throughput=8, admin should appear within the first ~5% of messages
    // (exact position depends on timing between sender thread and pool thread)
    adminIdx should be < (2000 / 5)

    info(s"Admin processed at position $adminIdx out of ${list.size()} total")
  }

  // --- sendAdmin accepted when data lane is full ---

  it should "accept admin when data lane is full" in withSystem() { system =>
    val ref = system.spawnSingle(
      "full-test", 2, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ =>
        Thread.sleep(500) // hold the thread
        Behavior.same
      },
    )

    ref.send("a") shouldBe SendResult.Enqueued
    Thread.sleep(50)
    ref.send("b") shouldBe SendResult.Enqueued
    ref.send("c") shouldBe SendResult.Enqueued
    // Data lane is full
    ref.send("d") shouldBe SendResult.RejectedFull
    // Admin lane bypasses capacity
    ref.sendAdmin("control") shouldBe SendResult.Enqueued
  }

  // --- sendAdmin to stopped worker ---

  it should "return RejectedStopped for sendAdmin to stopped worker" in withSystem() { system =>
    val ref = system.spawnSingle(
      "stopper", 64, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.stopped },
    )

    ref.send("die")
    Thread.sleep(100)

    ref.sendAdmin("control") shouldBe SendResult.RejectedStopped
  }

  // --- replaceBehavior swaps behavior ---

  "replaceBehavior" should "swap active behavior for subsequent messages" in withSystem() {
    system =>
      val received = new AtomicReference[String]("")

      val ref = system.spawnSingle(
        "replace-test", 64, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[String] { msg =>
          received.set(s"old:$msg")
          Behavior.same
        },
      )

      ref.send("first")
      Thread.sleep(100)
      received.get() shouldBe "old:first"

      // Replace behavior
      system.replaceBehavior(ref, Behavior.receiveMessage[String] { msg =>
        received.set(s"new:$msg")
        Behavior.same
      }) shouldBe 1

      ref.send("second")
      Thread.sleep(100)
      received.get() shouldBe "new:second"
  }

  // --- replaceBehavior on stopped worker ---

  it should "return 0 on stopped worker" in withSystem() { system =>
    val ref = system.spawnSingle(
      "stopped-replace", 64, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.stopped },
    )

    ref.send("die")
    Thread.sleep(100)

    system.replaceBehavior(ref, Behavior.receiveMessage[String](_ => Behavior.same)) shouldBe 0
  }

  // --- Replacement preserves queued data ---

  it should "preserve queued data and process under new behavior" in withSystem(
    NativePoolConfig(threadCount = 1, throughput = 4),
  ) { system =>
    val results = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    val ref = system.spawnSingle(
      "preserve-test", 4096, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        // Slow so messages pile up
        var x = 0; (0 until 300).foreach { i => x += i }
        results.add(s"old:$msg")
        Behavior.same
      },
    )

    // Enqueue data
    (0 until 200).foreach { i => ref.send(s"msg-$i") }

    // Replace behavior — most messages should still be in mailbox
    system.replaceBehavior(ref, Behavior.receiveMessage[String] { msg =>
      var x = 0; (0 until 300).foreach { i => x += i }
      results.add(s"new:$msg")
      Behavior.same
    })

    // Wait for processing
    val deadline = System.currentTimeMillis() + 10000
    while (results.size() < 200 && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }

    val list = new java.util.ArrayList[String]()
    results.forEach(v => list.add(v))

    val newCount = (0 until list.size()).count(i => list.get(i).startsWith("new:"))
    newCount should be > 0
    info(s"${newCount} of ${list.size()} processed under new behavior")
  }

  // --- Worker idle, replaceBehavior, then next message uses new behavior ---

  it should "apply replacement on idle worker before next message" in withSystem() { system =>
    val tag = new AtomicReference[String]("")

    val ref = system.spawnSingle(
      "idle-replace", 64, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        tag.set(s"v1:$msg")
        Behavior.same
      },
    )

    // Let it become idle
    Thread.sleep(100)

    // Replace while idle
    system.replaceBehavior(ref, Behavior.receiveMessage[String] { msg =>
      tag.set(s"v2:$msg")
      Behavior.same
    })

    // Wait for replacement to be applied (cell is scheduled by replaceBehavior)
    Thread.sleep(100)

    // Now send — should use v2
    ref.send("hello")
    Thread.sleep(100)

    tag.get() shouldBe "v2:hello"
  }

  // --- Timers survive replacement ---

  it should "preserve existing timers across replacement" in withSystem() { system =>
    val timerFired = new AtomicBoolean(false)
    val behaviorTag = new AtomicReference[String]("")

    val ref = system.spawnSingle(
      "timer-replace", 64, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        timers.startSingleTimer(TimerKey("delayed"), "timer-msg", 200)
        Behavior.receiveMessage { msg =>
          behaviorTag.set(s"v1:$msg")
          if (msg == "timer-msg") { timerFired.set(true) }
          Behavior.same
        }
      },
    )

    Thread.sleep(50)

    // Replace behavior — timer should survive
    system.replaceBehavior(ref, Behavior.receiveMessage[String] { msg =>
      behaviorTag.set(s"v2:$msg")
      if (msg == "timer-msg") { timerFired.set(true) }
      Behavior.same
    })

    // Wait for timer to fire (200ms from start)
    Thread.sleep(400)

    timerFired.get() shouldBe true
    // Timer callback delivered under the NEW behavior
    behaviorTag.get() shouldBe "v2:timer-msg"
  }

  // --- Admin timer delivers via admin lane ---

  it should "deliver admin timer messages via admin lane under flood" in withSystem(
    NativePoolConfig(threadCount = 2, throughput = 8),
  ) { system =>
    val order = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    val ref = system.spawnSingle(
      "admin-timer", 8192, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        // Schedule an admin-lane timer that fires after 20ms
        timers.startSingleAdminTimer(TimerKey("deadline"), "DEADLINE", 20)
        Behavior.receiveMessage { msg =>
          // Slow enough that 2000 messages take >>20ms
          Thread.sleep(0, 100_000) // 0.1ms per message = 200ms total for 2000
          order.add(msg)
          Behavior.same
        }
      },
      adminBurstLimit = 1024,
    )

    // Flood data lane
    (0 until 2000).foreach { i => ref.send(s"data-$i") }

    // Wait for processing
    val deadline = System.currentTimeMillis() + 10000
    while (order.size() < 2001 && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }

    val list = new java.util.ArrayList[String]()
    order.forEach(v => list.add(v))

    val deadlineIdx = list.indexOf("DEADLINE")
    info(s"Admin timer DEADLINE at position $deadlineIdx of ${list.size()}")
    deadlineIdx should be >= 0
    // Timer fires at ~20ms, each data msg takes ~0.1ms.
    // Without admin lane: DEADLINE would be at position 2000 (end of data queue).
    // With admin lane + inter-message checking: DEADLINE should appear near
    // position ~200 (20ms / 0.1ms per msg).
    deadlineIdx should be < 1000
  }

  // --- sendAdmin and replaceBehavior rejected during drain ---

  it should "reject sendAdmin and replaceBehavior during graceful drain" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 1))
    val ref = system.spawnSingle(
      "drain-reject", 64, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.same },
    )

    system.shutdown(ShutdownMode.GracefulDrain)
    Thread.sleep(50)

    ref.sendAdmin("control") shouldBe SendResult.RejectedStopped
    system.replaceBehavior(ref, Behavior.receiveMessage[String](_ => Behavior.same)) shouldBe 0

    system.hasTerminated(5000)
  }

  // --- Admin roundtrip latency under data flood ---

  "admin roundtrip latency" should "be near-instant even under heavy data flood" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 32))
    try {
      sealed trait Cmd
      case class Data(payload: Int) extends Cmd
      case class Ping(replyTo: ReplyRef[Long]) extends Cmd

      val processed = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "latency-test", 8192, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Cmd] {
          case Data(_) =>
            // Simulate work
            var x = 0; (0 until 100).foreach { i => x += i }
            processed.incrementAndGet()
            Behavior.same
          case Ping(replyTo) =>
            replyTo.succeed(System.nanoTime())
            Behavior.same
        },
        adminBurstLimit = 1024,
      )

      // Start continuous data flood from 4 producers
      val running = new AtomicBoolean(true)
      val producers = (0 until 4).map { pid =>
        val t = new Thread {
          override def run(): Unit = {
            var i = 0
            while (running.get()) {
              ref.send(Data(i))
              i += 1
            }
          }
        }
        t.setDaemon(true)
        t.start()
        t
      }

      // Let data flood build up
      Thread.sleep(200)

      // Measure admin roundtrip: send Ping via admin, measure until reply
      val latencies = (0 until 10).map { i =>
        Thread.sleep(20) // space out measurements
        val sendTime = System.nanoTime()
        val replyTime = new AtomicLong(0)

        val result = ref.sendAdmin(Ping(new ReplyRef[Long] {
          def succeed(value: Long): SendResult = { replyTime.set(value); SendResult.Enqueued }
          def fail(error: Throwable): SendResult = SendResult.Enqueued
        }))

        if (result != SendResult.Enqueued) { -1L }
        else {
          // Wait for reply
          val deadline = System.currentTimeMillis() + 2000
          while (replyTime.get() == 0 && System.currentTimeMillis() < deadline) {
            Thread.`yield`()
          }

          val rt = replyTime.get()
          if (rt > 0) { (rt - sendTime) / 1000 } // microseconds
          else { -1L }
        }
      }

      running.set(false)
      producers.foreach(_.join(2000))

      val validLatencies = latencies.filter(_ > 0)
      validLatencies should not be empty

      val medianLatency = validLatencies.sorted.apply(validLatencies.size / 2)
      val dataProcessed = processed.get()

      info(s"Data processed during test: $dataProcessed")
      info(s"Admin roundtrip latencies (µs): ${validLatencies.mkString(", ")}")
      info(s"Median admin roundtrip: ${medianLatency}µs")

      // Admin roundtrip should be under 10ms even under flood
      // (without admin lane, it would be hundreds of ms waiting behind data)
      medianLatency should be < 10000L // 10ms in µs
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Data roundtrip for comparison ---

  "data lane roundtrip" should "show latency under flood (baseline comparison)" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2, throughput = 32))
    try {
      sealed trait Cmd
      case class Data(payload: Int) extends Cmd
      case class Ping(replyTo: ReplyRef[Long]) extends Cmd

      val processed = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "baseline-test", 8192, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Cmd] {
          case Data(_) =>
            var x = 0; (0 until 100).foreach { i => x += i }
            processed.incrementAndGet()
            Behavior.same
          case Ping(replyTo) =>
            replyTo.succeed(System.nanoTime())
            Behavior.same
        },
      )

      val running = new AtomicBoolean(true)
      val producers = (0 until 4).map { pid =>
        val t = new Thread {
          override def run(): Unit = {
            var i = 0
            while (running.get()) {
              ref.send(Data(i))
              i += 1
            }
          }
        }
        t.setDaemon(true)
        t.start()
        t
      }

      Thread.sleep(200)

      // Measure DATA lane roundtrip (no admin bypass)
      val latencies = (0 until 10).map { _ =>
        Thread.sleep(20)
        val sendTime = System.nanoTime()
        val replyTime = new AtomicLong(0)

        val result = ref.send(Ping(new ReplyRef[Long] {
          def succeed(value: Long): SendResult = { replyTime.set(value); SendResult.Enqueued }
          def fail(error: Throwable): SendResult = SendResult.Enqueued
        }))

        if (result != SendResult.Enqueued) { -1L }
        else {
          val deadline = System.currentTimeMillis() + 5000
          while (replyTime.get() == 0 && System.currentTimeMillis() < deadline) {
            Thread.`yield`()
          }

          val rt = replyTime.get()
          if (rt > 0) { (rt - sendTime) / 1000 } else { -1L }
        }
      }

      running.set(false)
      producers.foreach(_.join(2000))

      val validLatencies = latencies.filter(_ > 0)
      val medianLatency = if (validLatencies.nonEmpty) {
        validLatencies.sorted.apply(validLatencies.size / 2)
      } else { -1L }

      info(s"Data processed during test: ${processed.get()}")
      info(s"Data lane roundtrip latencies (µs): ${validLatencies.mkString(", ")}")
      info(s"Median data lane roundtrip: ${medianLatency}µs")
      info("(Compare with admin lane roundtrip above — admin should be much faster)")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }
}
