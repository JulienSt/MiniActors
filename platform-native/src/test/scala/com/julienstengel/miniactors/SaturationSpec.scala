// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Stress tests that verify correctness under sustained high-throughput load. */
class SaturationSpec extends AnyFlatSpec with Matchers {

  // --- Sustained single-producer throughput ---

  "single-producer throughput" should "process all messages without loss" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      val total = 100_000
      val received = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "throughput",
        1024,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { _ =>
          received.incrementAndGet()
          Behavior.same
        },
      )

      var enqueued = 0
      var rejected = 0
      (0 until total).foreach { i =>
        ref.send(i) match {
          case SendResult.Enqueued => enqueued += 1
          case _                  => rejected += 1
        }
      }

      // Wait for processing to complete
      val deadline = System.currentTimeMillis() + 10000
      while (received.get() < enqueued && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      received.get() shouldBe enqueued
      info(s"enqueued=$enqueued rejected=$rejected processed=${received.get()}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Multi-producer saturation ---

  "multi-producer saturation" should "handle concurrent sends without corruption" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 4))
    try {
      val producerCount = 8
      val msgsPerProducer = 10_000
      val received = new AtomicInteger(0)
      val totalEnqueued = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "multi-prod",
        2048,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { _ =>
          received.incrementAndGet()
          Behavior.same
        },
      )

      val producers = (0 until producerCount).map { pid =>
        new Thread {
          override def run(): Unit = {
            (0 until msgsPerProducer).foreach { i =>
              if (ref.send(pid * msgsPerProducer + i) == SendResult.Enqueued) {
                totalEnqueued.incrementAndGet()
              }
            }
          }
        }
      }

      producers.foreach(_.start())
      producers.foreach(_.join(10000))

      val deadline = System.currentTimeMillis() + 10000
      val target = totalEnqueued.get()
      while (received.get() < target && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      received.get() shouldBe target
      info(s"producers=$producerCount enqueued=$target processed=${received.get()}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Worker pool saturation with round-robin ---

  "worker pool saturation" should "distribute load evenly under pressure" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 4))
    try {
      val workerCount = 4
      val totalMessages = 40_000
      val perWorker = new Array[AtomicInteger](workerCount)
      (0 until workerCount).foreach { i => perWorker(i) = new AtomicInteger(0) }

      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "saturate", workerCount = workerCount, capacity = 2048),
        Behavior.receive[Int] { (ctx, _) =>
          perWorker(ctx.workerIndex).incrementAndGet()
          Behavior.same
        },
      )

      (0 until totalMessages).foreach { i => dispatcher.route(i) }

      val deadline = System.currentTimeMillis() + 10000
      while (
        perWorker.map(_.get()).sum < totalMessages &&
        System.currentTimeMillis() < deadline
      ) {
        Thread.sleep(10)
      }

      val counts = perWorker.map(_.get())
      val total = counts.sum
      total shouldBe totalMessages

      // Each worker should get roughly totalMessages/workerCount (within 10%)
      val expected = totalMessages / workerCount
      counts.foreach { c =>
        c should be >= (expected * 9 / 10)
        c should be <= (expected * 11 / 10)
      }

      info(s"distribution: ${counts.mkString(", ")}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Backpressure under overload ---

  "backpressure under overload" should "reject excess messages predictably" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 1))
    try {
      val processed = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "backpressure",
        32,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { _ =>
          // Slow consumer
          var x = 0; (0 until 1000).foreach { i => x += i }
          processed.incrementAndGet()
          Behavior.same
        },
      )

      var enqueued = 0
      var rejected = 0
      (0 until 10_000).foreach { i =>
        ref.send(i) match {
          case SendResult.Enqueued    => enqueued += 1
          case SendResult.RejectedFull => rejected += 1
          case other                  => fail(s"unexpected: $other")
        }
      }

      // Should have rejected a significant number
      rejected should be > 0
      info(s"enqueued=$enqueued rejected=$rejected")

      // Wait for processing
      val deadline = System.currentTimeMillis() + 10000
      while (processed.get() < enqueued && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }
      processed.get() shouldBe enqueued
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- DropOldest under sustained pressure ---

  "DropOldest under pressure" should "keep newest messages and maintain FIFO within window" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 1))
    try {
      val received = new java.util.concurrent.ConcurrentLinkedQueue[Int]()

      val ref = system.spawnSingle(
        "drop-oldest",
        64,
        OverflowPolicy.DropOldest,
        Behavior.receiveMessage[Int] { msg =>
          // Slow consumer so mailbox fills up
          var x = 0; (0 until 500).foreach { i => x += i }
          received.add(msg)
          Behavior.same
        },
      )

      // Flood with sequential messages
      (0 until 5000).foreach { i => ref.send(i) }

      // Wait for processing
      val deadline = System.currentTimeMillis() + 10000
      while (received.size() < 64 && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      system.shutdown(ShutdownMode.GracefulDrain)
      system.hasTerminated(10000)

      // All received messages should be in increasing order (FIFO preserved)
      val list = new java.util.ArrayList[Int]()
      received.forEach(v => list.add(v))
      list.size() should be > 0

      (0 until list.size() - 1).foreach { i =>
        list.get(i) should be < list.get(i + 1)
      }

      info(s"received=${list.size()} first=${list.get(0)} last=${list.get(list.size() - 1)}")
    } finally {
      // Already shut down above, but ensure cleanup
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Behavior transitions under load ---

  "behavior transitions under load" should "maintain correct state through rapid transitions" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      sealed trait Cmd
      case class Add(n: Int) extends Cmd
      case class Get(replyTo: ReplyRef[Long]) extends Cmd

      def summer(total: Long): Behavior[Cmd] = {
        Behavior.receiveMessage[Cmd] {
          case Add(n)     => summer(total + n)
          case Get(reply) => reply.succeed(total); Behavior.same
        }
      }

      val ref = system.spawnSingle("summer", 4096, OverflowPolicy.RejectNew, summer(0L))

      val count = 50_000
      var enqueued = 0
      // Track the sum of the messages that were actually accepted: with a
      // concurrent consumer, rejections interleave with acceptances, so the
      // accepted set is NOT the prefix 1..enqueued and a closed-form sum over
      // the count would compare against the wrong messages.
      var acceptedSum = 0L
      (1 to count).foreach { i =>
        if (ref.send(Add(i)) == SendResult.Enqueued) {
          enqueued += 1
          acceptedSum += i
        }
      }

      // Wait for processing
      Thread.sleep(500)

      // Query the final sum
      val result = new AtomicLong(-1)
      val replyRef = new ReplyRef[Long] {
        def succeed(value: Long): SendResult = { result.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }
      ref.send(Get(replyRef))

      val deadline = System.currentTimeMillis() + 5000
      while (result.get() == -1 && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      result.get() shouldBe acceptedSum
      info(s"enqueued=$enqueued sum=${result.get()}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Restart under sustained load ---

  "restart under sustained load" should "recover and continue processing" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      val processed = new AtomicInteger(0)
      val crashes = new AtomicInteger(0)

      val ref = system.spawnSingle(
        "restart-load",
        2048,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { msg =>
          if (msg % 100 == 0) {
            crashes.incrementAndGet()
            throw new RuntimeException(s"crash on $msg")
          }
          processed.incrementAndGet()
          Behavior.same
        },
        failureHandler = _ => FailureDirective.Restart,
      )

      val total = 10_000
      var enqueued = 0
      (0 until total).foreach { i =>
        if (ref.send(i) == SendResult.Enqueued) { enqueued += 1 }
      }

      val deadline = System.currentTimeMillis() + 10000
      while (
        processed.get() + crashes.get() < enqueued &&
        System.currentTimeMillis() < deadline
      ) {
        Thread.sleep(10)
      }

      processed.get() shouldBe (enqueued - crashes.get())
      crashes.get() should be > 0
      ref.send(99999) should not be SendResult.RejectedStopped // still alive

      info(s"enqueued=$enqueued processed=${processed.get()} crashes=${crashes.get()}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Broadcast + collect under load ---

  "broadcast collect under load" should "collect all replies under concurrent pressure" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 4))
    try {
      sealed trait Cmd
      case class Store(value: Int) extends Cmd
      case class Drain(replyTo: ReplyRef[Int]) extends Cmd

      def counter(count: Int): Behavior[Cmd] = {
        Behavior.receiveMessage[Cmd] {
          case Store(_)     => counter(count + 1)
          case Drain(reply) => reply.succeed(count); Behavior.same
        }
      }

      val workerCount = 4
      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "collect-load", workerCount = workerCount, capacity = 4096),
        counter(0),
      )

      // Flood with store messages
      val total = 20_000
      (0 until total).foreach { i => dispatcher.route(Store(i)) }

      // Wait for processing
      Thread.sleep(500)

      // Collect from all workers
      val collector = Collector[Int](workerCount)
      dispatcher.broadcast(Drain(collector))

      val deadline = System.currentTimeMillis() + 5000
      while (!collector.isDone && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      collector.isDone shouldBe true
      collector.failures shouldBe empty
      val totalCollected = collector.successes.sum
      totalCollected shouldBe total

      info(s"per-worker: ${collector.successes.mkString(", ")}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Graceful drain under load ---

  "graceful drain under load" should "process all enqueued messages before stopping" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    val processed = new AtomicInteger(0)

    val ref = system.spawnSingle(
      "drain-load",
      8192,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[Int] { _ =>
        processed.incrementAndGet()
        Behavior.same
      },
    )

    val total = 50_000
    var enqueued = 0
    (0 until total).foreach { i =>
      if (ref.send(i) == SendResult.Enqueued) { enqueued += 1 }
    }

    system.shutdown(ShutdownMode.GracefulDrain)
    system.hasTerminated(10000) shouldBe true

    processed.get() shouldBe enqueued
    info(s"enqueued=$enqueued drained=${processed.get()}")
  }
}
