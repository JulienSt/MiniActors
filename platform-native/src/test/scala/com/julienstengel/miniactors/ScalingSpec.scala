// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Verifies that adding more workers improves processing throughput,
  * and that M workers on N threads (M > N) works correctly.
  *
  * Workers do non-trivial work so the bottleneck is computation,
  * not scheduling overhead. More workers = more parallelism = faster.
  */
class ScalingSpec extends AnyFlatSpec with Matchers {

  /** Simulates non-trivial work to make CPU the bottleneck. */
  private def doWork(): Unit = {
    var x = 0L
    var i = 0
    while (i < 200) { x += i * i; i += 1 }
    // Prevent dead-code elimination
    if (x == -1L) { throw new RuntimeException("impossible") }
  }

  /** Measures end-to-end processing throughput: time from first send
    * to last message processed, in messages/sec.
    */
  private def measureProcessingThroughput(
      threadCount: Int,
      workerCount: Int,
      totalMessages: Int,
      iterations: Int = 3,
  ): Long = {
    val samples = new Array[Long](iterations)

    (0 until iterations).foreach { iter =>
      val system = new NativeWorkerSystem(NativePoolConfig(threadCount = threadCount))
      try {
        val processed = new AtomicInteger(0)
        val pool = system.createPool(NativePoolConfig(threadCount = threadCount))

        val dispatcher = system.spawnGroupOn(
          pool,
          WorkerConfig(name = s"scale-$iter", workerCount = workerCount, capacity = 8192),
          Behavior.receiveMessage[Int] { _ =>
            doWork()
            processed.incrementAndGet()
            Behavior.same
          },
        )

        val start = System.nanoTime()

        // Send all messages from a single producer (avoids producer contention noise)
        (0 until totalMessages).foreach { i => dispatcher.route(i) }

        // Wait for all to be processed
        val deadline = System.currentTimeMillis() + 30000
        while (processed.get() < totalMessages && System.currentTimeMillis() < deadline) {
          Thread.sleep(1)
        }

        val elapsed = System.nanoTime() - start
        samples(iter) = totalMessages.toLong * 1_000_000_000L / elapsed
      } finally {
        system.shutdown(ShutdownMode.Immediate)
        system.hasTerminated(5000)
      }
    }

    samples.sorted.apply(iterations / 2) // median
  }

  // --- More workers = more throughput (with enough threads) ---

  "Worker scaling" should "improve processing throughput with more workers" in {
    val threadCount = 4
    val totalMessages = 20_000
    val workerCounts = Seq(1, 2, 4)

    val results = workerCounts.map { wc =>
      val ops = measureProcessingThroughput(threadCount, wc, totalMessages)
      (wc, ops)
    }

    info("")
    info(f"${"Workers"}%-10s | ${"Threads"}%-10s | ${"Processing msgs/sec"}")
    info("-" * 50)
    results.foreach { case (wc, ops) =>
      info(f"$wc%-10d | $threadCount%-10d | $ops%,15d msgs/sec")
    }
    info("")

    // 4 workers on 4 threads should process faster than 1 worker on 4 threads
    val oneWorker = results.find(_._1 == 1).get._2
    val fourWorkers = results.find(_._1 == 4).get._2
    fourWorkers should be > oneWorker
  }

  // --- Thread scaling ---

  "Thread scaling" should "improve processing throughput with more threads" in {
    val workerCount = 4
    val totalMessages = 20_000
    val threadCounts = Seq(1, 2, 4)

    val results = threadCounts.map { tc =>
      val ops = measureProcessingThroughput(tc, workerCount, totalMessages)
      (tc, ops)
    }

    info("")
    info(f"${"Threads"}%-10s | ${"Workers"}%-10s | ${"Processing msgs/sec"}")
    info("-" * 50)
    results.foreach { case (tc, ops) =>
      info(f"$tc%-10d | $workerCount%-10d | $ops%,15d msgs/sec")
    }
    info("")

    // 4 threads should process faster than 1 thread (with 4 workers doing real work)
    val oneThread = results.find(_._1 == 1).get._2
    val fourThreads = results.find(_._1 == 4).get._2
    fourThreads should be > oneThread
  }

  // --- M workers on N threads, M > N ---

  "M workers on N threads (M > N)" should "process all messages with 8 workers on 2 threads" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      val workerCount = 8
      val perWorker = Array.fill(workerCount)(new AtomicInteger(0))

      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "oversubscribed", workerCount = workerCount, capacity = 2048),
        Behavior.receive[Int] { (ctx, _) =>
          doWork()
          perWorker(ctx.workerIndex).incrementAndGet()
          Behavior.same
        },
      )

      val total = 8_000
      (0 until total).foreach { i => dispatcher.route(i) }

      val deadline = System.currentTimeMillis() + 30000
      while (perWorker.map(_.get()).sum < total && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      val counts = perWorker.map(_.get())
      counts.sum shouldBe total
      counts.foreach { c => c should be > 0 }

      info(s"8 workers on 2 threads: ${counts.mkString(", ")}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  it should "process all messages with 16 workers on 2 threads" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 2))
    try {
      val workerCount = 16
      val perWorker = Array.fill(workerCount)(new AtomicInteger(0))

      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "heavy-oversubscribed", workerCount = workerCount, capacity = 2048),
        Behavior.receive[Int] { (ctx, _) =>
          doWork()
          perWorker(ctx.workerIndex).incrementAndGet()
          Behavior.same
        },
      )

      val total = 16_000
      (0 until total).foreach { i => dispatcher.route(i) }

      val deadline = System.currentTimeMillis() + 30000
      while (perWorker.map(_.get()).sum < total && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      val counts = perWorker.map(_.get())
      counts.sum shouldBe total
      counts.foreach { c => c should be > 0 }

      info(s"16 workers on 2 threads: ${counts.mkString(", ")}")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  it should "handle burst from 8 producers across 32 workers on 4 threads" in {
    val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 4))
    try {
      val workerCount = 32
      val perWorker = Array.fill(workerCount)(new AtomicInteger(0))

      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "burst", workerCount = workerCount, capacity = 1024),
        Behavior.receive[Int] { (ctx, _) =>
          doWork()
          perWorker(ctx.workerIndex).incrementAndGet()
          Behavior.same
        },
      )

      val msgsPerProducer = 2_000
      val threads = (0 until 8).map { pid =>
        new Thread {
          override def run(): Unit = {
            (0 until msgsPerProducer).foreach { i =>
              dispatcher.route(pid * msgsPerProducer + i)
            }
          }
        }
      }
      threads.foreach(_.start())
      threads.foreach(_.join(30000))

      val total = 8 * msgsPerProducer
      info(s"Sending $total messages from 8 producers to 32 workers on 4 threads...")
      val deadline = System.currentTimeMillis() + 30000
      while (perWorker.map(_.get()).sum < total && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      val counts = perWorker.map(_.get())
      counts.sum shouldBe total

      val activeWorkers = counts.count(_ > 0)
      activeWorkers shouldBe workerCount

      info(s"32 workers on 4 threads, 8 producers: min=${counts.min} max=${counts.max} active=$activeWorkers/$workerCount")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }
}
