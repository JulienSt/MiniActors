// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Comparative benchmark of worker picker strategies.
  *
  * Each scenario runs multiple iterations in shuffled order to
  * eliminate ordering bias and cache warmth effects. Results are
  * reported as median ops/sec across iterations.
  */
class PickerBenchmark extends AnyFlatSpec with Matchers {

  private val workerCount = 8
  private val picksPerThread = 200_000
  private val iterations = 7

  private case class BenchResult(
      name: String,
      medianOpsPerSec: Long,
      minOpsPerSec: Long,
      maxOpsPerSec: Long,
      medianDeviation: Double,
      producerCount: Int,
  )

  /** Factory that creates a fresh picker instance for each iteration. */
  private type PickerFactory = () => WorkerPicker

  private def benchPicker(
      name: String,
      factory: PickerFactory,
      producerCount: Int,
  ): BenchResult = {
    val samples = new Array[(Long, Double)](iterations)

    (0 until iterations).foreach { iter =>
      val picker = factory()
      val counts = new Array[AtomicInteger](workerCount)
      (0 until workerCount).foreach { i => counts(i) = new AtomicInteger(0) }

      // Warmup each fresh picker
      (0 until 5_000).foreach { _ => picker.pick(workerCount) }

      val start = System.nanoTime()

      if (producerCount == 1) {
        (0 until picksPerThread).foreach { _ =>
          counts(picker.pick(workerCount)).incrementAndGet()
        }
      } else {
        val threads = (0 until producerCount).map { _ =>
          new Thread {
            override def run(): Unit = {
              (0 until picksPerThread).foreach { _ =>
                counts(picker.pick(workerCount)).incrementAndGet()
              }
            }
          }
        }
        threads.foreach(_.start())
        threads.foreach(_.join(30000))
      }

      val elapsed = System.nanoTime() - start
      val totalPicks = producerCount.toLong * picksPerThread
      val opsPerSec = totalPicks * 1_000_000_000L / elapsed

      val expected = totalPicks.toDouble / workerCount
      val maxDev = counts.map { c =>
        Math.abs(c.get().toDouble - expected) / expected * 100.0
      }.max

      samples(iter) = (opsPerSec, maxDev)
    }

    val sortedOps = samples.map(_._1).sorted
    val sortedDev = samples.map(_._2).sorted
    val mid = iterations / 2

    BenchResult(
      name = name,
      medianOpsPerSec = sortedOps(mid),
      minOpsPerSec = sortedOps(0),
      maxOpsPerSec = sortedOps(iterations - 1),
      medianDeviation = sortedDev(mid),
      producerCount = producerCount,
    )
  }

  private val strategies: Seq[(String, PickerFactory)] = Seq(
    ("RoundRobin", () => WorkerPicker.roundRobin),
    ("Random", () => WorkerPicker.random),
    ("XorShift", () => WorkerPicker.xorShift),
    ("ThreadSticky(16)", () => WorkerPicker.threadSticky(16)),
    ("ThreadSticky(64)", () => WorkerPicker.threadSticky(64)),
  )

  /** Runs all strategies in shuffled order per iteration to eliminate
    * ordering effects, then collects and reports median results.
    */
  private def runShuffledBench(producerCount: Int): Seq[BenchResult] = {
    // Collect raw samples: strategy name -> list of (ops, deviation)
    val rawSamples = scala.collection.mutable.Map[String, scala.collection.mutable.ArrayBuffer[(Long, Double)]]()
    strategies.foreach { case (name, _) =>
      rawSamples(name) = scala.collection.mutable.ArrayBuffer.empty
    }

    val rng = new java.util.Random(42)

    (0 until iterations).foreach { _ =>
      // Shuffle strategy order each iteration
      val shuffled = strategies.sortBy(_ => rng.nextInt())

      shuffled.foreach { case (name, factory) =>
        val picker = factory()
        val counts = new Array[AtomicInteger](workerCount)
        (0 until workerCount).foreach { i => counts(i) = new AtomicInteger(0) }

        // Warmup
        (0 until 5_000).foreach { _ => picker.pick(workerCount) }

        val start = System.nanoTime()

        if (producerCount == 1) {
          (0 until picksPerThread).foreach { _ =>
            counts(picker.pick(workerCount)).incrementAndGet()
          }
        } else {
          val threads = (0 until producerCount).map { _ =>
            new Thread {
              override def run(): Unit = {
                (0 until picksPerThread).foreach { _ =>
                  counts(picker.pick(workerCount)).incrementAndGet()
                }
              }
            }
          }
          threads.foreach(_.start())
          threads.foreach(_.join(30000))
        }

        val elapsed = System.nanoTime() - start
        val totalPicks = producerCount.toLong * picksPerThread
        val opsPerSec = totalPicks * 1_000_000_000L / elapsed

        val expected = totalPicks.toDouble / workerCount
        val maxDev = counts.map { c =>
          Math.abs(c.get().toDouble - expected) / expected * 100.0
        }.max

        rawSamples(name) += ((opsPerSec, maxDev))
      }
    }

    val mid = iterations / 2
    strategies.map { case (name, _) =>
      val samples = rawSamples(name).toArray
      val sortedOps = samples.map(_._1).sorted
      val sortedDev = samples.map(_._2).sorted
      BenchResult(
        name = name,
        medianOpsPerSec = sortedOps(mid),
        minOpsPerSec = sortedOps(0),
        maxOpsPerSec = sortedOps(iterations - 1),
        medianDeviation = sortedDev(mid),
        producerCount = producerCount,
      )
    }
  }

  private def printResults(results: Seq[BenchResult]): Unit = {
    info("")
    info(f"${"Strategy"}%-20s | ${"Median ops/sec"}%-16s | ${"Range"}%-28s | ${"Deviation"}")
    info("-" * 95)
    results.foreach { r =>
      info(
        f"${r.name}%-20s | ${r.medianOpsPerSec}%,12d    | ${r.minOpsPerSec}%,10d - ${r.maxOpsPerSec}%,10d    | ${r.medianDeviation}%5.1f%%"
      )
    }
    info("")
  }

  // --- Picker-only benchmarks (shuffled order, 7 iterations) ---

  "Picker benchmark (1 producer)" should "compare all strategies" in {
    val results = runShuffledBench(producerCount = 1)
    printResults(results)
    results.foreach { r => r.medianOpsPerSec should be > 0L }
  }

  "Picker benchmark (4 producers)" should "compare under contention" in {
    val results = runShuffledBench(producerCount = 4)
    printResults(results)
  }

  "Picker benchmark (8 producers)" should "compare under heavy contention" in {
    val results = runShuffledBench(producerCount = 8)
    printResults(results)
  }

  // --- End-to-end: real message routing (shuffled, 5 iterations) ---

  "End-to-end routing benchmark" should "compare pickers with real mailbox enqueue" in {
    val messagesPerProducer = 50_000
    val producerCount = 4
    val e2eIterations = 5

    val e2eStrategies: Seq[(String, PickerFactory)] = Seq(
      ("RoundRobin", () => WorkerPicker.roundRobin),
      ("Random", () => WorkerPicker.random),
      ("XorShift", () => WorkerPicker.xorShift),
      ("ThreadSticky(16)", () => WorkerPicker.threadSticky(16)),
    )

    val rawSamples = scala.collection.mutable.Map[String, scala.collection.mutable.ArrayBuffer[(Long, Double)]]()
    e2eStrategies.foreach { case (name, _) => rawSamples(name) = scala.collection.mutable.ArrayBuffer.empty }

    val rng = new java.util.Random(123)

    (0 until e2eIterations).foreach { _ =>
      val shuffled = e2eStrategies.sortBy(_ => rng.nextInt())

      shuffled.foreach { case (name, factory) =>
        val picker = factory()
        val system = new NativeWorkerSystem(NativePoolConfig(threadCount = 4))
        try {
          val perWorker = Array.fill(workerCount)(new AtomicInteger(0))

          val dispatcher = system.spawnGroupOn(
            system.createPool(NativePoolConfig(threadCount = 4)),
            WorkerConfig(name = "bench", workerCount = workerCount, capacity = 4096),
            Behavior.receive[Int] { (ctx, _) =>
              perWorker(ctx.workerIndex).incrementAndGet()
              Behavior.same
            },
            picker = picker,
          )

          // Warmup
          (0 until 1000).foreach { i => dispatcher.route(i) }
          Thread.sleep(50)
          perWorker.foreach(_.set(0))

          val start = System.nanoTime()

          val threads = (0 until producerCount).map { pid =>
            new Thread {
              override def run(): Unit = {
                (0 until messagesPerProducer).foreach { i =>
                  dispatcher.route(pid * messagesPerProducer + i)
                }
              }
            }
          }
          threads.foreach(_.start())
          threads.foreach(_.join(30000))

          val sendElapsed = System.nanoTime() - start
          val totalSent = producerCount.toLong * messagesPerProducer

          // Wait for processing
          val deadline = System.currentTimeMillis() + 10000
          while (
            perWorker.map(_.get()).sum < totalSent &&
            System.currentTimeMillis() < deadline
          ) { Thread.sleep(10) }

          val opsPerSec = totalSent * 1_000_000_000L / sendElapsed
          val expected = totalSent.toDouble / workerCount
          val maxDev = perWorker.map { c =>
            Math.abs(c.get().toDouble - expected) / expected * 100.0
          }.max

          rawSamples(name) += ((opsPerSec, maxDev))
        } finally {
          system.shutdown(ShutdownMode.Immediate)
          system.hasTerminated(5000)
        }
      }
    }

    val mid = e2eIterations / 2
    info("")
    info(f"${"Strategy"}%-20s | ${"Median ops/sec"}%-16s | ${"Range"}%-28s | ${"Deviation"}")
    info("-" * 95)
    e2eStrategies.foreach { case (name, _) =>
      val samples = rawSamples(name).toArray
      val sortedOps = samples.map(_._1).sorted
      val sortedDev = samples.map(_._2).sorted
      info(
        f"$name%-20s | ${sortedOps(mid)}%,12d    | ${sortedOps(0)}%,10d - ${sortedOps(e2eIterations - 1)}%,10d    | ${sortedDev(mid)}%5.1f%%"
      )
    }
    info(s"\n(${e2eIterations} iterations, shuffled order, ${producerCount} producers x ${messagesPerProducer} msgs -> ${workerCount} workers)")
  }
}
