// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class ScalaProfilerDrainSpec extends AnyFlatSpec with Matchers {

  private def withSystem(
      poolConfig: NativePoolConfig = NativePoolConfig(threadCount = 4),
  )(f: NativeWorkerSystem => Unit): Unit = {
    val system = new NativeWorkerSystem(poolConfig)
    try { f(system) }
    finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  sealed trait Cmd
  case class Record(value: Int) extends Cmd
  case class Drain(replyTo: ReplyRef[List[Int]]) extends Cmd

  private def buffering(buffer: List[Int]): Behavior[Cmd] =
    Behavior.receiveMessage[Cmd] {
      case Record(value) => buffering(value :: buffer)
      case Drain(replyTo) =>
        replyTo.succeed(buffer.reverse)
        Behavior.same
    }

  "broadcast drain" should "collect all routed messages after concurrent producer ingress" in withSystem() {
    system =>
      val workerCount = 8
      val producerCount = 10
      val messagesPerProducer = 2_000
      val nextId = new AtomicInteger(0)

      val dispatcher = system.spawnGroup(
        WorkerConfig(
          name = "progress",
          workerCount = workerCount,
          capacity = 4096,
        ),
        buffering(Nil),
        picker = WorkerPicker.xorShift,
      )

      val producers = (0 until producerCount).map { _ =>
        new Thread {
          override def run(): Unit = {
            var sent = 0
            while (sent < messagesPerProducer) {
              dispatcher.route(Record(nextId.getAndIncrement())) match {
                case SendResult.Enqueued =>
                  sent += 1
                case SendResult.RejectedFull | SendResult.DroppedByPolicy =>
                  Thread.`yield`()
                case SendResult.RejectedStopped =>
                  fail("dispatcher stopped while producers were active")
              }
            }
          }
        }
      }

      producers.foreach(_.start())
      producers.foreach(_.join(10000))

      producers.exists(_.isAlive) shouldBe false

      val expectedCount = producerCount * messagesPerProducer
      val collector = Collector[List[Int]](workerCount)
      dispatcher.broadcast(Drain(collector)).shouldBe(BroadcastResult.Accepted(workerCount))

      val deadline = System.currentTimeMillis() + 10000
      while (!collector.isDone && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      collector.isDone shouldBe true

      val drained = collector.successes.flatten
      drained.size shouldBe expectedCount
      drained.distinct.size shouldBe expectedCount
      drained.min shouldBe 0
      drained.max shouldBe (expectedCount - 1)
    }
}
