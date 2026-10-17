// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Try

/** Physical-thread controls shared unchanged by JVM and Native. */
abstract class GrowableWorkerSystemContract extends AnyFlatSpec with Matchers {
  protected def newGrowableSystem(): WorkerSystem

  private def withSystem(body: WorkerSystem => Unit): Unit = {
    val system = newGrowableSystem()
    try body(system)
    finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(30000L) shouldBe true
    }
  }

  "A growable ordinary worker" should "validate its name and administrative burst limit before spawning" in withSystem { system =>
    val behavior = Behavior.receiveMessage[Int](_ => Behavior.same)
    intercept[IllegalArgumentException](system.spawnGrowableSingle("", behavior))
    intercept[IllegalArgumentException](system.spawnGrowableSingle("invalid-burst", behavior, adminBurstLimit = 0))
    intercept[IllegalArgumentException](system.spawnGrowableSingle("invalid-burst", behavior, adminBurstLimit = -1))
  }

  it should "admit 320000 parallel messages without waiting for its blocked consumer and fence their exact per-producer FIFO" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val failures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val observed = Collector[Vector[Int]](1)
    type Message = Either[(Int, Int), ReplyRef[Vector[Int]]]
    def owning(counts: Vector[Int]): Behavior[Message] = Behavior.receiveMessage {
      case Left((-1, _)) =>
        entered.countDown()
        release.await()
        owning(counts)
      case Left((producer, index)) =>
        require(index == counts(producer), s"producer $producer expected ${counts(producer)}, got $index")
        owning(counts.updated(producer, index + 1))
      case Right(reply) =>
        require(reply.succeed(counts) == SendResult.Enqueued)
        owning(counts)
    }
    val ref = system.spawnGrowableSingle("parallel-growable", owning(Vector.fill(8)(0)))
    try {
      ref.send(Left((-1, 0))) shouldBe SendResult.Enqueued
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      val producers = (0 until 8).map { producer =>
        val thread = new Thread(() => {
          Try((0 until 40000).foreach { index =>
            require(ref.send(Left((producer, index))) == SendResult.Enqueued)
          }).failed.foreach(failures.add)
        })
        thread.start()
        thread
      }
      producers.foreach(_.join(30000L))
      producers.foreach(_.isAlive shouldBe false)
      failures.isEmpty shouldBe true
      // Every producer has returned Accepted before this same-lane read is published.
      ref.sealWithTerminal(Right(observed)) shouldBe SendResult.Enqueued
      ref.send(Left((0, 40000))) shouldBe SendResult.RejectedStopped
      ref.sendAdmin(Left((0, 40000))) shouldBe SendResult.RejectedStopped
    } finally release.countDown()
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.TerminalProcessed)
    observed.successes shouldBe Seq(Vector.fill(8)(40000))
    observed.failures shouldBe Seq.empty
  }

  it should "retain more than a million messages and process an ordinary read before graceful shutdown completes" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val observed = Collector[Long](1)
    type Message = Either[Int, ReplyRef[Long]]
    def owning(next: Int, sum: Long): Behavior[Message] = Behavior.receiveMessage {
      case Left(-1) =>
        entered.countDown()
        release.await()
        owning(next, sum)
      case Left(value) =>
        require(value == next)
        owning(next + 1, sum + value)
      case Right(reply) =>
        require(next == 1000001)
        require(reply.succeed(sum) == SendResult.Enqueued)
        owning(next, sum)
    }
    val ref = system.spawnGrowableSingle("million-growable", owning(0, 0L))
    try {
      ref.send(Left(-1)) shouldBe SendResult.Enqueued
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      (0 to 1000000).foreach(value => ref.send(Left(value)) shouldBe SendResult.Enqueued)
      ref.send(Right(observed)) shouldBe SendResult.Enqueued
      system.shutdown(ShutdownMode.GracefulDrain) shouldBe 1
      ref.send(Left(1000001)) shouldBe SendResult.RejectedStopped
    } finally release.countDown()
    system.hasTerminated(30000L) shouldBe true
    observed.successes shouldBe Seq(500000500000L)
    observed.failures shouldBe Seq.empty
    ref.pollCompletion shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
  }

  it should "retain the actual owner failure and reject late data" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val stopped = new CountDownLatch(1)
    val ref = system.spawnGrowableSingle("failed-growable", Behavior.receiveMessage[Int] { _ =>
      entered.countDown()
      release.await()
      Behavior.failed("actual growable owner failure")
    }.receiveSignal { case (_, Signal.PostStop) =>
      stopped.countDown()
      Behavior.same
    })
    try {
      ref.send(0) shouldBe SendResult.Enqueued
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      (1 to 10000).foreach(value => ref.send(value) shouldBe SendResult.Enqueued)
      ref.sealWithTerminal(-1) shouldBe SendResult.Enqueued
    } finally release.countDown()
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.Failed("actual growable owner failure"))
    stopped.getCount shouldBe 0L
    ref.send(1) shouldBe SendResult.RejectedStopped
  }

  it should "discard queued messages on immediate shutdown and cancel actual timers before completion" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val timer = new AtomicReference[Option[Cancellable]](None)
    val handled = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
    val behavior = Behavior.withTimerScheduler[Int] { timers =>
      timer.set(Some(timers.startSingleTimer(TimerKey("growable-cleanup"), -2, 600000L)))
      Behavior.receiveMessage[Int] { value =>
        if (value == -1) {
          entered.countDown()
          release.await()
        } else handled.add(value)
        Behavior.same
      }
    }
    val ref = system.spawnGrowableSingle("immediate-growable", behavior)
    try {
      ref.send(-1) shouldBe SendResult.Enqueued
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      (0 until 10000).foreach(value => ref.send(value) shouldBe SendResult.Enqueued)
      system.shutdown(ShutdownMode.Immediate) shouldBe 1
      ref.send(10001) shouldBe SendResult.RejectedStopped
    } finally release.countDown()
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
    timer.get().map(_.cancel()) shouldBe Some(0)
    handled.isEmpty shouldBe true
  }
}
