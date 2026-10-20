// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.{Failure, Success, Try}

/** Reply completion contracts shared by the actual JVM and Native worker backends. */
trait CollectorCompletionContract extends AnyFlatSpec with Matchers {
  protected def createWorkerSystem(): WorkerSystem

  private def createWaiter(collector: Collector[Int]): (thread: Thread, entered: CountDownLatch,
    returned: CountDownLatch, result: AtomicReference[Try[Boolean]], interrupted: AtomicBoolean) = {
    val entered = new CountDownLatch(1)
    val returned = new CountDownLatch(1)
    val result = new AtomicReference[Try[Boolean]](Failure(new IllegalStateException("waiter has not returned")))
    val interrupted = new AtomicBoolean(false)
    val thread = new Thread(() => {
      entered.countDown()
      result.set(collector.hasCompleted(2000L))
      interrupted.set(Thread.currentThread().isInterrupted)
      returned.countDown()
    }, "collector-completion-waiter")
    (thread, entered, returned, result, interrupted)
  }

  "Collector.hasCompleted" should "observe an actual worker reply without requiring worker termination" in {
    val system = createWorkerSystem()
    val collector = Collector[Int](1)
    val worker = system.spawnSingle[Int]("collector-reply", 8, OverflowPolicy.RejectNew,
      Behavior.receiveMessage { value =>
        collector.succeed(value)
        Behavior.same
      })
    try {
      worker.send(42) shouldBe SendResult.Enqueued
      collector.hasCompleted(2000L) shouldBe Success(true)
      collector.successes shouldBe Seq(42)
      worker.pollCompletion shouldBe None
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      system.hasTerminated(2000L) shouldBe true
    }
  }

  it should "wake only after the expected mixed success and failure count has arrived" in {
    val collector = Collector[Int](3)
    val error = new IllegalStateException("actual failure reply")
    collector.succeed(1) shouldBe SendResult.Enqueued
    val waiter = createWaiter(collector)
    waiter.thread.start()
    try {
      waiter.entered.await(1L, TimeUnit.SECONDS) shouldBe true
      waiter.returned.await(25L, TimeUnit.MILLISECONDS) shouldBe false
      collector.fail(error) shouldBe SendResult.Enqueued
      waiter.returned.await(25L, TimeUnit.MILLISECONDS) shouldBe false
      collector.succeed(3) shouldBe SendResult.Enqueued
      waiter.returned.await(1L, TimeUnit.SECONDS) shouldBe true
      waiter.result.get() shouldBe Success(true)
      collector.replies shouldBe Seq(Right(1), Left(error), Right(3))
    } finally {
      waiter.thread.interrupt()
      waiter.thread.join(2000L)
      waiter.thread.isAlive shouldBe false
    }
  }

  it should "return a real bounded timeout without cancelling partial or later replies" in {
    val collector = Collector[Int](2)
    val error = new IllegalArgumentException("late failure")
    collector.succeed(1) shouldBe SendResult.Enqueued
    collector.hasCompleted(20L) shouldBe Success(false)
    collector.replies shouldBe Seq(Right(1))
    collector.offer(Left(error)) shouldBe CollectorReceipt.LateAfterTimeout(received = 2, expected = 2)
    collector.hasCompleted(0L) shouldBe Success(true)
    collector.replies shouldBe Seq(Right(1), Left(error))
    collector.offer(Right(3)) shouldBe CollectorReceipt.LateAfterCompletion(received = 3, expected = 2)
    collector.succeed(4) shouldBe SendResult.Enqueued
    collector.replies shouldBe Seq(Right(1), Left(error), Right(3), Right(4))
  }

  it should "hand exactly one concurrent reply the Completed receipt and store the rest as late" in {
    val collector = Collector[Int](3)
    val start = new CountDownLatch(1)
    val receipts = new AtomicReference(Vector.empty[CollectorReceipt])
    val repliers = Vector.tabulate(8) { index =>
      new Thread(() => {
        start.await()
        val receipt = collector.offer(Right(index))
        val _ = receipts.updateAndGet(_ :+ receipt)
      }, s"collector-replier-$index")
    }
    repliers.foreach(_.start())
    start.countDown()
    repliers.foreach(_.join(2000L))
    repliers.exists(_.isAlive) shouldBe false
    val observed = receipts.get()
    observed.count(_ == CollectorReceipt.Completed(expected = 3)) shouldBe 1
    observed.collect { case CollectorReceipt.LateAfterCompletion(received, 3) => received }.sorted shouldBe Vector(4, 5, 6, 7, 8)
    observed.collect { case CollectorReceipt.Collected(received, _) => received }.sorted shouldBe Vector(1, 2)
    collector.received shouldBe 8
  }

  it should "wake every waiter when an actual failure reply completes the collector" in {
    val collector = Collector[Int](1)
    val waiters = Vector.fill(3)(createWaiter(collector))
    waiters.foreach(_.thread.start())
    try {
      waiters.foreach(_.entered.await(1L, TimeUnit.SECONDS) shouldBe true)
      waiters.foreach(_.returned.await(25L, TimeUnit.MILLISECONDS) shouldBe false)
      val error = new IllegalStateException("failed response")
      collector.fail(error) shouldBe SendResult.Enqueued
      waiters.foreach { waiter =>
        waiter.returned.await(1L, TimeUnit.SECONDS) shouldBe true
        waiter.result.get() shouldBe Success(true)
      }
      collector.failures shouldBe Seq(error)
    } finally {
      waiters.foreach { waiter =>
        waiter.thread.interrupt()
        waiter.thread.join(2000L)
        waiter.thread.isAlive shouldBe false
      }
    }
  }

  it should "report an interrupted pending wait and restore its caller flag without cancelling replies" in {
    val collector = Collector[Int](1)
    val waiter = createWaiter(collector)
    waiter.thread.start()
    try {
      waiter.entered.await(1L, TimeUnit.SECONDS) shouldBe true
      waiter.returned.await(25L, TimeUnit.MILLISECONDS) shouldBe false
      waiter.thread.interrupt()
      waiter.returned.await(1L, TimeUnit.SECONDS) shouldBe true
      waiter.result.get() match {
        case Failure(_: InterruptedException) => succeed
        case other => fail(s"expected interrupted wait failure, got $other")
      }
      waiter.interrupted.get() shouldBe true
      collector.isDone shouldBe false
      collector.succeed(7) shouldBe SendResult.Enqueued
      collector.hasCompleted(0L) shouldBe Success(true)
      collector.successes shouldBe Seq(7)
    } finally {
      waiter.thread.interrupt()
      waiter.thread.join(2000L)
      waiter.thread.isAlive shouldBe false
    }
  }

  it should "preserve an already-set interrupt flag when the actual collector is already complete" in {
    val collector = Collector[Int](1)
    collector.succeed(9) shouldBe SendResult.Enqueued
    val result = new AtomicReference[Try[Boolean]](Failure(new IllegalStateException("not called")))
    val interrupted = new AtomicBoolean(false)
    val thread = new Thread(() => {
      Thread.currentThread().interrupt()
      result.set(collector.hasCompleted(2000L))
      interrupted.set(Thread.currentThread().isInterrupted)
    }, "collector-completed-interrupt")
    thread.start()
    thread.join(2000L)
    thread.isAlive shouldBe false
    result.get() shouldBe Success(true)
    interrupted.get() shouldBe true
  }

  it should "report a pre-interrupted pending wait as failure without losing the caller flag" in {
    val collector = Collector[Int](1)
    val result = new AtomicReference[Try[Boolean]](Failure(new IllegalStateException("not called")))
    val interrupted = new AtomicBoolean(false)
    val thread = new Thread(() => {
      Thread.currentThread().interrupt()
      result.set(collector.hasCompleted(2000L))
      interrupted.set(Thread.currentThread().isInterrupted)
    }, "collector-pending-interrupt")
    thread.start()
    thread.join(2000L)
    thread.isAlive shouldBe false
    result.get() match {
      case Failure(_: InterruptedException) => succeed
      case other => fail(s"expected pre-interrupted failure, got $other")
    }
    interrupted.get() shouldBe true
    collector.isDone shouldBe false
  }

  it should "poll genuine pending state for nonpositive budgets" in {
    val collector = Collector[Int](1)
    collector.hasCompleted(0L) shouldBe Success(false)
    collector.hasCompleted(-1L) shouldBe Success(false)
    collector.succeed(5) shouldBe SendResult.Enqueued
    collector.hasCompleted(-1L) shouldBe Success(true)
  }
}
