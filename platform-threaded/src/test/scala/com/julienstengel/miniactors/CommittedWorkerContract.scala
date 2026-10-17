// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.Success

/** Actual physical-thread publication controls shared unchanged by JVM and Native. */
abstract class CommittedWorkerContract extends AnyFlatSpec with Matchers {
  protected def newCommittedSystem(): WorkerSystem
  protected def committedWaits: ThreadedWaits

  private def withSystem(body: WorkerSystem => Unit): Unit = {
    val system = newCommittedSystem()
    try body(system)
    finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(30000L) shouldBe true
    }
  }

  "A committed worker" should "keep direct whole-state reads and its result pending until the serial transition returns" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val ref = system.spawnCommittedSingle[Int, (Long, Long), Int]("committed-ordering", (Long.MinValue, Long.MaxValue),
      (current, command) => {
        val next = (current._2, current._1)
        entered.countDown()
        release.await()
        CommittedTransition(next, command)
      })
    val request = CommittedRequest[Int, Int](17)
    val receipt = request.receipt
    try {
      ref.readCommitted shouldBe ((Long.MinValue, Long.MaxValue))
      ref.send(request) shouldBe CommittedAdmission.Accepted
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      (0 until 10000).foreach { _ =>
        ref.readCommitted shouldBe ((Long.MinValue, Long.MaxValue))
        receipt.poll shouldBe None
      }
      receipt.hasCompleted(0L) shouldBe Success(false)
    } finally release.countDown()
    receipt.hasCompleted(30000L) shouldBe Success(true)
    receipt.poll shouldBe Some(CommitOutcome.Applied(17))
    ref.readCommitted shouldBe ((Long.MaxValue, Long.MinValue))
  }

  it should "settle the failed transition and actually discarded queue with the original owner failure" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val cause = new IllegalArgumentException("actual transition failure")
    val ref = system.spawnCommittedSingle[Int, Int, Int]("committed-failure", 4, (current, _) => {
      val candidate = current + 1
      entered.countDown()
      release.await()
      if (candidate == 5) throw cause
      CommittedTransition(candidate, candidate)
    })
    val failed = CommittedRequest[Int, Int](1)
    val queued = CommittedRequest[Int, Int](2)
    try {
      ref.send(failed) shouldBe CommittedAdmission.Accepted
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      ref.send(queued) shouldBe CommittedAdmission.Accepted
      failed.receipt.poll shouldBe None
      ref.readCommitted shouldBe 4
    } finally release.countDown()
    val completion = ref.awaitCompletion(30000L)
    completion shouldBe Some(WorkerCompletion.Failed("actual transition failure", Some(cause)))
    failed.receipt.poll shouldBe Some(CommitOutcome.NotApplied(cause))
    queued.receipt.poll shouldBe completion.map(CommitOutcome.Discarded(_))
    ref.readCommitted shouldBe 4
    val late = CommittedRequest[Int, Int](3)
    ref.send(late) shouldBe CommittedAdmission.Rejected(SendResult.RejectedStopped)
    late.receipt.poll shouldBe Some(CommitOutcome.Rejected(SendResult.RejectedStopped))
    ref.send(failed) shouldBe CommittedAdmission.AlreadySubmitted
    failed.receipt.poll shouldBe Some(CommitOutcome.NotApplied(cause))
  }

  it should "restart the fixed program from its latest committed state with distinct failed and applied receipts" in withSystem { system =>
    val cause = new IllegalArgumentException("restart this actual transition")
    val ref = system.spawnCommittedSingle[Int, Int, Int]("committed-restart", 0, (current, delta) => {
      if (delta < 0) throw cause
      CommittedTransition(current + delta, current + delta)
    }, _ => FailureDirective.Restart)
    val first = CommittedRequest[Int, Int](7)
    ref.send(first) shouldBe CommittedAdmission.Accepted
    first.receipt.hasCompleted(30000L) shouldBe Success(true)
    first.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
    val failed = CommittedRequest[Int, Int](-1)
    val after = CommittedRequest[Int, Int](3)
    ref.send(failed) shouldBe CommittedAdmission.Accepted
    ref.send(after) shouldBe CommittedAdmission.Accepted
    after.receipt.hasCompleted(1000L) shouldBe Success(true)
    failed.receipt.poll shouldBe Some(CommitOutcome.NotApplied(cause))
    after.receipt.poll shouldBe Some(CommitOutcome.Applied(10))
    ref.readCommitted shouldBe 10
    first.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
  }

  // Unbounded pool admission no longer throws InterruptedException (PoolInterruptionSpec): an interrupted sender is admitted
  // with its flag intact. Scheduling ownership after a submission that genuinely fails is covered by the next control.
  it should "admit an interrupted sender without consuming its flag and apply its operation on real pool work" in {
    val pool = new ThreadedWorkerPool(1, 1, committedWaits)
    val scheduler = new ThreadedScheduler(committedWaits)
    val spawn = new SpawnFunction {
      def apply[B](name: String, behavior: Behavior[B], capacity: Int, overflowPolicy: OverflowPolicy,
          failureHandler: Throwable => FailureDirective): WorkerRef[B] = WorkerRef.dead[B](name)
    }
    val cell = new ThreadedWorkerCell[CommittedRequest[Int, Int]](("interrupted-sender", 0), Behavior.same,
      new GrowableMailbox[CommittedRequest[Int, Int]], pool, scheduler, _ => FailureDirective.Stop, spawn,
      initialCommitted = Some(CommittedProgram[Int, Int, Int](0, (current, delta) => CommittedTransition(current + delta, current + delta))))
    val ref = cell.committedRef[Int, Int, Int]
    val admitted = Collector[(CommittedAdmission, Boolean)](1)
    val request = CommittedRequest[Int, Int](7)
    try {
      cell.start()
      val caller = new Thread(() => {
        Thread.currentThread().interrupt()
        admitted.succeed(ref.send(request) -> Thread.currentThread().isInterrupted)
        ()
      })
      caller.start()
      caller.join(10000L)
      caller.isAlive shouldBe false
      admitted.successes shouldBe Vector(CommittedAdmission.Accepted -> true)
      request.receipt.hasCompleted(1000L) shouldBe Success(true)
      request.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
      ref.readCommitted shouldBe 7
    } finally {
      cell.stop()
      cell.ref.awaitCompletion(10000L) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
      scheduler.shutdown()
      pool.shutdown()
      scheduler.hasTerminated(10000L) shouldBe true
      pool.hasTerminated(10000L) shouldBe true
    }
  }

  it should "retain an enqueued operation after a failed real pool submission and schedule it on later real work" in {
    val failNext = new java.util.concurrent.atomic.AtomicBoolean(false)
    val refusal = new IllegalStateException("actual pool enqueue failure")
    val pool = new ThreadedWorkerPool(1, 1, committedWaits) {
      override def submit(task: Runnable): Int =
        if (failNext.compareAndSet(true, false)) throw refusal else super.submit(task)
    }
    val scheduler = new ThreadedScheduler(committedWaits)
    val spawn = new SpawnFunction {
      def apply[B](name: String, behavior: Behavior[B], capacity: Int, overflowPolicy: OverflowPolicy,
          failureHandler: Throwable => FailureDirective): WorkerRef[B] = WorkerRef.dead[B](name)
    }
    val cell = new ThreadedWorkerCell[CommittedRequest[Int, Int]](("failed-scheduling", 0), Behavior.same,
      new GrowableMailbox[CommittedRequest[Int, Int]], pool, scheduler, _ => FailureDirective.Stop, spawn,
      initialCommitted = Some(CommittedProgram[Int, Int, Int](0, (current, delta) => CommittedTransition(current + delta, current + delta))))
    val ref = cell.committedRef[Int, Int, Int]
    val idle = new CountDownLatch(1)
    val thrown = new java.util.concurrent.atomic.AtomicReference[Option[Throwable]](None)
    val request = CommittedRequest[Int, Int](7)
    val retainedReceipt = request.receipt
    try {
      cell.start()
      pool.submit(new Runnable { def run(): Unit = idle.countDown() }) shouldBe 1
      idle.await(10L, TimeUnit.SECONDS) shouldBe true
      failNext.set(true)
      val caller = new Thread(() => {
        try { ref.send(request); () }
        catch { case cause: IllegalStateException => thrown.set(Some(cause)) }
      })
      caller.start()
      caller.join(10000L)
      caller.isAlive shouldBe false
      thrown.get().exists(_ eq refusal) shouldBe true
      retainedReceipt.poll shouldBe None
      ref.readCommitted shouldBe 0
      ref.send(request) shouldBe CommittedAdmission.AlreadySubmitted
      retainedReceipt.poll shouldBe None
      val later = CommittedRequest[Int, Int](3)
      ref.send(later) shouldBe CommittedAdmission.Accepted
      retainedReceipt.hasCompleted(1000L) shouldBe Success(true)
      later.receipt.hasCompleted(1000L) shouldBe Success(true)
      retainedReceipt.poll shouldBe Some(CommitOutcome.Applied(7))
      later.receipt.poll shouldBe Some(CommitOutcome.Applied(10))
      ref.readCommitted shouldBe 10
    } finally {
      // Rescue only a broken scheduling-ownership fixture so real pool threads cannot escape this test.
      if (retainedReceipt.poll.isEmpty) pool.submit(cell)
      cell.stop()
      cell.ref.awaitCompletion(10000L) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
      scheduler.shutdown()
      pool.shutdown()
      scheduler.hasTerminated(10000L) shouldBe true
      pool.hasTerminated(10000L) shouldBe true
    }
  }

  it should "seal the real FIFO, preserve duplicate evidence and retain Applied through later failure" in withSystem { system =>
    val cause = new IllegalArgumentException("failure after an actual commit")
    val ref = system.spawnCommittedSingle[Int, Int, Int]("committed-terminal", 0, (current, delta) => {
      if (delta < 0) throw cause
      CommittedTransition(current + delta, current + delta)
    })
    val first = CommittedRequest[Int, Int](7)
    ref.send(first) shouldBe CommittedAdmission.Accepted
    ref.send(first) shouldBe CommittedAdmission.AlreadySubmitted
    val finalRequest = CommittedRequest[Int, Int](-1)
    ref.sealWithTerminal(finalRequest) shouldBe CommittedAdmission.Accepted
    ref.sealWithTerminal(finalRequest) shouldBe CommittedAdmission.AlreadySubmitted
    val rejected = CommittedRequest[Int, Int](100)
    ref.send(rejected) shouldBe CommittedAdmission.Rejected(SendResult.RejectedStopped)
    rejected.receipt.poll shouldBe Some(CommitOutcome.Rejected(SendResult.RejectedStopped))
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.Failed("failure after an actual commit", Some(cause)))
    first.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
    finalRequest.receipt.poll shouldBe Some(CommitOutcome.NotApplied(cause))
    ref.readCommitted shouldBe 7
  }

  it should "apply a final FIFO command before actual terminal completion" in withSystem { system =>
    val ref = system.spawnCommittedSingle[Int, Int, Int]("successful-terminal", 0,
      (current, delta) => CommittedTransition(current + delta, current + delta))
    val requests = (1 to 200).map(CommittedRequest[Int, Int](_))
    requests.dropRight(1).foreach(request => ref.send(request) shouldBe CommittedAdmission.Accepted)
    ref.sealWithTerminal(requests.last) shouldBe CommittedAdmission.Accepted
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.TerminalProcessed)
    requests.zipWithIndex.foreach { (request, index) =>
      request.receipt.poll shouldBe Some(CommitOutcome.Applied((index + 1) * (index + 2) / 2))
    }
    ref.readCommitted shouldBe 20100
  }

  it should "retain Pending through timed out and interrupted observation before later application and immediate discard" in withSystem { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val ref = system.spawnCommittedSingle[Int, Int, Int]("pending-observation", 0, (current, delta) => {
      entered.countDown()
      release.await()
      CommittedTransition(current + delta, current + delta)
    })
    val active = CommittedRequest[Int, Int](7)
    val queued = CommittedRequest[Int, Int](3)
    try {
      ref.send(active) shouldBe CommittedAdmission.Accepted
      entered.await(10L, TimeUnit.SECONDS) shouldBe true
      active.receipt.hasCompleted(1L) shouldBe Success(false)
      val interruption = new java.util.concurrent.atomic.AtomicReference[Option[Throwable]](None)
      val interruptedFlag = new java.util.concurrent.atomic.AtomicBoolean(false)
      val observer = new Thread(() => {
        Thread.currentThread().interrupt()
        active.receipt.hasCompleted(10000L).failed.foreach(error => interruption.set(Some(error)))
        interruptedFlag.set(Thread.currentThread().isInterrupted)
      })
      observer.start()
      observer.join(10000L)
      observer.isAlive shouldBe false
      interruption.get().exists(_.isInstanceOf[InterruptedException]) shouldBe true
      interruptedFlag.get() shouldBe true
      active.receipt.poll shouldBe None
      ref.send(queued) shouldBe CommittedAdmission.Accepted
      system.shutdown(ShutdownMode.Immediate) shouldBe 1
    } finally release.countDown()
    ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
    active.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
    queued.receipt.poll shouldBe Some(CommitOutcome.Discarded(WorkerCompletion.StoppedBeforeTerminal))
    ref.readCommitted shouldBe 7
  }

  it should "serve complete committed snapshots to concurrent direct readers without enqueueing read work" in withSystem { system =>
    val handled = new java.util.concurrent.atomic.AtomicInteger(0)
    val done = new java.util.concurrent.atomic.AtomicBoolean(false)
    val started = new CountDownLatch(4)
    val failures = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val ref = system.spawnCommittedSingle[Long, (Long, Long), Long]("concurrent-committed-reads", (0L, ~0L),
      (_, value) => { handled.incrementAndGet(); CommittedTransition((value, ~value), value) })
    val readers = (0 until 4).map { _ => new Thread(new Runnable {
      def run(): Unit = {
        started.countDown()
        try {
          while (!done.get()) {
            val complete = ref.readCommitted
            require(complete._2 == ~complete._1, s"torn state $complete")
          }
        } catch { case cause: Throwable => failures.add(cause); () }
      }
    }) }
    readers.foreach(_.start())
    try {
      started.await(10L, TimeUnit.SECONDS) shouldBe true
      val requests = (1L to 2000L).map(CommittedRequest[Long, Long](_))
      requests.dropRight(1).foreach(request => ref.send(request) shouldBe CommittedAdmission.Accepted)
      ref.sealWithTerminal(requests.last) shouldBe CommittedAdmission.Accepted
      requests.zipWithIndex.foreach { (request, index) =>
        request.receipt.hasCompleted(30000L) shouldBe Success(true)
        request.receipt.poll shouldBe Some(CommitOutcome.Applied(index.toLong + 1L))
        ref.readCommitted._1 should be >= (index.toLong + 1L)
      }
      ref.awaitCompletion(30000L) shouldBe Some(WorkerCompletion.TerminalProcessed)
      handled.get() shouldBe 2000
      ref.readCommitted shouldBe ((2000L, ~2000L))
    } finally {
      done.set(true)
      readers.foreach(_.join(10000L))
      readers.foreach(_.isAlive shouldBe false)
    }
    failures.isEmpty shouldBe true
  }

  private def withCommittedCell(behavior: Behavior[CommittedRequest[Int, Int]])(
      body: (ThreadedWorkerCell[CommittedRequest[Int, Int]], CommittedWorkerRef[Int, Int, Int]) => Unit,
  ): Unit = {
    val pool = new ThreadedWorkerPool(64, 1, committedWaits)
    val scheduler = new ThreadedScheduler(committedWaits)
    val spawn = new SpawnFunction {
      def apply[B](name: String, behavior: Behavior[B], capacity: Int, overflowPolicy: OverflowPolicy,
          failureHandler: Throwable => FailureDirective): WorkerRef[B] = WorkerRef.dead[B](name)
    }
    val cell = new ThreadedWorkerCell[CommittedRequest[Int, Int]](("committed-cleanup-bookkeeping", 0), behavior,
      new GrowableMailbox[CommittedRequest[Int, Int]], pool, scheduler, _ => FailureDirective.Stop, spawn,
      initialCommitted = Some(CommittedProgram[Int, Int, Int](4, (current, delta) => CommittedTransition(current + delta, current + delta))))
    try body(cell, cell.committedRef[Int, Int, Int])
    finally {
      cell.stop()
      cell.ref.awaitCompletion(10000L).isDefined shouldBe true
      scheduler.shutdown()
      pool.shutdown()
      scheduler.hasTerminated(10000L) shouldBe true
      pool.hasTerminated(10000L) shouldBe true
    }
  }

  it should "keep cleanup registration distinct from committed payload through stalled then failed setup" in {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val cleaned = new java.util.concurrent.atomic.AtomicInteger(0)
    val cause = new IllegalArgumentException("actual setup failure")
    val cleanupCause = new IllegalStateException("secondary cleanup failure")
    val behavior = Behavior.initialize[CommittedRequest[Int, Int]] { _ =>
      entered.countDown()
      release.await()
      throw cause
    }.receiveScopedStop(() => { cleaned.incrementAndGet(); scala.util.Failure(cleanupCause) })
    withCommittedCell(behavior) { (cell, ref) =>
      val queued = CommittedRequest[Int, Int](7)
      try {
        ref.readCommitted shouldBe 4
        cell.start()
        entered.await(10L, TimeUnit.SECONDS) shouldBe true
        ref.send(queued) shouldBe CommittedAdmission.Accepted
        (0 until 1000).foreach(_ => ref.readCommitted shouldBe 4)
        queued.receipt.poll shouldBe None
      } finally release.countDown()
      val completion = Some(WorkerCompletion.Failed("actual setup failure", Some(cause)))
      ref.awaitCompletion(10000L) shouldBe completion
      queued.receipt.poll shouldBe completion.map(CommitOutcome.Discarded(_))
      ref.readCommitted shouldBe 4
      cleaned.get() shouldBe 1
    }
  }

  it should "retain Applied after a genuine later PostStop cleanup failure" in {
    val cause = new IllegalStateException("actual cleanup failure after publication")
    val behavior = Behavior.same[CommittedRequest[Int, Int]].receiveScopedStop(() => scala.util.Failure(cause))
    withCommittedCell(behavior) { (cell, ref) =>
      val request = CommittedRequest[Int, Int](3)
      cell.start()
      ref.send(request) shouldBe CommittedAdmission.Accepted
      request.receipt.hasCompleted(10000L) shouldBe Success(true)
      request.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
      ref.readCommitted shouldBe 7
      cell.stop()
      ref.awaitCompletion(10000L) shouldBe Some(WorkerCompletion.Failed("actual cleanup failure after publication", Some(cause)))
      request.receipt.poll shouldBe Some(CommitOutcome.Applied(7))
      ref.readCommitted shouldBe 7
    }
  }
}
