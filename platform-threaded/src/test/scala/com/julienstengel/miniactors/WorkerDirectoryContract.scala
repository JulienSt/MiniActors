// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Success

/** Identical contracts exercise actual JVM and Native workers, never proxy admissions. */
trait WorkerDirectoryContract extends AnyFunSuite {
  protected def createWorkerSystem(): WorkerSystem

  test("unbound release racing actual bind never removes a bound target or manufactures completion") {
    withBlocked { (_, worker, _, _) =>
      (1 to 32).foreach { _ =>
        val directory = new WorkerDirectory[String]
        val address = directory.reserve().toOption.get
        val start = new CountDownLatch(1)
        val bound = new AtomicReference[Either[AddressFailure, WorkerAddress[String]]](Left(AddressFailure.Unbound))
        val released = new AtomicReference[Either[AddressFailure, WorkerAddress[String]]](Left(AddressFailure.Unbound))
        val binder = new Thread(() => { start.await(); bound.set(directory.bind(address, worker)) })
        val releaser = new Thread(() => { start.await(); released.set(directory.releaseReservation(address)) })
        binder.start(); releaser.start(); start.countDown()
        binder.join(2000L); releaser.join(2000L)
        assert(!binder.isAlive && !releaser.isAlive)
        if (bound.get().isRight) {
          assert(released.get() == Left(AddressFailure.AlreadyBound))
          assert(directory.pollCompletion(address) == Right(None))
          assert(directory.bind(address, worker) == Right(address))
        } else {
          assert(bound.get() == Left(AddressFailure.UnknownAddress))
          assert(released.get() == Right(address))
          assert(directory.pollCompletion(address) == Left(AddressFailure.UnknownAddress))
          assert(directory.send(address, "released") == SendResult.RejectedStopped)
        }
        assert(worker.pollCompletion.isEmpty)
      }
    }
  }

  test("real drop-policy admissions are unchanged and full terminal seal never evicts") {
    Vector(OverflowPolicy.DropOldest, OverflowPolicy.DropNewest).foreach { policy =>
      val system = createWorkerSystem()
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val events = Collector[String](3)
      val worker = system.spawnSingle[String](s"directory-policy-$policy", 2, policy,
        Behavior.receiveMessage { message =>
          events.succeed(message)
          if (message == "block") { entered.countDown(); assert(release.await(5L, TimeUnit.SECONDS)) }
          Behavior.same
        })
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      try {
        assert(directory.bind(address, worker) == Right(address))
        assert(worker.send("block") == SendResult.Enqueued)
        assert(entered.await(2L, TimeUnit.SECONDS))
        assert(directory.send(address, "one") == SendResult.Enqueued)
        assert(directory.send(address, "two") == SendResult.Enqueued)
        assert(directory.sealWithTerminal(address, "never-admitted") == SendResult.RejectedFull)
        assert(directory.send(address, "three") == SendResult.DroppedByPolicy)
        assert(worker.send("four") == SendResult.DroppedByPolicy)
        release.countDown()
        assert(events.hasCompleted(2000L) == Success(true))
        val expected = if (policy == OverflowPolicy.DropOldest) Vector("block", "three", "four")
          else Vector("block", "one", "four")
        assert(events.successes.toVector == expected)
        assert(directory.sealWithTerminal(address, "terminal") == SendResult.Enqueued)
        assert(directory.awaitCompletion(address, 2000L) == Right(Some(WorkerCompletion.TerminalProcessed)))
      } finally {
        release.countDown()
        system.shutdown(ShutdownMode.GracefulDrain)
        assert(system.hasTerminated(2000L))
      }
    }
  }

  test("concurrent final word allocation issues Long MaxValue once then remains exhausted") {
    val sequence = new WorkerAddressSequence(Long.MaxValue - 1L)
    val start = new CountDownLatch(1)
    val last = new AtomicInteger()
    val exhausted = new AtomicInteger()
    val threads = Vector.fill(16)(new Thread(() => {
      start.await()
      sequence.next() match {
        case Right(Long.MaxValue) => last.incrementAndGet()
        case Left(AddressFailure.Exhausted) => exhausted.incrementAndGet()
        case _ => ()
      }
      ()
    }))
    threads.foreach(_.start()); start.countDown()
    threads.foreach(_.join(2000L))
    assert(threads.forall(!_.isAlive))
    assert(last.get() == 1)
    assert(exhausted.get() == 15)
    assert(sequence.next() == Left(AddressFailure.Exhausted))
  }

  test("concurrent bind chooses one actual target permanently and leaves the losing acquisition owned") {
    val system = createWorkerSystem()
    try {
      (1 to 32).foreach { iteration =>
        val firstEvents = Collector[String](1)
        val secondEvents = Collector[String](1)
        def acquire(name: String, events: Collector[String]): WorkerRef[String] =
          system.spawnSingle[String](name, 4, OverflowPolicy.RejectNew,
            Behavior.receiveMessage { message => events.succeed(message); Behavior.same })
        val first = acquire(s"bind-first-$iteration", firstEvents)
        val second = acquire(s"bind-second-$iteration", secondEvents)
        val directory = new WorkerDirectory[String]
        val address = directory.reserve().toOption.get
        val start = new CountDownLatch(1)
        val firstResult = new AtomicReference[Either[AddressFailure, WorkerAddress[String]]](Left(AddressFailure.Unbound))
        val secondResult = new AtomicReference[Either[AddressFailure, WorkerAddress[String]]](Left(AddressFailure.Unbound))
        val one = new Thread(() => { start.await(); firstResult.set(directory.bind(address, first)) })
        val two = new Thread(() => { start.await(); secondResult.set(directory.bind(address, second)) })
        one.start(); two.start(); start.countDown()
        one.join(2000L); two.join(2000L)
        assert(!one.isAlive && !two.isAlive)
        assert(Set(firstResult.get(), secondResult.get()) == Set(Right(address), Left(AddressFailure.AlreadyBound)))
        val (winner, loser, winnerEvents, loserEvents) =
          if (firstResult.get().isRight) (first, second, firstEvents, secondEvents)
          else (second, first, secondEvents, firstEvents)
        assert(directory.bind(address, winner) == Right(address))
        assert(directory.bind(address, loser) == Left(AddressFailure.AlreadyBound))
        assert(directory.send(address, "routed") == SendResult.Enqueued)
        assert(winnerEvents.hasCompleted(2000L) == Success(true))
        assert(winnerEvents.successes == Seq("routed"))
        assert(loserEvents.successes.isEmpty)
        assert(loser.send("owner-keeps-loser") == SendResult.Enqueued)
        assert(loserEvents.hasCompleted(2000L) == Success(true))
        assert(loser.pollCompletion.isEmpty)
      }
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("reservation seal races bind atomically without disposing actual acquired workers") {
    val system = createWorkerSystem()
    try {
      (1 to 32).foreach { iteration =>
        val worker = system.spawnSingle[String](s"seal-race-$iteration", 2, OverflowPolicy.RejectNew,
          Behavior.receiveMessage(_ => Behavior.same))
        val directory = new WorkerDirectory[String]
        val address = directory.reserve().toOption.get
        val start = new CountDownLatch(1)
        val result = new AtomicReference[Either[AddressFailure, WorkerAddress[String]]](Left(AddressFailure.Unbound))
        val blockedCount = new AtomicInteger(-1)
        val binding = new Thread(() => { start.await(); result.set(directory.bind(address, worker)) })
        val sealing = new Thread(() => { start.await(); blockedCount.set(directory.sealReservationAdmission()) })
        binding.start(); sealing.start(); start.countDown()
        binding.join(2000L); sealing.join(2000L)
        assert(!binding.isAlive && !sealing.isAlive)
        if (result.get().isRight) {
          assert(blockedCount.get() == 0)
          assert(directory.send(address, "bound") == SendResult.Enqueued)
        } else {
          assert(result.get() == Left(AddressFailure.ReservationsSealed))
          assert(blockedCount.get() == 1)
          assert(directory.send(address, "unbound") == SendResult.RejectedStopped)
        }
        assert(directory.reserve() == Left(AddressFailure.ReservationsSealed))
        assert(worker.sendAdmin("still-owned") == SendResult.Enqueued)
        assert(worker.pollCompletion.isEmpty)
      }
    } finally {
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("retirement racing stale sends never redirects an old word to a newly reserved worker") {
    withBlocked { (system, worker, release, _) =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      assert(directory.bind(address, worker) == Right(address))
      assert(directory.sealWithTerminal(address, "terminal") == SendResult.Enqueued)
      release.countDown()
      assert(directory.awaitCompletion(address, 2000L) == Right(Some(WorkerCompletion.TerminalProcessed)))
      val unexpected = Collector[String](1)
      val next = system.spawnSingle[String]("new-directory-target", 2, OverflowPolicy.RejectNew,
        Behavior.receiveMessage { message => unexpected.succeed(message); Behavior.same })
      val newAddress = directory.reserve().toOption.get
      assert(newAddress.word > address.word)
      assert(directory.bind(newAddress, next) == Right(newAddress))
      val rejected = new AtomicInteger()
      val sender = new Thread(() => (1 to 10000).foreach { _ =>
        if (directory.send(address, "stale") == SendResult.RejectedStopped) rejected.incrementAndGet()
      })
      sender.start()
      assert(directory.retire(address) == RetirementOutcome.Retired(WorkerCompletion.TerminalProcessed))
      sender.join(2000L)
      assert(!sender.isAlive)
      assert(rejected.get() == 10000)
      assert(unexpected.successes.isEmpty)
      assert(directory.send(newAddress, "new") == SendResult.Enqueued)
      assert(unexpected.hasCompleted(2000L) == Success(true))
      assert(unexpected.successes == Seq("new"))
    }
  }

  test("foreign forged unbound and stale words never acquire routing authority") {
    withBlocked { (_, worker, _, _) =>
      val directory = new WorkerDirectory[String]
      val own = directory.reserve().toOption.get
      val foreign = new WorkerDirectory[String].reserve().toOption.get
      Vector(foreign, WorkerAddress.fromWord[String](0L), WorkerAddress.fromWord[String](-1L),
        WorkerAddress.fromWord[String](Long.MaxValue)).foreach { address =>
        assert(directory.bind(address, worker) == Left(AddressFailure.UnknownAddress))
        assert(directory.send(address, "invalid") == SendResult.RejectedStopped)
        assert(directory.sendAdmin(address, "invalid") == SendResult.RejectedStopped)
        assert(directory.sealWithTerminal(address, "invalid") == SendResult.RejectedStopped)
        assert(directory.pollCompletion(address) == Left(AddressFailure.UnknownAddress))
        assert(directory.awaitCompletion(address, 2000L) == Left(AddressFailure.UnknownAddress))
        assert(directory.retire(address) == RetirementOutcome.Rejected(AddressFailure.UnknownAddress))
      }
      assert(directory.send(own, "unbound") == SendResult.RejectedStopped)
      assert(directory.sendAdmin(own, "unbound") == SendResult.RejectedStopped)
      assert(directory.sealWithTerminal(own, "unbound") == SendResult.RejectedStopped)
      assert(directory.awaitCompletion(own, 0L) == Left(AddressFailure.Unbound))
      assert(worker.pollCompletion.isEmpty)
    }
  }

  test("actual failure cause survives PostStop fence and retirement without claiming system termination") {
    val system = createWorkerSystem()
    val primary = new LinkageError("original directory failure")
    val secondary = new IllegalStateException("secondary PostStop failure")
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val stopped = new AtomicInteger()
    val worker = system.spawnSingle[String]("directory-failure", 2, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](_ => Behavior.failed(primary))
        .receiveSignal { case (_, Signal.PostStop) =>
          entered.countDown()
          assert(release.await(5L, TimeUnit.SECONDS))
          throw secondary
        }.receiveSignal { case (_, Signal.PostStop) => stopped.incrementAndGet(); Behavior.same },
      _ => fail("terminal failure must not invoke supervision"))
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    try {
      assert(directory.bind(address, worker) == Right(address))
      assert(directory.sealWithTerminal(address, "fail") == SendResult.Enqueued)
      assert(entered.await(2L, TimeUnit.SECONDS))
      assert(directory.pollCompletion(address) == Right(None))
      assert(directory.retire(address) == RetirementOutcome.Pending)
      assert(!system.hasTerminated(0L))
      release.countDown()
      val receipt = directory.awaitCompletion(address, 2000L).toOption.flatten.get
      receipt match {
        case WorkerCompletion.Failed(reason, Some(cause)) =>
          assert(reason == "original directory failure")
          assert(cause eq primary)
        case other => fail(s"actual failure was lost: $other")
      }
      assert(stopped.get() == 1)
      assert(directory.pollCompletion(address) == Right(worker.pollCompletion))
      assert(directory.retire(address) == RetirementOutcome.Retired(receipt))
      assert(!system.hasTerminated(0L))
    } finally {
      release.countDown()
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }

  test("interrupted addressed completion wait preserves flag and retains actual pending resources") {
    withBlocked { (system, worker, _, _) =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      assert(directory.bind(address, worker) == Right(address))
      val entered = new CountDownLatch(1)
      val result = new AtomicReference[Either[AddressFailure, Option[WorkerCompletion]]](Left(AddressFailure.Unbound))
      val interrupted = new AtomicBoolean()
      val waiter = new Thread(() => {
        entered.countDown()
        result.set(directory.awaitCompletion(address, 2000L))
        interrupted.set(Thread.currentThread().isInterrupted)
      })
      waiter.start()
      try {
        assert(entered.await(2L, TimeUnit.SECONDS))
        waiter.interrupt()
        waiter.join(2000L)
        assert(!waiter.isAlive)
        assert(result.get() == Right(None))
        assert(interrupted.get())
        assert(directory.retire(address) == RetirementOutcome.Pending)
        assert(directory.send(address, "still-bound") == SendResult.Enqueued)
        assert(!system.isShutdown)
      } finally {
        waiter.interrupt()
        waiter.join(2000L)
      }
    }
  }

  test("retirement retains pending actual target and removes it only after genuine completion") {
    withBlocked { (system, worker, release, events) =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      assert(directory.pollCompletion(address) == Left(AddressFailure.Unbound))
      assert(directory.retire(address) == RetirementOutcome.Rejected(AddressFailure.Unbound))
      assert(directory.bind(address, worker) == Right(address))
      assert(directory.pollCompletion(address) == Right(None))
      assert(directory.awaitCompletion(address, 1L) == Right(None))
      assert(directory.retire(address) == RetirementOutcome.Pending)
      assert(directory.sealWithTerminal(address, "terminal") == SendResult.Enqueued)
      assert(directory.retire(address) == RetirementOutcome.Pending)
      release.countDown()
      val completion = directory.awaitCompletion(address, 2000L)
      assert(completion == Right(Some(WorkerCompletion.TerminalProcessed)))
      assert(events.successes.toVector == Vector("block", "terminal"))
      assert(!system.hasTerminated(0L))
      assert(directory.retire(address) == RetirementOutcome.Retired(WorkerCompletion.TerminalProcessed))
      assert(directory.send(address, "stale") == SendResult.RejectedStopped)
      assert(directory.pollCompletion(address) == Left(AddressFailure.UnknownAddress))
      assert(directory.bind(address, worker) == Left(AddressFailure.UnknownAddress))
      assert(directory.retire(address) == RetirementOutcome.Rejected(AddressFailure.UnknownAddress))
      assert(directory.reserve().toOption.get.word > address.word)
    }
  }

  test("sealing reservations rejects late bind without claiming acquired worker or system cleanup") {
    withBlocked { (system, worker, _, _) =>
      val directory = new WorkerDirectory[String]
      val bound = directory.reserve().toOption.get
      val pending = directory.reserve().toOption.get
      assert(directory.bind(bound, worker) == Right(bound))
      val acquired = system.spawnSingle[String]("late-acquired", 2, OverflowPolicy.RejectNew,
        Behavior.receiveMessage(_ => Behavior.same))
      assert(directory.sealReservationAdmission() == 1)
      assert(directory.sealReservationAdmission() == 0)
      assert(directory.reserve() == Left(AddressFailure.ReservationsSealed))
      assert(directory.bind(pending, acquired) == Left(AddressFailure.ReservationsSealed))
      assert(directory.bind(bound, worker) == Right(bound))
      assert(directory.bind(bound, acquired) == Left(AddressFailure.AlreadyBound))
      assert(directory.send(pending, "late") == SendResult.RejectedStopped)
      assert(acquired.send("owner-still-responsible") == SendResult.Enqueued)
      assert(acquired.pollCompletion.isEmpty)
      assert(directory.send(bound, "existing") == SendResult.Enqueued)
      assert(!system.isShutdown)
      assert(!system.hasTerminated(0L))
    }
  }

  test("terminal admission preserves full mailbox and closes actual data admin replacement admission only on success") {
    withBlocked { (system, worker, release, events) =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      assert(directory.bind(address, worker) == Right(address))
      assert(directory.send(address, "one") == SendResult.Enqueued)
      assert(directory.send(address, "two") == SendResult.Enqueued)
      assert(directory.sealWithTerminal(address, "not-admitted") == SendResult.RejectedFull)
      assert(worker.pollCompletion.isEmpty)
      assert(directory.sendAdmin(address, "admin") == SendResult.Enqueued)
      release.countDown()
      assert(events.hasCompleted(2000L) == Success(true))
      assert(directory.sealWithTerminal(address, "terminal") == SendResult.Enqueued)
      assert(directory.send(address, "closed") == SendResult.RejectedStopped)
      assert(directory.sendAdmin(address, "closed-admin") == SendResult.RejectedStopped)
      assert(system.replaceBehavior(worker, Behavior.receiveMessage[String](_ => Behavior.same)) == 0)
      assert(worker.awaitCompletion(2000L).contains(WorkerCompletion.TerminalProcessed))
      // `events` holds its four expected replies; the terminal message's processing is the TerminalProcessed completion.
      assert(events.successes.toVector == Vector("block", "admin", "one", "two"))
      assert(!system.hasTerminated(0L))
    }
  }

  test("bound address forwards exact real full admission without a second mailbox") {
    withBlocked { (system, worker, _, _) =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      assert(directory.send(address, "unbound") == SendResult.RejectedStopped)
      assert(directory.bind(address, worker) == Right(address))
      assert(directory.send(address, "one") == SendResult.Enqueued)
      assert(worker.send("two") == SendResult.Enqueued)
      assert(directory.send(address, "full") == SendResult.RejectedFull)
      assert(worker.send("also-full") == SendResult.RejectedFull)
      assert(!system.isShutdown)
    }
  }

  protected def withBlocked(run: (WorkerSystem, WorkerRef[String], CountDownLatch, Collector[String]) => Unit): Unit = {
    val system = createWorkerSystem()
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val events = Collector[String](4)
    val worker = system.spawnSingle[String]("directory-target", 2, OverflowPolicy.RejectNew,
      Behavior.receiveMessage { message =>
        events.succeed(message)
        if (message == "block") {
          entered.countDown()
          assert(release.await(5L, TimeUnit.SECONDS))
        }
        Behavior.same
      })
    try {
      assert(worker.send("block") == SendResult.Enqueued)
      assert(entered.await(2L, TimeUnit.SECONDS))
      run(system, worker, release, events)
    } finally {
      release.countDown()
      system.shutdown(ShutdownMode.GracefulDrain)
      assert(system.hasTerminated(2000L))
    }
  }
}
