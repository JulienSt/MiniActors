// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicReference
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Try

class NativeScopeLifecycleSpec extends AnyFunSuite {
  test("main and reader scopes preserve two schedulers and three actual pool threads with exact bounded admissions") {
    val threads = new AtomicReference(Vector.empty[Thread])
    val scopes = new NativeWorkerSystemScope(config => Try(new NativeWorkerSystem(config, true, thread => {
      threads.updateAndGet(_ :+ thread)
      thread.start()
    })))
    val experiment = new WorkerDirectory[Int]
    val control = new WorkerDirectory[String]
    val reader = new WorkerDirectory[Int]
    val exp = experiment.reserve().toOption.get
    val ctl = control.reserve().toOption.get
    val read = reader.reserve().toOption.get
    val mainScope = scopes.reserve(NativePoolConfig.blocking(2),
      Vector(PreparedMailbox(exp.word, 4096), PreparedMailbox(ctl.word, 4096))).toOption.get
    val readerScope = scopes.reserve(NativePoolConfig.blocking(1), Vector(PreparedMailbox(read.word, 1))).toOption.get
    val entered = new CountDownLatch(2)
    val release = new CountDownLatch(1)
    val controlSeen = Collector[String](1)
    def blocked: Behavior[Int] = Behavior.receiveMessage[Int] { _ =>
      entered.countDown()
      assert(release.await(5L, TimeUnit.SECONDS))
      Behavior.same
    }
    try {
      assert(scopes.spawnPrepared(mainScope, experiment, exp, WorkerConfig("exp", 1, 4096), () => blocked) == Right(exp))
      assert(scopes.spawnPrepared(mainScope, control, ctl, WorkerConfig("ctl", 1, 4096),
        () => Behavior.receiveMessage[String](message => { controlSeen.succeed(message); Behavior.same })) == Right(ctl))
      assert(scopes.spawnPrepared(readerScope, reader, read, WorkerConfig("reader", 1, 1), () => blocked) == Right(read))
      assert(experiment.send(exp, -1) == SendResult.Enqueued)
      assert(reader.send(read, -1) == SendResult.Enqueued)
      assert(entered.await(2L, TimeUnit.SECONDS))
      (0 until 4096).foreach(index => assert(experiment.send(exp, index) == SendResult.Enqueued))
      assert(experiment.send(exp, 4096) == SendResult.RejectedFull)
      assert(experiment.sealWithTerminal(exp, 4097) == SendResult.RejectedFull)
      assert(reader.send(read, 1) == SendResult.Enqueued)
      // The unchanged Vyukov mailbox documents a two-slot physical minimum.
      // The scope still requests the original reader capacity of one.
      assert(reader.send(read, 2) == SendResult.Enqueued)
      assert(reader.send(read, 3) == SendResult.RejectedFull)
      assert(control.sealWithTerminal(ctl, "progress") == SendResult.Enqueued)
      assert(control.awaitCompletion(ctl, 2000L) == Right(Some(WorkerCompletion.TerminalProcessed)))
      assert(controlSeen.successes == Seq("progress"))
      assert(scopes.close(readerScope, 0L) == ScopeClosure.Pending(None))
      assert(scopes.close(mainScope, 0L) == ScopeClosure.Pending(None))
      assert(threads.get().size == 5)
      assert(threads.get().count(_.getName == "miniactors-scheduler") == 2)
      release.countDown()
      assert(scopes.close(mainScope, 2000L).isInstanceOf[ScopeClosure.Closed])
      assert(scopes.close(readerScope, 2000L).isInstanceOf[ScopeClosure.Closed])
      assert(threads.get().forall(!_.isAlive))
    } finally {
      release.countDown()
      scopes.close(mainScope, 2000L)
      scopes.close(readerScope, 2000L)
    }
  }

  test("actual failed worker and directory retirement cannot stand in for the blocked physical scheduler fence") {
    val actual = new AtomicReference(Option.empty[NativeWorkerSystem])
    val scopes = new NativeWorkerSystemScope(config => Try {
      val system = new NativeWorkerSystem(config, true, _.start())
      actual.set(Some(system))
      system
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2), Vector(PreparedMailbox(address.word, 4096))).toOption.get
    val cause = new LinkageError("actual failed datum")
    val timerEntered = new CountDownLatch(1)
    val releaseTimer = new CountDownLatch(1)
    try {
      assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("failed", 1, 4096),
        () => Behavior.receiveMessage[String](_ => Behavior.failed(cause))) == Right(address))
      val blocker = new WorkerRef[String] {
        def name: String = "actual-timer-boundary"
        def send(message: String): SendResult = {
          timerEntered.countDown()
          assert(releaseTimer.await(5L, TimeUnit.SECONDS))
          SendResult.RejectedStopped
        }
        def sendAdmin(message: String): SendResult = send(message)
      }
      actual.get().get.scheduler.schedule(0L, blocker, "hold timer")
      assert(timerEntered.await(2L, TimeUnit.SECONDS))
      assert(directory.sealWithTerminal(address, "fail") == SendResult.Enqueued)
      val completion = directory.awaitCompletion(address, 2000L).toOption.flatten.get
      completion match {
        case WorkerCompletion.Failed(_, Some(original)) => assert(original eq cause)
        case other => fail(s"lost actual failure: $other")
      }
      assert(directory.retire(address) == RetirementOutcome.Retired(completion))
      val started = System.nanoTime()
      assert(scopes.close(scope, 30L) == ScopeClosure.Pending(None))
      assert((System.nanoTime() - started) / 1000000L < 400L)
      Thread.currentThread().interrupt()
      assert(scopes.close(scope, 2000L) == ScopeClosure.Pending(None))
      assert(Thread.currentThread().isInterrupted)
      Thread.interrupted()
      releaseTimer.countDown()
      val closed = ScopeClosure.Closed(ScopeReceipt.SystemTerminated(Vector(completion), None))
      assert(scopes.close(scope, 2000L) == closed)
      assert(scopes.close(scope, Long.MaxValue) == closed)
      assert(actual.get().get.hasTerminated(0L))
    } finally {
      Thread.interrupted()
      releaseTimer.countDown()
      scopes.close(scope, 2000L)
    }
  }

  test("scope words saturate without wrap and invalid plans or worker configuration acquire nothing") {
    val scopes = new NativeWorkerSystemScope(_ => fail("invalid requests cannot acquire"),
      new WorkerAddressSequence(Long.MaxValue - 1L))
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val config = NativePoolConfig.blocking(2)
    assert(scopes.reserve(config, Vector.empty) == Left(ScopeFailure.InvalidPlan))
    assert(scopes.reserve(config, Vector(PreparedMailbox(0L, 4096))) == Left(ScopeFailure.InvalidPlan))
    assert(scopes.reserve(config, Vector(PreparedMailbox(address.word, 0))) == Left(ScopeFailure.InvalidPlan))
    assert(scopes.reserve(config, Vector.fill(2)(PreparedMailbox(address.word, 4096))) == Left(ScopeFailure.InvalidPlan))
    val scope = scopes.reserve(config, Vector(PreparedMailbox(address.word, 4096))).toOption.get
    assert(scope.word == Long.MaxValue)
    assert(scopes.reserve(config, Vector(PreparedMailbox(address.word, 4096))) == Left(ScopeFailure.Exhausted))
    assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("wrong", 1, 1),
      () => fail("wrong configuration")) == Left(ScopeFailure.ConfigurationMismatch))
    assert(scopes.spawnPrepared(scope, directory, WorkerAddress.fromWord[String](address.word + 1),
      WorkerConfig("unknown", 1, 4096), () => fail("unplanned")) == Left(ScopeFailure.UnplannedWorker))
    assert(scopes.close(scope, 0L) == ScopeClosure.Closed(ScopeReceipt.NotAcquired(None)))
  }
}
