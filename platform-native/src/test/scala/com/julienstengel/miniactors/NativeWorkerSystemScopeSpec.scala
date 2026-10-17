// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Try

class NativeWorkerSystemScopeSpec extends AnyFunSuite {
  test("owned scope inventory is cold owner-specific ordered and retains closed identity receipts") {
    val acquired = new AtomicInteger()
    val scopes = new NativeWorkerSystemScope(config => {
      acquired.incrementAndGet()
      Try(new NativeWorkerSystem(config, true, _.start()))
    })
    val other = new NativeWorkerSystemScope()
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val plan = Vector(PreparedMailbox(address.word, 4096))
    assert(scopes.readOwnedScopes().isEmpty)
    val first = scopes.reserve(NativePoolConfig.blocking(1), plan).toOption.get
    val foreign = other.reserve(NativePoolConfig.blocking(1), plan).toOption.get
    val snapshot = scopes.readOwnedScopes()
    val second = scopes.reserve(NativePoolConfig.blocking(1), plan).toOption.get
    assert(snapshot == Vector(first), "a returned inventory is an immutable snapshot")
    assert(scopes.readOwnedScopes() == Vector(first, second))
    assert(other.readOwnedScopes() == Vector(foreign), "a directory cannot report another owner's reservation")
    assert(scopes.reserve(NativePoolConfig.blocking(1), Vector.empty) == Left(ScopeFailure.InvalidPlan))
    assert(scopes.readOwnedScopes() == Vector(first, second), "refused reservation adds no owned identity")
    val closed = ScopeClosure.Closed(ScopeReceipt.NotAcquired(None))
    assert(scopes.readOwnedScopes().map(scopes.close(_, 0L)) == Vector(closed, closed))
    assert(scopes.readOwnedScopes() == Vector(first, second), "terminal receipt identities remain discoverable")
    assert(scopes.close(first, 0L) == closed)
    assert(other.close(first, 0L) == ScopeClosure.Rejected(ScopeFailure.UnknownScope))
    assert(acquired.get() == 0, "neither inventory nor closing a cold reservation acquires a system")
    assert(other.close(foreign, 0L) == closed)
    assert(directory.releaseReservation(address) == Right(address))
  }

  test("close racing late cold acquisition retains it and never starts or publishes it") {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val starts = new AtomicInteger()
    val actual = new AtomicReference(Option.empty[NativeWorkerSystem])
    val scopes = new NativeWorkerSystemScope(config => {
      entered.countDown()
      assert(release.await(5L, TimeUnit.SECONDS))
      val system = new NativeWorkerSystem(config, true, thread => { starts.incrementAndGet(); thread.start() })
      actual.set(Some(system))
      Try(system)
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val second = directory.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2),
      Vector(PreparedMailbox(address.word, 4096), PreparedMailbox(second.word, 4096))).toOption.get
    val result = new AtomicReference(Option.empty[Either[ScopeFailure, WorkerAddress[String]]])
    val producer = new Thread(() => result.set(Some(scopes.spawnPrepared(scope, directory, address,
      WorkerConfig("late", 1, 4096), () => fail("closed acquisition must not enter factory")))))
    producer.start()
    try {
      assert(entered.await(2L, TimeUnit.SECONDS))
      assert(scopes.readOwnedScopes() == Vector(scope), "in-flight acquisition stays discoverable without waiting for its producer")
      assert(actual.get().isEmpty, "inventory does not wait for or cause the blocked acquisition")
      assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("duplicate", 1, 4096),
        () => fail("claimed acquisition must not repeat")) == Left(ScopeFailure.WorkerAlreadyClaimed))
      assert(scopes.spawnPrepared(scope, directory, second, WorkerConfig("preparing", 1, 4096),
        () => fail("all prewarms must precede a second worker")) == Left(ScopeFailure.Preparing))
      val beforeClose = System.nanoTime()
      assert(scopes.close(scope, 20L) == ScopeClosure.Pending(None))
      assert(scopes.readOwnedScopes() == Vector(scope), "pending close cannot hide its still-acquiring scope")
      assert((System.nanoTime() - beforeClose) / 1000000L < 400L)
      Thread.currentThread().interrupt()
      assert(scopes.close(scope, 2000L) == ScopeClosure.Pending(None))
      assert(Thread.currentThread().isInterrupted)
      Thread.interrupted()
      assert(scopes.close(scope, 0L) == ScopeClosure.Pending(None))
      release.countDown()
      assert(NativeWaits.hasThreadTerminated(producer, 2000L))
      assert(result.get().contains(Left(ScopeFailure.ScopeSealed)))
      assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(
        ScopeReceipt.SystemTerminated(Vector.empty, Some(ScopeFailure.ScopeSealed))))
      assert(actual.get().get.hasTerminated(0L))
      assert(scopes.readOwnedScopes() == Vector(scope), "physical termination retains the same terminal receipt identity")
      assert(starts.get() == 0)
      assert(directory.pollCompletion(address) == Left(AddressFailure.Unbound))
      assert(directory.releaseReservation(address) == Right(address))
      assert(directory.releaseReservation(second) == Right(second))
    } finally {
      Thread.interrupted()
      release.countDown()
      NativeWaits.hasThreadTerminated(producer, 2000L)
      scopes.close(scope, 2000L)
    }
  }

  test("close racing an actual admitted behavior factory waits for its worker PostStop without late bind") {
    val entered = new CountDownLatch(1)
    val releaseFactory = new CountDownLatch(1)
    val stopping = new CountDownLatch(1)
    val releaseStop = new CountDownLatch(1)
    val scopes = new NativeWorkerSystemScope()
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2), Vector(PreparedMailbox(address.word, 4096))).toOption.get
    val result = new AtomicReference(Option.empty[Either[ScopeFailure, WorkerAddress[String]]])
    val producer = new Thread(() => result.set(Some(scopes.spawnPrepared(scope, directory, address,
      WorkerConfig("factory-race", 1, 4096), () => {
        entered.countDown()
        assert(releaseFactory.await(5L, TimeUnit.SECONDS))
        Behavior.receiveMessage[String](_ => Behavior.same).receiveScopedSignal { case (_, Signal.PostStop) =>
          stopping.countDown()
          assert(releaseStop.await(5L, TimeUnit.SECONDS))
          Behavior.same
        }
      }))))
    producer.start()
    try {
      assert(entered.await(2L, TimeUnit.SECONDS))
      assert(scopes.close(scope, 0L) == ScopeClosure.Pending(None))
      releaseFactory.countDown()
      assert(NativeWaits.hasThreadTerminated(producer, 2000L))
      assert(result.get().contains(Left(ScopeFailure.ScopeSealed)))
      assert(stopping.await(2L, TimeUnit.SECONDS))
      assert(scopes.readOwnedScopes() == Vector(scope), "an actual worker blocked in PostStop remains discoverable")
      assert(scopes.close(scope, 0L) == ScopeClosure.Pending(Some(ScopeFailure.ScopeSealed)))
      assert(directory.pollCompletion(address) == Left(AddressFailure.Unbound))
      releaseStop.countDown()
      assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(ScopeReceipt.SystemTerminated(
        Vector(WorkerCompletion.StoppedBeforeTerminal), Some(ScopeFailure.ScopeSealed))))
      assert(scopes.readOwnedScopes() == Vector(scope))
    } finally {
      releaseFactory.countDown()
      releaseStop.countDown()
      NativeWaits.hasThreadTerminated(producer, 2000L)
      scopes.close(scope, 2000L)
    }
  }

  test("first actual spawn prewarms both 4096 mailboxes and shares one two-thread pool") {
    val starts = new AtomicReference(Vector.empty[Thread])
    val prewarms = new AtomicReference(Vector.empty[Int])
    val acquisitions = new AtomicInteger()
    val scopes = new NativeWorkerSystemScope(config => Try {
      acquisitions.incrementAndGet()
      new NativeWorkerSystem(config, true, thread => {
        starts.updateAndGet(_ :+ thread)
        thread.start()
      }) {
        override def createPrewarmedMailbox[A](capacity: Int): Mailbox[A] = {
          prewarms.updateAndGet(_ :+ capacity)
          super.createPrewarmedMailbox[A](capacity)
        }
        override def spawnSingleWithMailbox[A](name: String, mailbox: Mailbox[A], behavior: Behavior[A],
            failureHandler: Throwable => FailureDirective, adminBurstLimit: Int): WorkerRef[A] = {
          assert(prewarms.get() == Vector(4096, 4096))
          super.spawnSingleWithMailbox(name, mailbox, behavior, failureHandler, adminBurstLimit)
        }
      }
    })
    val experiment = new WorkerDirectory[String]
    val control = new WorkerDirectory[Int]
    val exp = experiment.reserve().toOption.get
    val ctl = control.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2),
      Vector(PreparedMailbox(exp.word, 4096), PreparedMailbox(ctl.word, 4096))).toOption.get
    val seen = new AtomicInteger()
    try {
      assert(starts.get().isEmpty)
      assert(scopes.spawnPrepared(scope, experiment, exp, WorkerConfig("experiment", 1, 4096),
        () => Behavior.receiveMessage[String](_ => { seen.incrementAndGet(); Behavior.same })) == Right(exp))
      assert(scopes.spawnPrepared(scope, control, ctl, WorkerConfig("control", 1, 4096),
        () => Behavior.receiveMessage[Int](_ => { seen.incrementAndGet(); Behavior.same })) == Right(ctl))
      assert(scopes.spawnPrepared(scope, experiment, exp, WorkerConfig("again", 1, 4096),
        () => fail("duplicate factory must not run")) == Left(ScopeFailure.WorkerAlreadyClaimed))
      assert(experiment.send(exp, "sample") == SendResult.Enqueued)
      assert(control.send(ctl, 42) == SendResult.Enqueued)
      val closed = scopes.close(scope, 2000L)
      assert(closed == ScopeClosure.Closed(ScopeReceipt.SystemTerminated(
        Vector(WorkerCompletion.StoppedBeforeTerminal, WorkerCompletion.StoppedBeforeTerminal), None)))
      assert(scopes.close(scope, 0L) == closed)
      assert(acquisitions.get() == 1)
      assert(starts.get().size == 3)
      assert(starts.get().forall(!_.isAlive))
      assert(seen.get() == 2)
    } finally scopes.close(scope, 2000L)
  }

  test("unused close retains a terminal value and refuses foreign scopes without acquiring") {
    val acquired = new AtomicInteger()
    val scopes = new NativeWorkerSystemScope(config => {
      acquired.incrementAndGet()
      Try(new NativeWorkerSystem(config, true, thread => thread.start()))
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2), Vector(PreparedMailbox(address.word, 4096))).toOption.get
    val closed = ScopeClosure.Closed(ScopeReceipt.NotAcquired(None))
    assert(scopes.close(scope, 0L) == closed)
    assert(scopes.close(scope, 1000L) == closed)
    assert(new NativeWorkerSystemScope().close(scope, 0L) == ScopeClosure.Rejected(ScopeFailure.UnknownScope))
    assert(scopes.close(SystemAddress.fromWord(0L), 0L) == ScopeClosure.Rejected(ScopeFailure.UnknownScope))
    assert(acquired.get() == 0)
    assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("unused", 1, 4096),
      () => Behavior.receiveMessage[String](_ => Behavior.same)) == Left(ScopeFailure.ScopeSealed))
    assert(directory.releaseReservation(address) == Right(address))
  }

  test("scope reservation issues unique positive values across owners without acquiring real resources") {
    val acquired = new AtomicInteger()
    val scopes = new NativeWorkerSystemScope(config => {
      acquired.incrementAndGet()
      Try(new NativeWorkerSystem(config, true, thread => thread.start()))
    })
    val other = new NativeWorkerSystemScope()
    val first = new WorkerDirectory[String].reserve().toOption.get
    val second = new WorkerDirectory[Int].reserve().toOption.get
    val plan = Vector(PreparedMailbox(first.word, 4096), PreparedMailbox(second.word, 4096))
    val words = Vector(scopes.reserve(NativePoolConfig.blocking(2), plan).toOption.get.word,
      other.reserve(NativePoolConfig.blocking(2), plan).toOption.get.word,
      scopes.reserve(NativePoolConfig.blocking(1), Vector(PreparedMailbox(first.word, 1))).toOption.get.word)
    assert(words.forall(_ > 0L))
    assert(words == words.sorted.distinct)
    assert(acquired.get() == 0)
    assert(SystemAddress.fromWord(words.head).word == words.head)
  }
}
