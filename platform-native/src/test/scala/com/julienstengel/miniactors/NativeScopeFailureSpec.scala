// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import org.scalatest.funsuite.AnyFunSuite
import scala.util.{Failure, Try}

class NativeScopeFailureSpec extends AnyFunSuite {
  private def reserve(scopes: NativeWorkerSystemScope, word: Long): SystemAddress =
    scopes.reserve(NativePoolConfig.blocking(2), Vector(PreparedMailbox(word, 4096))).toOption.get

  test("original behavior construction failure remains owned through actual system termination") {
    val cause = new LinkageError("real factory failure")
    val actual = new AtomicReference(Option.empty[NativeWorkerSystem])
    val scopes = new NativeWorkerSystemScope(config => Try {
      val system = new NativeWorkerSystem(config, true, _.start())
      actual.set(Some(system))
      system
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = reserve(scopes, address.word)
    assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("factory", 1, 4096),
      () => throw cause) == Left(ScopeFailure.BehaviorFailed(cause)))
    val closed = scopes.close(scope, 2000L)
    assert(closed == ScopeClosure.Closed(ScopeReceipt.SystemTerminated(Vector.empty, Some(ScopeFailure.BehaviorFailed(cause)))))
    assert(actual.get().get.hasTerminated(0L))
    assert(scopes.close(scope, 0L) == closed)
    assert(directory.releaseReservation(address) == Right(address))
  }

  test("partial actual spawn remains owned until its blocked PostStop and physical fence") {
    val cause = new LinkageError("after actual registered worker")
    val stopping = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val scopes = new NativeWorkerSystemScope(config => Try {
      new NativeWorkerSystem(config, true, _.start()) {
        override def spawnSingleWithMailbox[A](name: String, mailbox: Mailbox[A], behavior: Behavior[A],
            failureHandler: Throwable => FailureDirective, adminBurstLimit: Int): WorkerRef[A] = {
          super.spawnSingleWithMailbox(name, mailbox, behavior, failureHandler, adminBurstLimit)
          throw cause
        }
      }
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = reserve(scopes, address.word)
    try {
      assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("partial", 1, 4096),
        () => Behavior.receiveMessage[String](_ => Behavior.same).receiveScopedSignal { case (_, Signal.PostStop) =>
          stopping.countDown()
          assert(release.await(5L, TimeUnit.SECONDS))
          Behavior.same
        }) == Left(ScopeFailure.SpawnFailed(cause)))
      assert(stopping.await(2L, TimeUnit.SECONDS))
      assert(scopes.close(scope, 0L) == ScopeClosure.Pending(Some(ScopeFailure.SpawnFailed(cause))))
      assert(scopes.readOwnedScopes() == Vector(scope), "partial real spawn failure remains in the authoritative inventory")
      assert(directory.releaseReservation(address) == Right(address))
      release.countDown()
      assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(ScopeReceipt.SystemTerminated(
        Vector(WorkerCompletion.StoppedBeforeTerminal), Some(ScopeFailure.SpawnFailed(cause)))))
      assert(scopes.readOwnedScopes() == Vector(scope), "terminal failure receipts remain discoverable after the physical fence")
    } finally {
      release.countDown()
      scopes.close(scope, 2000L)
    }
  }

  test("losing real bind never releases the bound winner or skips the losing worker cleanup") {
    val winner = new NativeWorkerSystem(NativePoolConfig.blocking(1))
    val scopes = new NativeWorkerSystemScope()
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val seen = Collector[String](1)
    val actualWinner = winner.spawnSingle[String]("winner", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String](message => { seen.succeed(message); Behavior.same }))
    assert(directory.bind(address, actualWinner) == Right(address))
    val scope = reserve(scopes, address.word)
    val stopping = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    try {
      assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("loser", 1, 4096),
        () => Behavior.receiveMessage[String](_ => Behavior.same).receiveScopedSignal { case (_, Signal.PostStop) =>
          stopping.countDown()
          assert(release.await(5L, TimeUnit.SECONDS))
          Behavior.same
        }) == Left(ScopeFailure.BindRejected(AddressFailure.AlreadyBound)))
      assert(stopping.await(2L, TimeUnit.SECONDS))
      assert(scopes.close(scope, 0L) == ScopeClosure.Pending(Some(ScopeFailure.BindRejected(AddressFailure.AlreadyBound))))
      assert(directory.releaseReservation(address) == Left(AddressFailure.AlreadyBound))
      assert(directory.sealWithTerminal(address, "actual winner") == SendResult.Enqueued)
      assert(directory.awaitCompletion(address, 2000L) == Right(Some(WorkerCompletion.TerminalProcessed)))
      assert(seen.successes == Seq("actual winner"))
      release.countDown()
      assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(ScopeReceipt.SystemTerminated(
        Vector(WorkerCompletion.StoppedBeforeTerminal), Some(ScopeFailure.BindRejected(AddressFailure.AlreadyBound)))))
    } finally {
      release.countDown()
      scopes.close(scope, 2000L)
      winner.shutdown(ShutdownMode.GracefulDrain)
      assert(winner.hasTerminated(2000L))
    }
  }

  test("second real prewarm failure retains first mailbox and whole acquired system") {
    val cause = new LinkageError("second prewarm failed")
    val prewarms = new AtomicInteger()
    val actual = new AtomicReference(Option.empty[NativeWorkerSystem])
    val scopes = new NativeWorkerSystemScope(config => Try {
      val system = new NativeWorkerSystem(config, true, _.start()) {
        override def createPrewarmedMailbox[A](capacity: Int): Mailbox[A] = {
          if (prewarms.incrementAndGet() == 2) throw cause
          super.createPrewarmedMailbox[A](capacity)
        }
      }
      actual.set(Some(system))
      system
    })
    val directory = new WorkerDirectory[String]
    val a = directory.reserve().toOption.get
    val b = directory.reserve().toOption.get
    val scope = scopes.reserve(NativePoolConfig.blocking(2),
      Vector(PreparedMailbox(a.word, 4096), PreparedMailbox(b.word, 4096))).toOption.get
    assert(scopes.spawnPrepared(scope, directory, a, WorkerConfig("prewarm", 1, 4096),
      () => fail("no factory before all prewarms")) == Left(ScopeFailure.PreparationFailed(cause)))
    assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(
      ScopeReceipt.SystemTerminated(Vector.empty, Some(ScopeFailure.PreparationFailed(cause)))))
    assert(actual.get().get.hasTerminated(0L))
    assert(prewarms.get() == 2)
  }

  test("known threadless failure differs from unexpected uncertain acquisition") {
    val cause = new LinkageError("cold constructor")
    val known = new NativeWorkerSystemScope(_ => Failure(cause))
    val uncertain = new NativeWorkerSystemScope(_ => throw cause)
    Vector(known, uncertain).foreach { scopes =>
      val directory = new WorkerDirectory[String]
      val address = directory.reserve().toOption.get
      val scope = reserve(scopes, address.word)
      val failure = if (scopes eq known) ScopeFailure.AcquisitionFailed(cause) else ScopeFailure.AcquisitionUncertain(cause)
      assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("acquire", 1, 4096),
        () => fail("acquisition failed")) == Left(failure))
      val expected = if (scopes eq known) ScopeClosure.Closed(ScopeReceipt.NotAcquired(Some(failure)))
        else ScopeClosure.Pending(Some(failure))
      assert(scopes.close(scope, 0L) == expected)
      assert(scopes.close(scope, 10L) == expected)
      assert(scopes.readOwnedScopes() == Vector(scope), "both known failure and uncertain acquisition retain the original identity")
      assert(directory.releaseReservation(address) == Right(address))
    }
  }

  test("actual partial startup failure retains identical cause until scheduler and all started pool threads end") {
    val cause = new LinkageError("third actual start")
    val threads = new AtomicReference(Vector.empty[Thread])
    val scopes = new NativeWorkerSystemScope(config => Try {
      new NativeWorkerSystem(config, true, thread => {
        val all = threads.updateAndGet(_ :+ thread)
        thread.start()
        if (all.size == 3) throw cause
      })
    })
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val scope = reserve(scopes, address.word)
    assert(scopes.spawnPrepared(scope, directory, address, WorkerConfig("start", 1, 4096),
      () => fail("startup failed")) == Left(ScopeFailure.StartupFailed(cause)))
    assert(scopes.close(scope, 2000L) == ScopeClosure.Closed(
      ScopeReceipt.SystemTerminated(Vector.empty, Some(ScopeFailure.StartupFailed(cause)))))
    assert(threads.get().size == 3)
    assert(threads.get().forall(!_.isAlive))
  }
}
