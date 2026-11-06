// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.{CountDownLatch, TimeUnit}
import org.scalatest.funsuite.AnyFunSuite
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

/** Every request admitted through `ReplyRef.request` settles, even when its worker fails or stops before answering. */
abstract class RequestSettlementContract extends AnyFunSuite {
  protected def createSystem(): WorkerSystem
  protected def settlementWaits: ThreadedWaits

  private final case class Ask(n: Int, reply: ReplyRef[Int])

  private def withSystem(run: WorkerSystem => Unit): Unit = {
    val system = createSystem()
    try run(system)
    finally {
      system.shutdown(ShutdownMode.Immediate)
      assert(system.hasTerminated(5000L))
    }
  }

  private def ask(send: Ask => SendResult)(n: Int): Future[Try[Int]] = ReplyRef.request[Int](reply => Try(send(Ask(n, reply))))

  /** Bounded only so a regression fails the test instead of hanging the suite. */
  private def settled(response: Future[Try[Int]]): Try[Int] =
    Try(Await.result(response, 10.seconds)).fold(timeout => fail(s"admitted request never settled: $timeout"), identity)

  private def causedBy(result: Try[Int], cause: Throwable): Boolean = result match {
    case Failure(failure) => Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).exists(_ eq cause)
    case Success(_) => false
  }

  /** First message blocks until the test queued more requests, then runs `onFirst`; later ones answer their number. */
  private def gated(onFirst: Ask => Behavior[Ask]): (Behavior[Ask], CountDownLatch, CountDownLatch) = {
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val behavior = Behavior.receiveMessage[Ask] { message =>
      if (message.n == 1) {
        entered.countDown()
        assert(release.await(5, TimeUnit.SECONDS))
        onFirst(message)
      } else {
        message.reply.succeed(message.n)
        Behavior.same
      }
    }
    (behavior, entered, release)
  }

  test("Stop supervision fails the throwing request with its cause and every queued request") {
    withSystem { system =>
      val cause = new IllegalStateException("handler refused the request")
      val (behavior, entered, release) = gated(_ => throw cause)
      val worker = system.spawnSingle("stop-settles", 8, OverflowPolicy.RejectNew, behavior, _ => FailureDirective.Stop)
      try {
        val first = ask(worker.send)(1)
        assert(entered.await(5, TimeUnit.SECONDS))
        val queued = ask(worker.send)(2)
        val admin = ask(worker.sendAdmin)(3)
        release.countDown()
        val failed = settled(first)
        assert(failed.failed.toOption.exists(_ eq cause), s"throwing request lost its original cause: $failed")
        assert(causedBy(settled(queued), cause))
        assert(causedBy(settled(admin), cause))
      } finally release.countDown()
    }
  }

  test("Restart supervision fails only the throwing request and keeps answering") {
    withSystem { system =>
      val cause = new IllegalArgumentException("restartable failure")
      val (behavior, entered, release) = gated(_ => throw cause)
      val worker = system.spawnSingle("restart-settles", 8, OverflowPolicy.RejectNew, behavior, _ => FailureDirective.Restart)
      try {
        val first = ask(worker.send)(1)
        assert(entered.await(5, TimeUnit.SECONDS))
        val queued = ask(worker.send)(2)
        release.countDown()
        assert(settled(first).failed.toOption.exists(_ eq cause))
        assert(settled(queued) == Success(2))
        assert(settled(ask(worker.send)(4)) == Success(4))
      } finally release.countDown()
    }
  }

  test("a worker that stops itself fails the requests still queued behind it") {
    withSystem { system =>
      val (behavior, entered, release) = gated { message => message.reply.succeed(1); Behavior.stopped }
      val worker = system.spawnSingle("self-stop-settles", 8, OverflowPolicy.RejectNew, behavior)
      try {
        val first = ask(worker.send)(1)
        assert(entered.await(5, TimeUnit.SECONDS))
        val queued = ask(worker.send)(2)
        release.countDown()
        assert(settled(queued).isFailure)
        assert(settled(first) == Success(1))
        assert(worker.awaitCompletion(5000L).contains(WorkerCompletion.StoppedBeforeTerminal))
      } finally release.countDown()
    }
  }

  test("an unhandled request fails instead of waiting for a reply") {
    withSystem { system =>
      val worker = system.spawnSingle("unhandled-settles", 8, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Ask](_ => Behavior.unhandled))
      assert(settled(ask(worker.send)(1)).isFailure)
    }
  }

  test("a fatal handler failure still propagates but first settles the throwing and queued requests") {
    val pool = new ThreadedWorkerPool(64, 1, settlementWaits, startImmediately = false)
    val scheduler = new ThreadedScheduler(settlementWaits, startImmediately = false)
    val fatal = new VirtualMachineError("owned VM error sentinel") {}
    val spawn = new SpawnFunction {
      def apply[B](name: String, behavior: Behavior[B], capacity: Int, overflowPolicy: OverflowPolicy,
          failureHandler: Throwable => FailureDirective): WorkerRef[B] = WorkerRef.dead[B](name)
    }
    val cell = new ThreadedWorkerCell[Ask](("fatal-settles", 0),
      Behavior.receiveMessage[Ask](message => if (message.n == 1) throw fatal else { message.reply.succeed(message.n); Behavior.same }),
      new GrowableMailbox[Ask], pool, scheduler, _ => FailureDirective.Restart, spawn)
    try {
      val first = ask(cell.ref.send)(1)
      val queued = ask(cell.ref.send)(2)
      // Drive the Runnable boundary on this owned test thread; no pool thread or VM is terminated.
      assert(intercept[Throwable](cell.run()) eq fatal)
      assert(causedBy(settled(first), fatal))
      assert(causedBy(settled(queued), fatal))
      assert(cell.ref.pollCompletion.contains(WorkerCompletion.Failed(fatal.getMessage, Some(fatal))))
      assert(settled(ask(cell.ref.send)(3)).isFailure)
    } finally {
      cell.stop()
      pool.shutdown()
      scheduler.shutdown()
    }
  }
}
