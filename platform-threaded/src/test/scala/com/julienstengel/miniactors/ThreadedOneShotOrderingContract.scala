// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.funsuite.AnyFunSuite
import scala.util.Success

/** Gate actual timer delivery until a real worker consumed it, making retirement ordering deterministic. */
trait ThreadedOneShotOrderingContract extends AnyFunSuite {
  protected def timerWaits: ThreadedWaits

  for (admin <- Vector(false, true)) {
    test(s"one-shot ${if (admin) "admin" else "ordinary"} delivery retires its exact key before worker consumption and re-arm") {
      val scheduler = new ThreadedScheduler(timerWaits, startImmediately = false)
      val system = new ThreadedWorkerSystem[Int, ThreadedWorkerPool](1,
        count => new ThreadedWorkerPool(64, count, timerWaits), scheduler)
      val consumed = Collector[Boolean](1)
      val delivered = Collector[Int](2)
      val key = TimerKey("one-shot-consumption")
      def arm(message: Int): Cancellable =
        if (admin) timers.startSingleAdminTimer(key, message, 0L) else timers.startSingleTimer(key, message, 0L)
      lazy val worker: WorkerRef[Int] = system.spawnSingle[Int]("one-shot-consumer", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage { message =>
          if (message == 1) {
            val active = timers.isTimerActive(key)
            if (!active) { val _ = arm(2) }
            val _ = consumed.succeed(active)
          }
          delivered.succeed(message) match {
            case SendResult.Enqueued => Behavior.same
            case refused => Behavior.failed(s"actual timer observation refused: $refused")
          }
        })
      lazy val target: WorkerRef[Int] = new WorkerRef[Int] {
        def name: String = worker.name
        def send(message: Int): SendResult = forward(message, worker.send(message))
        def sendAdmin(message: Int): SendResult = forward(message, worker.sendAdmin(message))
        private def forward(message: Int, admission: SendResult): SendResult = {
          // Real admission occurs first. Holding only this delivery callback lets the worker finish/re-arm
          // while the original producer has not returned; no fabricated scheduler or state is injected.
          if (message == 1 && admission == SendResult.Enqueued) {
            consumed.hasCompleted(2000L) match {
              case Success(true) => ()
              case other => delivered.fail(new IllegalStateException(s"actual worker consumption did not complete: $other"))
            }
          }
          admission
        }
      }
      lazy val timers = new ThreadedTimerScheduler[Int](scheduler, target)
      try {
        val _ = worker
        val _2 = arm(1)
        // Start only after the real original key/handle registration is fully installed.
        assert(scheduler.start() == 1)
        val firstCompleted = consumed.hasCompleted(2000L)
        assert(firstCompleted == Success(true))
        assert(consumed.successes == Seq(false), "a delivered one-shot must already be inactive at the real worker")
        val bothCompleted = delivered.hasCompleted(2000L)
        assert(bothCompleted == Success(true), "the consumed callback must be able to re-arm its same key")
        assert(delivered.replies == Seq(Right(1), Right(2)))
        assert(!timers.isTimerActive(key), "both exact one-shot registrations were consumed")
      } finally {
        system.shutdown(ShutdownMode.Immediate)
        val terminated = system.hasTerminated(2000L)
        assert(terminated, "the actual worker and timer threads must physically terminate")
      }
    }
  }

  for (admin <- Vector(false, true)) {
    test(s"one-shot ${if (admin) "admin" else "ordinary"} arming publishes its exact handle before a paused replacement can fire") {
      val cancellationEntered = Collector[Int](1)
      val releaseCancellation = Collector[Unit](1)
      val firstHandle = new java.util.concurrent.atomic.AtomicBoolean(true)
      val scheduler = new ThreadedScheduler(timerWaits, startImmediately = false) {
        override private[miniactors] def scheduleOnce(delayMs: Long, prepareTask: Cancellable => (() => Unit)): Cancellable =
          super.scheduleOnce(delayMs, actual => {
            val observed = if (firstHandle.compareAndSet(true, false)) new Cancellable {
              def cancel(): Int = {
                val cancelled = actual.cancel()
                val _ = cancellationEntered.succeed(cancelled)
                releaseCancellation.hasCompleted(2000L) match {
                  case Success(true) => cancelled
                  case other => throw new IllegalStateException(s"actual predecessor cancellation was not released: $other")
                }
              }
            } else actual
            prepareTask(observed)
          })
      }
      val system = new ThreadedWorkerSystem[Int, ThreadedWorkerPool](1,
        count => new ThreadedWorkerPool(64, count, timerWaits), scheduler)
      val delivered = Collector[String](1)
      val armReturned = Collector[Cancellable](1)
      val drained = Collector[Unit](1)
      val key = TimerKey("one-shot-publication")
      val worker = system.spawnSingle[String]("publication-consumer", 4, OverflowPolicy.RejectNew,
        Behavior.receiveMessage { message =>
          delivered.succeed(message) match {
            case SendResult.Enqueued => Behavior.same
            case refused => Behavior.failed(s"actual publication observation refused: $refused")
          }
        })
      val target: WorkerRef[String] = new WorkerRef[String] {
        def name: String = worker.name
        def send(message: String): SendResult = consumed(message, worker.send(message))
        def sendAdmin(message: String): SendResult = consumed(message, worker.sendAdmin(message))
        private def consumed(message: String, admission: SendResult): SendResult = {
          if (message == "replacement" && admission == SendResult.Enqueued) {
            delivered.hasCompleted(2000L) match {
              case Success(true) => ()
              case other => throw new IllegalStateException(s"actual replacement consumption did not complete: $other")
            }
          }
          admission
        }
      }
      val timers = new ThreadedTimerScheduler[String](scheduler, target)
      def arm(message: String, delayMs: Long): Cancellable =
        if (admin) timers.startSingleAdminTimer(key, message, delayMs) else timers.startSingleTimer(key, message, delayMs)
      def scheduleObservation(task: () => Unit): Cancellable = scheduler.scheduleOnce(0L, _ => task)
      val armer = new Thread("paused-one-shot-armer") {
        override def run(): Unit = {
          scala.util.Try(arm("replacement", 0L)) match {
            case Success(handle) => val _ = armReturned.succeed(handle)
            case scala.util.Failure(cause) => val _ = armReturned.fail(cause)
          }
        }
      }
      try {
        val _ = arm("predecessor", 60000L)
        armer.start()
        val entered = cancellationEntered.hasCompleted(2000L)
        assert(entered == Success(true))
        assert(cancellationEntered.successes == Seq(1), "the predecessor's original physical cancellation must succeed")
        // A second actual scheduler turn follows all ready entries from the first turn.
        // Replacement send itself waits for actual worker consumption before its callback returns.
        val _2 = scheduleObservation(() => {
          val _ = scheduleObservation(() => { val _ = drained.succeed(()) })
        })
        assert(scheduler.start() == 1)
        val readyBatchDrained = drained.hasCompleted(2000L)
        assert(readyBatchDrained == Success(true))
        val consumedWhileArmPaused = delivered.successes.toVector
        val _3 = releaseCancellation.succeed(())
        armer.join(2000L)
        assert(!armer.isAlive, "the original arm must finish after its actual predecessor cancellation returns")
        assert(armReturned.failures.isEmpty, s"the real arm failed: ${armReturned.failures}")
        assert(armReturned.successes.size == 1)
        assert(consumedWhileArmPaused.isEmpty, "a replacement must not fire before its exact handle is published")
        val replacementConsumed = delivered.hasCompleted(2000L)
        assert(replacementConsumed == Success(true))
        assert(delivered.successes == Seq("replacement"), "the original cancelled predecessor must never be delivered")
        assert(!timers.isTimerActive(key), "a consumed registration must never be published after its delivery")
      } finally {
        val _ = releaseCancellation.succeed(())
        armer.join(2000L)
        assert(!armer.isAlive, "the test must physically fence its real external arming thread")
        system.shutdown(ShutdownMode.Immediate)
        val terminated = system.hasTerminated(2000L)
        assert(terminated, "the actual worker and timer threads must physically terminate")
      }
    }
  }

  test("physical worker stop cancels its original handle while enqueue is paused after registration") {
    val registered = Collector[Cancellable](1)
    val releaseEnqueue = Collector[Unit](1)
    val armReturned = Collector[Cancellable](1)
    val timerOwner = Collector[TimerScheduler[String]](1)
    val delivered = Collector[String](1)
    val scheduler = new ThreadedScheduler(timerWaits, startImmediately = false) {
      override private[miniactors] def scheduleOnce(delayMs: Long, prepareTask: Cancellable => (() => Unit)): Cancellable =
        super.scheduleOnce(delayMs, actual => {
          val task = prepareTask(actual)
          val _ = registered.succeed(actual)
          releaseEnqueue.hasCompleted(2000L) match {
            case Success(true) => task
            case other => throw new IllegalStateException(s"registered enqueue was not released: $other")
          }
        })
    }
    val system = new ThreadedWorkerSystem[Int, ThreadedWorkerPool](1,
      count => new ThreadedWorkerPool(64, count, timerWaits), scheduler)
    val worker = system.spawnSingle[String]("owned-timer-stop", 4, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        val _ = timerOwner.succeed(timers)
        Behavior.receiveMessage { message =>
          val _ = delivered.succeed(message)
          Behavior.same
        }
      })
    val armer = new Thread("owned-timer-paused-enqueue") {
      override def run(): Unit = scala.util.Try(timerOwner.successes.head.startSingleAdminTimer(TimerKey("owned"), "timer", 0L)) match {
        case Success(handle) => val _ = armReturned.succeed(handle)
        case scala.util.Failure(cause) => val _ = armReturned.fail(cause)
      }
    }
    try {
      val initialized = timerOwner.hasCompleted(2000L)
      assert(initialized == Success(true))
      armer.start()
      val published = registered.hasCompleted(2000L)
      assert(published == Success(true))
      assert(timerOwner.successes.head.isTimerActive(TimerKey("owned")))
      system.shutdown(ShutdownMode.Immediate)
      val stopped = system.hasTerminated(2000L)
      assert(stopped, "the real timer-owning worker, pool and scheduler must physically stop during paused enqueue")
      assert(worker.pollCompletion.contains(WorkerCompletion.StoppedBeforeTerminal))
      assert(!timerOwner.successes.head.isTimerActive(TimerKey("owned")))
      assert(registered.successes.head.cancel() == 0, "actual PostStop cleanup must already have cancelled the original flag")
      val _ = releaseEnqueue.succeed(())
      armer.join(2000L)
      assert(!armer.isAlive)
      assert(armReturned.failures.isEmpty)
      assert(armReturned.successes.size == 1)
      assert(armReturned.successes.head eq registered.successes.head, "the original registered cancellation handle must be returned")
      assert(delivered.successes.isEmpty, "a physically stopped owner must never consume the cancelled late entry")
    } finally {
      val _ = releaseEnqueue.succeed(())
      armer.join(2000L)
      assert(!armer.isAlive)
      system.shutdown(ShutdownMode.Immediate)
      val stopped = system.hasTerminated(2000L)
      assert(stopped)
    }
  }

  test("task preparation failure preserves its cause and retained original handle for real cleanup without delivery") {
    val original = new LinkageError("original keyed timer preparation failed")
    val acquired = Collector[Cancellable](1)
    val failFirst = new java.util.concurrent.atomic.AtomicBoolean(true)
    val scheduler = new ThreadedScheduler(timerWaits, startImmediately = false) {
      override private[miniactors] def scheduleOnce(delayMs: Long, prepareTask: Cancellable => (() => Unit)): Cancellable =
        super.scheduleOnce(delayMs, actual => {
          val task = prepareTask(actual)
          if (failFirst.compareAndSet(true, false)) {
            val _ = acquired.succeed(actual)
            throw original
          }
          task
        })
    }
    val system = new ThreadedWorkerSystem[Int, ThreadedWorkerPool](1,
      count => new ThreadedWorkerPool(64, count, timerWaits), scheduler)
    val timerOwner = Collector[TimerScheduler[String]](1)
    val delivered = Collector[String](1)
    val drained = Collector[Unit](1)
    val _ = system.spawnSingle[String]("failed-timer-acquisition", 4, OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        val _ = timerOwner.succeed(timers)
        Behavior.receiveMessage { message =>
          val _ = delivered.succeed(message)
          Behavior.same
        }
      })
    try {
      val initialized = timerOwner.hasCompleted(2000L)
      assert(initialized == Success(true))
      val cause = intercept[LinkageError] {
        timerOwner.successes.head.startSingleTimer(TimerKey("failed"), "must not deliver", 0L)
      }
      assert(cause eq original)
      assert(timerOwner.successes.head.isTimerActive(TimerKey("failed")), "acquired ownership must remain available for cleanup")
      assert(timerOwner.successes.head.cancelActive() == 1)
      assert(acquired.successes.head.cancel() == 0, "cleanup must consume the same original cancellation flag")
      val _ = scheduler.scheduleOnce(0L, _ => () => {
        val _ = scheduler.scheduleOnce(0L, _ => () => { val _ = drained.succeed(()) })
      })
      assert(scheduler.start() == 1)
      val processed = drained.hasCompleted(2000L)
      assert(processed == Success(true))
      assert(delivered.successes.isEmpty, "a preparation failure must not queue its original delivery")
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      val stopped = system.hasTerminated(2000L)
      assert(stopped)
    }
  }
}
