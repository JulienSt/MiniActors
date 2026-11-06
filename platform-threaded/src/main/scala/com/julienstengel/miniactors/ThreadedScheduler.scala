// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.{Condition, ReentrantLock}
import scala.annotation.tailrec
import scala.util.{Failure, Success, Try}
import scala.util.control.Exception

/** Timer scheduler backed by one daemon thread over an immutable entry list in
  * one atomic cell.
  *
  * The thread partitions the list into due and pending entries via
  * compare-and-swap and acts outside any lock; the lock and condition exist
  * solely to park the thread when no entry is registered. Sends for due
  * entries therefore never run while holding the lock.
  */
private[miniactors] class ThreadedScheduler(waits: ThreadedWaits,
    startImmediately: Boolean = true, startThread: Thread => Unit = thread => thread.start()) extends Scheduler {

  private case class TimerEntry(
      fireTimeMs: Long,
      task: () => Unit,
      cancelled: AtomicBoolean,
      intervalMs: Long,       // 0 for one-shot
  )

  // Unordered on purpose: timer counts are small, so a linear collectDue scan per
  // wake-up beats maintaining a priority structure, and the immutable list in one
  // atomic cell lets producers register lock-free while the timer thread swaps due
  // entries out via compare-and-swap.
  private val entries: AtomicReference[List[TimerEntry]] = new AtomicReference(Nil)
  private val stopped: AtomicBoolean = new AtomicBoolean(false)
  private val started = new AtomicBoolean(false)
  private val lock: ReentrantLock = new ReentrantLock()
  private val condition: Condition = lock.newCondition()

  private val timerThread: Thread = new Thread {
    /** Fire due timers until the scheduler stops; a stop wakes the wait, so the thread ends without an interrupt. */
    override def run(): Unit = {
      ThreadedWorkerDebug.log("scheduler/thread", "phase=start")
      val _ = hasStoppedCleanly()
      ThreadedWorkerDebug.log("scheduler/thread", "phase=stop")
    }
  }
  timerThread.setName("miniactors-scheduler")
  timerThread.setDaemon(true)
  if (startImmediately) { val _ = startAfterConstruction().get }

  /** Start the retained scheduler thread once, after its cold owner is ready.
    * Deferred callers keep this scheduler until its real termination fence.
    * @return one if newly started, zero if already started or shut down
    */
  private[miniactors] def start(): Int = {
    if (!stopped.get() && started.compareAndSet(false, true)) {
      startThread(timerThread)
      1
    } else 0
  }

  private def startAfterConstruction(): Try[Int] = {
    Exception.catchingPromiscuously[Int](classOf[Throwable]).withTry(start()).recoverWith { case failure =>
      hasStoppedAfterAcquisition() match {
        case Left(cleanupFailure) if cleanupFailure ne failure => failure.addSuppressed(cleanupFailure)
        case _ => ()
      }
      Failure(failure)
    }
  }

  def schedule[A](delayMs: Long, target: WorkerRef[A], msg: A): Cancellable = {
    registerEntry(delayMs, intervalMs = 0, () => { val _ = target.send(msg) })
  }

  /** Register one `TimerEntry` carrying `intervalMs`, then let `runEntries`
    * re-enqueue a fresh entry with a recomputed `fireTimeMs` after each firing
    * — there is no native repeating-timer primitive to lean on the way the JS
    * side leans on `setInterval`, so the daemon thread re-arms by hand every
    * time this timer comes due.
    *
    * @return a [[Cancellable]] that flips the entry's `cancelled` flag; the
    *         timer thread observes it on its next due-scan and drops the entry
    */
  def scheduleRepeatedly[A](
      initialDelayMs: Long,
      intervalMs: Long,
      target: WorkerRef[A],
      msg: A,
  ): Cancellable = {
    registerEntry(initialDelayMs, intervalMs, () => { val _ = target.send(msg) })
  }

  /** Like `schedule`, delivering on the admin lane. */
  def scheduleAdmin[A](delayMs: Long, target: WorkerRef[A], msg: A): Cancellable = {
    registerEntry(delayMs, intervalMs = 0, () => { val _ = target.sendAdmin(msg) })
  }

  /** Like `scheduleRepeatedly`, delivering on the admin lane. */
  def scheduleRepeatedlyAdmin[A](
      initialDelayMs: Long,
      intervalMs: Long,
      target: WorkerRef[A],
      msg: A,
  ): Cancellable = {
    registerEntry(initialDelayMs, intervalMs, () => { val _ = target.sendAdmin(msg) })
  }

  /** Stop the timer thread. Returns 1 if this call initiated the stop, 0 if
    * it was already stopped.
    */
  def shutdown(): Int = {
    if (stopped.compareAndSet(false, true)) {
      Locks.runLocked(lock) { condition.signalAll() }
      1
    } else {
      0
    }
  }

  /** Join the timer thread. Returns true when it terminated within the timeout. */
  def hasTerminated(timeoutMs: Long): Boolean = {
    hasTimerThreadTerminated(timeoutMs)
  }

  /** Roll back ownership when the system's default pool fails to construct.
    * Unlike normal bounded lifecycle observation, this waits until the actual
    * timer thread ends: no owner can retain it after constructor failure. Each
    * join uses the platform blocking boundary; caller interruption is restored
    * after cleanup rather than abandoning the thread.
    * @return physical completion or the original cleanup failure
    */
  private[miniactors] def hasStoppedAfterAcquisition(): Either[Throwable, Boolean] = {
    @tailrec
    def awaitStopped(interrupted: Boolean): Either[Throwable, Boolean] = {
      val observation = Exception.catchingPromiscuously[Boolean](classOf[Throwable])
        .either(hasTerminated(1000L))

      observation match {
        case Right(true) =>
          if (interrupted) Thread.currentThread().interrupt()
          observation
        case Right(false) => awaitStopped(interrupted)
        case Left(_: InterruptedException) => awaitStopped(interrupted = true)
        case Left(failure) =>
          if (interrupted) Thread.currentThread().interrupt()
          Left(failure)
      }
    }

    Exception.catchingPromiscuously[Int](classOf[Throwable]).either(shutdown()) match {
      case Left(failure) => Left(failure)
      case Right(_) => awaitStopped(interrupted = false)
    }
  }

  /** Await a lifecycle thread through the platform's blocking boundary.
    * @return true when the thread ended within the requested wait
    */
  private[miniactors] def hasThreadTerminated(thread: Thread, timeoutMs: Long): Boolean = {
    waits.hasThreadTerminated(thread, timeoutMs)
  }

  /** Publish keyed ownership of the actual cancellation handle before enqueueing its one-shot task.
    * Capture the original deadline first: preparing ownership may pause, fail or cancel this same handle.
    *
    * @param delayMs original delay from this acquisition, including time spent preparing ownership
    * @param prepareTask installs the exact handle and returns its delivery task before any entry is queued
    * @return the original handle whose cancellation flag also guards the actual queued entry
    */
  private[miniactors] def scheduleOnce(delayMs: Long, prepareTask: Cancellable => (() => Unit)): Cancellable = {
    val fireTimeMs = System.currentTimeMillis() + delayMs
    val cancelled = new AtomicBoolean(false)
    val handle = new AtomicCancellable(cancelled)
    val task = prepareTask(handle)
    val _ = enqueueEntry(TimerEntry(fireTimeMs, task, cancelled, intervalMs = 0))
    handle
  }

  private def registerEntry(delayMs: Long, intervalMs: Long, task: () => Unit): Cancellable = {
    val cancelled = new AtomicBoolean(false)
    enqueueEntry(TimerEntry(
      fireTimeMs = System.currentTimeMillis() + delayMs,
      task = task,
      cancelled = cancelled,
      intervalMs = intervalMs,
    ))
    new AtomicCancellable(cancelled)
  }

  /** Add an entry and wake the timer thread. Returns 1 — the entry list is
    * unbounded, so registration never fails.
    */
  private def enqueueEntry(entry: TimerEntry): Int = {
    val _ = entries.updateAndGet(current => entry :: current)
    Locks.runLocked(lock) { condition.signalAll() }
    1
  }

  /** The timer thread's main loop. Returns true when it exited through the
    * stop signal rather than by falling off an unexpected path.
    */
  private def hasStoppedCleanly(): Boolean = {
    @tailrec
    def loop(): Boolean = {
      if (stopped.get()) {
        true
      } else {
        nextAction() match {
          case Success(SchedulerAction.Stop) =>
            true

          case Success(SchedulerAction.Run(entries)) =>
            ThreadedWorkerDebug.log("scheduler/action", s"phase=run size=${entries.size}")
            val _ = runEntries(entries)
            loop()

          case Success(SchedulerAction.IdleWait) =>
            ThreadedWorkerDebug.log("scheduler/action", "phase=idle-wait")
            val _ = hasParkedForWork()
            loop()

          case Success(SchedulerAction.DelayWait(delayMs)) =>
            ThreadedWorkerDebug.log("scheduler/action", s"phase=delay-wait delayMs=$delayMs")
            val _ = awaitDelay(delayMs)
            loop()

          case Failure(_) =>
            ThreadedWorkerDebug.log("scheduler/action", "phase=failure")
            loop()
        }
      }
    }

    loop()
  }

  /** Join the timer thread, isolated so `@blocking` scopes the wait. Returns
    * true when the thread is dead after the join.
    */
  private def hasTimerThreadTerminated(timeoutMs: Long): Boolean = {
    if (timeoutMs > 0) { waits.hasThreadTerminated(timerThread, timeoutMs) }
    else { !timerThread.isAlive }
  }

  /** Park until new work or shutdown arrives. Returns true when the thread
    * actually parked on the condition. Nothing interrupts this thread — wake-up
    * is exclusively the condition signal, so no interrupt handling exists here.
    */
  private def hasParkedForWork(): Boolean = {
    Locks.runLocked(lock) {
      if (entries.get().isEmpty && !stopped.get()) {
        waits.hasAwaited(condition)
      } else {
        false
      }
    }
  }

  /** Take one bounded nap toward the earliest deadline: at most 10ms, then the
    * main loop re-partitions from scratch, so entries registered mid-wait are
    * picked up within one nap instead of sleeping out the original deadline.
    * Nothing interrupts this thread, so the sleep needs no exception handling.
    * Returns the milliseconds napped.
    */
  private def awaitDelay(delayMs: Long): Long = {
    if (!stopped.get() && delayMs > 0L) {
      val napMs = math.min(delayMs, 10L)
      waits.sleep(napMs)
    } else {
      0L
    }
  }

  /** Fire the due entries and re-arm the repeating ones. Returns the number of
    * entries that actually ran (cancelled ones are skipped).
    */
  private def runEntries(due: List[TimerEntry]): Int = {
    due.count { entry =>
      val ran = runEntry(entry)
      if (entry.intervalMs > 0 && !entry.cancelled.get()) {
        val _ = enqueueEntry(entry.copy(fireTimeMs = System.currentTimeMillis() + entry.intervalMs))
      }
      ran == 1
    }
  }

  /** Fire one entry unless it was cancelled, swallowing task failures so a
    * crashing timer target cannot kill the scheduler thread. Returns 1 if
    * the entry ran, 0 if it was cancelled.
    */
  private def runEntry(entry: TimerEntry): Int = {
    if (!entry.cancelled.get()) {
      val _ = Try(entry.task())
      1
    } else {
      0
    }
  }

  private def nextAction(): Try[SchedulerAction] =
    Try {
      if (stopped.get()) {
        SchedulerAction.Stop
      } else if (entries.get().isEmpty) {
        SchedulerAction.IdleWait
      } else {
        chooseAction()
      }
    }

  /** Atomically split the registered entries into due and kept-pending ones and
    * derive the thread's next move: run the due batch, or sleep until the
    * earliest pending deadline. The compare-and-swap retry keeps registrations
    * arriving mid-partition from being lost.
    */
  private def chooseAction(): SchedulerAction = {
    val now = System.currentTimeMillis()
    val (due, pending) = takePartition(now)
    if (due.nonEmpty) {
      SchedulerAction.Run(due)
    } else if (pending.isEmpty) {
      SchedulerAction.IdleWait
    } else {
      SchedulerAction.DelayWait(math.max(1L, pending.map(_.fireTimeMs).min - now))
    }
  }

  @tailrec
  private def takePartition(now: Long): (List[TimerEntry], List[TimerEntry]) = {
    val current = entries.get()
    val (due, pending) = collectDue(now, current, Nil, Nil)
    if (entries.compareAndSet(current, pending)) { (due, pending) }
    else { takePartition(now) }
  }

  @tailrec
  private def collectDue(
      now: Long,
      remaining: List[TimerEntry],
      dueRev: List[TimerEntry],
      pendingRev: List[TimerEntry]
  ): (List[TimerEntry], List[TimerEntry]) = remaining match {
    case Nil =>
      (dueRev.reverse, pendingRev.reverse)

    case head :: tail if head.cancelled.get() =>
      collectDue(now, tail, dueRev, pendingRev)

    case head :: tail if head.fireTimeMs <= now =>
      collectDue(now, tail, head :: dueRev, pendingRev)

    case head :: tail =>
      collectDue(now, tail, dueRev, head :: pendingRev)
  }

  private class AtomicCancellable(cancelled: AtomicBoolean) extends Cancellable {
    def cancel(): Int = { if (cancelled.compareAndSet(false, true)) 1 else 0 }
  }

  private sealed trait SchedulerAction
  private object SchedulerAction {
    case object Stop extends SchedulerAction
    case object IdleWait extends SchedulerAction
    final case class DelayWait(delayMs: Long) extends SchedulerAction
    final case class Run(entries: List[TimerEntry]) extends SchedulerAction
  }
}
