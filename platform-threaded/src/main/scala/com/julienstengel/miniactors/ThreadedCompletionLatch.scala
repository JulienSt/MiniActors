// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock
import scala.annotation.tailrec
import scala.util.Try
import scala.util.control.Exception.catchingPromiscuously

/** Terminal outcome of one threaded worker cell, kept apart from the batch loop.
  *
  * The first recorded failure wins and survives every later PostStop failure;
  * the published completion is written once under its own lock so waiters on
  * `await` never contend with mailbox admission.
  */
private[miniactors] final class ThreadedCompletionLatch {
  private val completionLock = new ReentrantLock()
  private val completionChanged = completionLock.newCondition()
  private val completionInterruptions = catchingPromiscuously[Nothing](classOf[InterruptedException])
  private val failureOutcome = new AtomicReference[Option[WorkerCompletion]](None)
  private val publishedCompletion = new AtomicReference[Option[WorkerCompletion]](None)

  /** Read the published completion without waiting.
    * @return the terminal completion once published, None while the cell runs
    */
  def poll: Option[WorkerCompletion] = publishedCompletion.get()

  /** @return whether the cell has published its terminal completion */
  def isPublished: Boolean = publishedCompletion.get().isDefined

  /** @return whether a failure was recorded before publication */
  def hasFailure: Boolean = failureOutcome.get().nonEmpty

  /** Wait for publication up to the given budget. An interrupt ends the wait
    * early and is restored on the calling thread, so callers keep their
    * cancellation signal.
    * @param timeoutMillis wait budget, clamped to the nanosecond range
    * @return the published completion, or None when the budget ran out first
    */
  def await(timeoutMillis: Long): Option[WorkerCompletion] = {
    val budget = math.max(0L, math.min(timeoutMillis, Long.MaxValue / 1000000L)) * 1000000L
    Locks.runLocked(completionLock) {
      awaitRemaining(budget)
    }
  }

  @tailrec
  private def awaitRemaining(remaining: Long): Option[WorkerCompletion] = {
    val outcome = publishedCompletion.get()
    if (outcome.isDefined || remaining <= 0) outcome
    else {
      completionInterruptions.withTry(Try(completionChanged.awaitNanos(remaining))).flatten.toOption match {
        case Some(next) => awaitRemaining(next)
        case None =>
          Thread.currentThread().interrupt()
          publishedCompletion.get()
      }
    }
  }

  /** Record a behavior-declared failure that carries only a reason.
    * @param reason reason supplied by the failed terminal behavior
    * @return 1 if this reason was recorded, 0 if an earlier failure already won
    */
  def recordReason(reason: String): Int =
    if (failureOutcome.compareAndSet(None, Some(WorkerCompletion.Failed(reason)))) 1 else 0

  /** Record a caught failure, using its message when present.
    * @param failure throwable caught from setup, a handler or PostStop
    * @return 1 if this failure was recorded, 0 if an earlier failure already won
    */
  def recordFailure(failure: Throwable): Int = {
    val reason = Option(failure.getMessage).getOrElse(failure.toString)
    if (failureOutcome.compareAndSet(None, Some(WorkerCompletion.Failed(reason, Some(failure))))) 1 else 0
  }

  /** Settle an explicit failure datum without forcing diagnostic toString or
    * allowing broken message metadata to replace its actual cause. First
    * failure wins, so subsequent PostStop failures retain the terminal cause.
    * @param failure original object supplied by the terminal behavior
    * @return 1 if this cause was recorded, 0 if an earlier failure already won
    */
  def recordCause(failure: Throwable): Int = {
    val reason = catchingPromiscuously[String](classOf[Throwable]).opt(failure.getMessage)
      .flatMap(Option(_)).getOrElse(failure.getClass.getName)
    if (failureOutcome.compareAndSet(None, Some(WorkerCompletion.Failed(reason, Some(failure))))) 1 else 0
  }

  /** Resolve the terminal completion, let the caller settle work against it,
    * then publish it and wake every waiter. Settlement runs under the
    * completion lock so no waiter observes the completion before the
    * discarded requests carry it.
    * @param hasTerminalProcessed whether the sealed terminal message was dequeued
    * @param settle settles discarded work with the resolved completion
    * @return the count reported by `settle`
    */
  def publish(hasTerminalProcessed: Boolean)(settle: WorkerCompletion => Int): Int =
    Locks.runLocked(completionLock) {
      val outcome = failureOutcome.get().getOrElse {
        if (hasTerminalProcessed) WorkerCompletion.TerminalProcessed
        else WorkerCompletion.StoppedBeforeTerminal
      }
      val settled = settle(outcome)
      publishedCompletion.set(Some(outcome))
      completionChanged.signalAll()
      settled
    }
}
