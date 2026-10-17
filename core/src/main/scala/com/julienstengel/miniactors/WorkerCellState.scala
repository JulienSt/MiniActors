// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** The immutable per-worker interpreter state: the active behavior, the signal
  * persistent handlers accumulated while unwrapping it, the state-scoped guards,
  * and the timer facility the current behavior generation owns. Scoped guards
  * retain only the current state after a successful nonterminal Become; during
  * setup they also protect already reached candidate guards until commit.
  *
  * Platform cells hold exactly one reference to the current snapshot and
  * advance it through pure `WorkerCellState => WorkerCellState` transitions —
  * behavior replacement, unwrap, and restart each produce a new instance
  * instead of mutating fields, so every intermediate state a signal handler or
  * an external stop can observe is a consistent whole.
  */
private[miniactors] final case class WorkerCellState[A](
    behavior: Behavior[A],
    signalHandlers: List[PartialFunction[(WorkerContext[A], Signal), Behavior[A]]],
    timers: TimerScheduler[A],
    scopedSignalHandlers: List[PartialFunction[(WorkerContext[A], Signal), Behavior[A]]] = Nil,
    scopedStopCleanups: List[() => Try[?]] = Nil,
    committed: Option[CommittedExecution[A]] = None,
    captureScope: Option[CaptureScope[?]] = None,
) {

  /** True when the active behavior requests stop, including explicit failures. */
  def isStopped: Boolean = {
    (behavior eq Behavior.StoppedMarker.asInstanceOf[Behavior[A]]) ||
      behavior.isInstanceOf[Behavior.FailedMarker] || behavior.isInstanceOf[Behavior.FailedCauseMarker]
  }
}

private[miniactors] object WorkerCellState {

  /** The state a fresh behavior generation starts from: no signal handlers,
    * the given timers, and the not-yet-unwrapped behavior.
    */
  def initial[A](behavior: Behavior[A], timers: TimerScheduler[A]): WorkerCellState[A] = {
    WorkerCellState(behavior, Nil, timers)
  }
}
