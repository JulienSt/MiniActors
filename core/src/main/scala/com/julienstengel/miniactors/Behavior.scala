// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** A worker's message-handling program: what to do with the next message and
  * which behavior handles the one after it.
  *
  * The behavior variants keep their context type separate from `A`; the
  * companion factories bind it to `WorkerContext[A]`, and platform cells restore
  * that type when they interpret the behavior. This lets the public behavior
  * model stay independent of platform-specific worker implementations.
  *
  * @tparam A type of messages the worker handles
  */
sealed trait Behavior[A]

object Behavior {

  /** Build a behavior whose handler sees both the worker context and the message.
    *
    * @param handler transition applied to each message with access to worker services
    * @tparam A type of messages handled by the behavior
    * @return behavior that delegates each message to `handler`
    */
  def receive[A](handler: (WorkerContext[A], A) => Behavior[A]): Behavior[A] = {
    Receive[A, WorkerContext[A]](handler)
  }

  /** Build a behavior whose handler only needs the message.
    *
    * @param handler transition applied to each incoming message
    * @tparam A type of messages handled by the behavior
    * @return behavior that delegates each message to `handler`
    */
  def receiveMessage[A](handler: A => Behavior[A]): Behavior[A] = {
    ReceiveMessage(handler)
  }

  /** Build the behavior at worker start, so the factory can capture the
    * worker context (self ref, scheduler, spawn). Named for what it does
    * instead of `setup` — that name reads as a `set`-prefixed mutator, which
    * the naming rules reserve for `Unit`-returning methods.
    *
    * @param factory behavior builder invoked when the worker starts
    * @tparam A type of messages handled by the resulting behavior
    * @return behavior whose setup runs once at worker startup
    */
  def initialize[A](factory: WorkerContext[A] => Behavior[A]): Behavior[A] = {
    Setup[A, WorkerContext[A]](factory)
  }

  /** Defer behavior construction until the worker starts, handing the factory
    * the worker's keyed timer scheduler.
    *
    * @param factory behavior builder invoked with the worker's timer scheduler
    * @tparam A type of messages handled by the resulting behavior
    * @return behavior whose timer setup runs when the worker starts
    */
  def withTimerScheduler[A](factory: TimerScheduler[A] => Behavior[A]): Behavior[A] = {
    WithTimers(factory)
  }

  /** Reach actual handler-selected custody before executing a cold permission branch.
    * Branch descriptors must have no eager application effects. The interpreter registers
    * the selected scope under coordination, then resolves only the winning branch outside
    * the lock. Rejection selects fallback without publishing selected state or permission.
    * Neither selection nor branch publication proves physical completion or delayed application.
    * @param ticket original actually admitted capture receipt
    * @param scope weak scope selected by this actual state handler, or observed None
    * @param selected cold successor/permission behavior used only for first reached selection
    * @param fallback cold refusal successor used when selection cannot acquire this capture
    * @tparam A accepted command type
    * @return declarative custody decision before either branch executes
    */
  def selectCapture[A](ticket: CaptureTicket, scope: Option[CaptureScope[?]],
      selected: Behavior[A], fallback: Behavior[A]): Behavior[A] =
    SelectCapture(ticket, scope, selected, fallback)

  /** Commit genuine owner verification after this successor resolves and publishes.
    * The owner must already have observed every required original per-phase receipt.
    * Callback return, invocation outcome or a logical Complete reply alone cannot qualify.
    * Premature markers do not settle a ticket; physical exit must actually precede commit.
    * Failed Setup and terminal successors cannot publish successful verification.
    * @param ticket actual cell-owned receipt whose original evidence the owner verified
    * @param successor actual existing report/prune successor
    * @tparam A accepted command type
    * @return declarative after-commit owner observation
    */
  def verifyCapture[A](ticket: CaptureTicket, successor: Behavior[A]): Behavior[A] =
    ObserveCapture(ticket, CaptureObservationSource.Reached, CaptureSettlement.Verified, successor)

  /** Commit genuine owner-observed failed phase evidence for an actual reached ticket.
    * The owner must inspect the original phase sources; callback return/throw cannot infer
    * quality. Physical exit and a live committed successor are required. The winning
    * explicit scope receives compact unavailable evidence, even after another scope selects.
    * Foreign, premature, duplicate and failed-successor observations cannot alter custody.
    * @param ticket actual reached receipt whose original phase failed
    * @param successor actual existing report/prune successor
    * @tparam A accepted command type
    * @return declarative after-commit unavailable observation, never successful verification
    */
  def captureUnavailable[A](ticket: CaptureTicket, successor: Behavior[A]): Behavior[A] =
    ObserveCapture(ticket, CaptureObservationSource.Reached, CaptureSettlement.Unavailable(CaptureIssue.OwnerPhaseFailed), successor)

  /** Commit genuine original Abandonment/report verification for a fixed physical boundary.
    * Every original stop phase and outer physical exit must already be observed. Present
    * trace selection cannot replace the ticket's original A/None. Reached, foreign,
    * premature, duplicate and failed-successor observations cannot claim this source.
    * @param ticket genuine fixed boundary receipt whose actual phases the owner verified
    * @param successor actual existing Abandonment/report successor
    * @tparam A accepted command type
    * @return declarative fixed-boundary after-commit verification
    */
  def verifyBoundaryCapture[A](ticket: CaptureTicket, successor: Behavior[A]): Behavior[A] =
    ObserveCapture(ticket, CaptureObservationSource.Boundary, CaptureSettlement.Verified, successor)

  /** Commit an actually observed failed original fixed-boundary phase after physical exit.
    * Requires the same fixed receipt and a live committed original Abandonment/report
    * successor. Callback return/throw and current selection are not phase evidence.
    * @param ticket genuine fixed receipt whose original phase the owner observed failed
    * @param successor actual existing Abandonment/report successor
    * @tparam A accepted command type
    * @return compact unavailable evidence for only the original fixed lifetime
    */
  def captureBoundaryUnavailable[A](ticket: CaptureTicket, successor: Behavior[A]): Behavior[A] =
    ObserveCapture(ticket, CaptureObservationSource.Boundary, CaptureSettlement.Unavailable(CaptureIssue.OwnerPhaseFailed), successor)

  /** Stop with an explicit failure reason after the worker's cleanup finishes.
    * @param reason description of the failed work
    * @return terminal behavior whose completion records a failure
    */
  def failed[A](reason: String): Behavior[A] = FailedMarker(reason).asInstanceOf[Behavior[A]]

  /** Stop with this original cause after the worker's stop cleanup finishes.
    * This is an explicit terminal instruction, like failed(String); it never
    * invokes supervision or throws the supplied cause. The threaded backend
    * retains the same cause in its completion before PostStop runs, so a later
    * cleanup failure cannot replace it. Completion uses its message when safely
    * readable, otherwise its actual class name; it never forces toString. JS
    * stops but its receipt stays Unsupported.
    * VM, thread-death, interruption and control causes are data here; this makes
    * no promise of recovery from an actual fatal runtime failure.
    * @param cause original failure object retained by supported completion receipts
    * @tparam A message type accepted before this terminal instruction
    * @return terminal behavior that stops without restarting or rethrowing
    */
  def failed[A](cause: Throwable): Behavior[A] = {
    FailedCauseMarker(cause).asInstanceOf[Behavior[A]]
  }

  /** Stop the worker and release its timers.
    * @return terminal behavior that stops the worker
    */
  def stopped[A]: Behavior[A] = {
    StoppedMarker.asInstanceOf[Behavior[A]]
  }

  /** Keep the current behavior for the next message.
    *
    * @tparam A type of messages handled by the current behavior
    * @return marker interpreted as no behavior change
    */
  def same[A]: Behavior[A] = {
    SameMarker.asInstanceOf[Behavior[A]]
  }

  /** Mark the message as not handled; the current behavior stays active.
    *
    * @tparam A type of messages the behavior may receive
    * @return marker interpreted as an unhandled message
    */
  def unhandled[A]: Behavior[A] = {
    UnhandledMarker.asInstanceOf[Behavior[A]]
  }

  extension [A](behavior: Behavior[A]) {

    /** Declare only the weak lifetime identity committed with this behavior successor.
      * Resolution and nested Setup finish before publication; failed candidates never
      * replace original capture custody. None explicitly detaches the current lifetime.
      * This marker provides no application result or physical-completion evidence.
      * @param scope actual narrow identity of the resolved successor
      * @return behavior declaring original custody for subsequent captured admission
      */
    def withCaptureScope(scope: Option[CaptureScope[?]]): Behavior[A] = WithCaptureScope(behavior, scope)

    /** Attach a Try-valued PostStop cleanup scoped to the current live behavior state.
      * Successful live transitions replace old cleanup; same, unhandled and terminal instructions retain it.
      * New cleanup publishes before inner Setup; failed setup retains current and already reached new cleanup.
      * Typed cleanup runs before existing signal callbacks, preserving the first actual cause as terminal data.
      * Every remaining cleanup is attempted before worker completion; existing signal return semantics stay unchanged.
      * @param cleanup resource cleanup executed only for this state's actual PostStop
      * @tparam B successful cleanup result, ignored after the cleanup completes
      * @return behavior retaining the scoped cleanup until a successful live transition or stop
      */
    def receiveScopedStop[B](cleanup: () => Try[B]): Behavior[A] =
      WithScopedStopCleanup[A, B](behavior, cleanup)

    /** Attach a cleanup guard scoped to the current nonterminal behavior state.
      * Successful Become replaces scoped guards; same, unhandled and terminal instructions retain ownership.
      * New guards publish before inner Setup factories; current guards remain owned until a live transition commits.
      * Failed setup cleans both current guards and any new guards it already reached. Persistent receiveSignal is unchanged.
      * @param handler partial handler for this state's lifecycle signals
      * @return behavior with an explicitly state-scoped signal guard
      */
    def receiveScopedSignal(
        handler: PartialFunction[(WorkerContext[A], Signal), Behavior[A]]
    ): Behavior[A] = WithScopedSignalHandler[A, WorkerContext[A]](behavior, handler)

    /** Attach a signal handler (for `Signal.PostStop` and friends) to this
      * behavior. Lives as an extension instead of a trait method so the sealed
      * trait itself never references `WorkerContext` — see the trait docs for
      * the cycle rationale.
      *
      * @param handler partial handler invoked for matching worker signals
      * @tparam A type of messages handled by the behavior
      * @return behavior with `handler` registered for signal delivery
      */
    def receiveSignal(
        handler: PartialFunction[(WorkerContext[A], Signal), Behavior[A]]
    ): Behavior[A] = {
      WithSignalHandler[A, WorkerContext[A]](behavior, handler)
    }
  }

  private[miniactors] final case class Receive[A, C](
      handler: (C, A) => Behavior[A]
  ) extends Behavior[A]

  private[miniactors] final case class ReceiveMessage[A](
      handler: A => Behavior[A]
  ) extends Behavior[A]

  private[miniactors] final case class Setup[A, C](
      factory: C => Behavior[A]
  ) extends Behavior[A]

  private[miniactors] final case class WithTimers[A](
      factory: TimerScheduler[A] => Behavior[A]
  ) extends Behavior[A]

  private[miniactors] final case class WithCaptureScope[A](
      behavior: Behavior[A],
      scope: Option[CaptureScope[?]],
  ) extends Behavior[A]

  private[miniactors] final case class SelectCapture[A](
      ticket: CaptureTicket,
      scope: Option[CaptureScope[?]],
      selected: Behavior[A],
      fallback: Behavior[A],
  ) extends Behavior[A]

  private[miniactors] final case class ObserveCapture[A](ticket: CaptureTicket, source: CaptureObservationSource, outcome: CaptureSettlement,
      behavior: Behavior[A]) extends Behavior[A]

  private[miniactors] final case class WithSignalHandler[A, C](
      behavior: Behavior[A],
      handler: PartialFunction[(C, Signal), Behavior[A]],
  ) extends Behavior[A]

  private[miniactors] final case class WithScopedSignalHandler[A, C](
      behavior: Behavior[A],
      handler: PartialFunction[(C, Signal), Behavior[A]],
  ) extends Behavior[A]

  private[miniactors] final case class WithScopedStopCleanup[A, B](
      behavior: Behavior[A],
      cleanup: () => Try[B],
  ) extends Behavior[A]

  // Named with a `Marker` suffix, not the bare `Stopped`/`Same`/`Unhandled` a reader would expect: those exact
  // spellings collide (case-insensitively) with the public factory methods above, and the two need to stay
  // distinguishable at a glance since they live in the same companion object scope.
  private[miniactors] final case class FailedMarker(reason: String) extends Behavior[Nothing]

  private[miniactors] final case class FailedCauseMarker(cause: Throwable) extends Behavior[Nothing]

  private[miniactors] case object StoppedMarker extends Behavior[Nothing]

  private[miniactors] case object SameMarker extends Behavior[Nothing]

  private[miniactors] case object UnhandledMarker extends Behavior[Nothing]
}
