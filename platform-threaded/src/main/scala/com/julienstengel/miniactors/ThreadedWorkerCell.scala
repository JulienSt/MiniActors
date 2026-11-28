// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.ReentrantLock
import scala.annotation.tailrec
import scala.util.Try
import scala.util.control.Exception.{Catch, catching, catchingPromiscuously, nonFatalCatch}

/** Pool-scheduled worker cell for the threaded runtime.
  *
  * A cell is a `Runnable` batch: the pool runs it when messages are pending,
  * and the `scheduled` flag guarantees at most one live batch per cell — that
  * single-consumer guarantee is what the lock-free mailbox relies on.
  *
  * The interpreter state (behavior, signal handlers, timers) is one immutable
  * [[WorkerCellState]] snapshot in a single reference, advanced through pure
  * transitions; the remaining atomics are pure coordination — lifecycle flags
  * and the pending-replacement handoff slot — plus the admin queue, which like
  * every mailbox is the actor model's deliberate mutable core.
  */
private[miniactors] class ThreadedWorkerCell[A](
    workerIdentity: (name: String, index: Int),
    initialBehavior: Behavior[A],
    val mailbox: DataMailbox[A],
    pool: ThreadedWorkerPool,
    nativeScheduler: ThreadedScheduler,
    failureHandler: Throwable => FailureDirective,
    spawnFn: SpawnFunction,
    dispatcherLookup: () => Option[Dispatcher[A]] = () => None,
    adminBurstLimit: Int = 16,
    initialCommitted: Option[CommittedExecution[A]] = None,
) extends Runnable {

  private val workerName = workerIdentity.name
  private val workerIndex = workerIdentity.index

  private val scheduled: AtomicBoolean = new AtomicBoolean(false)
  private val terminalFailures = nonFatalCatch[Nothing].or(catching[Nothing](classOf[LinkageError]))
  // A cell left scheduled after an escaping cause could never stop. The rethrow predicate is the one hook that sees
  // that cause and still lets it propagate: it stops the cell, settling its admitted requests, and always rethrows.
  private val stopOnEscape = new Catch[Nothing](PartialFunction.empty, None, escaped => {
    val _ = completion.recordFailure(escaped)
    catchingPromiscuously(classOf[Throwable]).withTry(doStop()).failed
      .foreach(cleanup => if (cleanup ne escaped) escaped.addSuppressed(cleanup))
    true
  })
  private val initialized: AtomicBoolean = new AtomicBoolean(false)
  private val admissionLock: ReentrantLock = new ReentrantLock()
  private val captureCustody = new ThreadedCaptureCustody
  private val stopped: AtomicBoolean = new AtomicBoolean(false)
  private val completion = new ThreadedCompletionLatch
  private val terminalRemaining = new AtomicReference[Option[Int]](None)
  private val terminalDequeued = new AtomicBoolean(false)
  private val draining: AtomicBoolean = new AtomicBoolean(false)
  private val stopping: AtomicBoolean = new AtomicBoolean(false)
  private val adminQueue: ConcurrentLinkedQueue[A] = new ConcurrentLinkedQueue[A]()
  private val pendingBehavior: AtomicReference[Option[Behavior[A]]] =
    new AtomicReference(None)
  private val requests = new ThreadedRequestLedger[A](admissionLock)

  private val captureAdmission = new ThreadedCaptureAdmission[A](mailbox, admissionLock, captureCustody,
    () => stopped.get() || draining.get() || stopping.get(), () => trySchedule())

  /** The cell's own handle: every ordinary, captured and administrative send is admitted under the admission lock, and a
    * behavior replacement is applied at the next batch boundary.
    */
  val ref: CaptureWorkerRef[A] = new CaptureWorkerRef[A] with BehaviorReplaceable[A] {
    def captureBoundary(ticket: CaptureTicket): Option[CaptureBinding] = captureAdmission.boundary(ticket)
    def sendCaptured(message: A, ticket: CaptureTicket): Option[SendResult] = captureAdmission.admit(message, ticket)
    def readCaptureCut(scope: CaptureScope[?]): Option[CaptureCut] = captureAdmission.read(scope)
    def claimFallback(ticket: CaptureTicket): Option[CaptureDecision] = captureAdmission.fallback(ticket)
    def executeCaptured[B](ticket: CaptureTicket)(operation: () => B): Either[CaptureExecutionRefusal, B] =
      captureAdmission.execute(ticket)(operation)

    /** Admit an ordinary message under the admission lock and schedule the cell.
      *
      * @param msg message to enqueue
      * @return `RejectedStopped` once the cell stops or drains, otherwise the mailbox's own admission result
      */
    def send(msg: A): SendResult = Locks.runLocked(admissionLock) {
      if (stopped.get() || draining.get() || stopping.get()) {
        SendResult.RejectedStopped
      } else {
        val result = requests.admit(msg, mailbox.enqueue(msg))
        if (result == SendResult.Enqueued || result == SendResult.DroppedByPolicy) {
          trySchedule()
        }
        result
      }
    }

    /** Queue a control message ahead of ordinary mail; it bypasses the mailbox capacity.
      *
      * @param msg control message to queue
      * @return `RejectedStopped` once the cell stops or drains, otherwise `Enqueued`
      */
    def sendAdmin(msg: A): SendResult = Locks.runLocked(admissionLock) {
      if (stopped.get() || draining.get() || stopping.get()) {
        SendResult.RejectedStopped
      } else {
        adminQueue.add(msg)
        val _ = requests.admit(msg, SendResult.Enqueued)
        trySchedule()
        SendResult.Enqueued
      }
    }

    /** Stage a behavior that the next batch installs before it handles further mail.
      *
      * @param newBehavior behavior to install
      * @return 1 when staged, 0 when the cell already stops or drains
      */
    def installReplacement(newBehavior: Behavior[A]): Int = Locks.runLocked(admissionLock) {
      if (stopped.get() || draining.get() || stopping.get()) {
        0
      } else {
        pendingBehavior.set(Some(newBehavior))
        val _ = trySchedule()
        1
      }
    }

    /** Admit a last message and start draining, so nothing ordinary is admitted after it.
      *
      * @param msg terminal message
      * @return `RejectedStopped` once stopping, `RejectedFull` for a full mailbox, otherwise the mailbox's admission result
      */
    override def sealWithTerminal(msg: A): SendResult = Locks.runLocked(admissionLock) {
      if (stopped.get() || draining.get() || stopping.get()) {
        SendResult.RejectedStopped
      } else if (mailbox.isFull) {
        SendResult.RejectedFull
      } else {
        val result = requests.admit(msg, mailbox.enqueue(msg))
        if (result == SendResult.Enqueued) {
          terminalRemaining.set(Some(mailbox.size))
          draining.set(true)
          trySchedule()
        }
        result
      }
    }

    override def pollCompletion: Option[WorkerCompletion] = completion.poll

    override def awaitCompletion(timeoutMillis: Long): Option[WorkerCompletion] = completion.await(timeoutMillis)

    def name: String = workerName
  }

  private val state: AtomicReference[WorkerCellState[A]] =
    new AtomicReference(WorkerCellState.initial(initialBehavior, new ThreadedTimerScheduler[A](nativeScheduler, ref)).copy(committed = initialCommitted))

  /** Create the typed handle owned by this same serial cell; no projection or executor is added.
    * @return handle to this cell's state, ordinary FIFO and actual lifecycle
    */
  def committedRef[C, S, R]: CommittedWorkerRef[C, S, R] =
    new ThreadedCommittedRef[A, C, S, R](ref, () => state.get().committed.get)

  /** The context handed to this cell's behavior: its own handle, the system's scheduler and spawns through the owning system. */
  private val ctx: WorkerContext[A] = new WorkerContext[A] {
    def self: WorkerRef[A] = ref
    def scheduler: Scheduler = nativeScheduler
    def workerName: String = ThreadedWorkerCell.this.workerName
    def workerIndex: Int = ThreadedWorkerCell.this.workerIndex
    def groupDispatcher: Option[Dispatcher[A]] = dispatcherLookup()
    /** Spawn a child through the owning system, so the child shares its pool and shutdown.
      *
      * @param name worker name used in diagnostics
      * @param behavior initial behavior of the child
      * @param capacity mailbox capacity of the child
      * @param overflowPolicy what the child's mailbox does when it is full
      * @param failureHandler decides how a failure inside the child is handled
      * @return reference to the started child
      */
    def spawn[B](
        name: String,
        behavior: Behavior[B],
        capacity: Int,
        overflowPolicy: OverflowPolicy,
        failureHandler: Throwable => FailureDirective,
    ): WorkerRef[B] = {
      spawnFn(name, behavior, capacity, overflowPolicy, failureHandler)
    }
  }

  /** Schedule initialization on the owning worker batch. Self-sends during
    * setup remain queued until that setup installs the terminal behavior.
    * @return 1 when a first batch was scheduled, 0 when already scheduled
    */
  def start(): Int = trySchedule()

  /** One pool-scheduled batch. Overrides the external `Runnable` contract, so
    * this is the one deliberately `Unit`-returning entry point; the batch
    * outcome lives in `runBatch`'s count. Linkage failures, including failed
    * class initialization, stop this cell without invoking its restart policy.
    * Their original cause is retained in the terminal completion. Any other
    * escaping throwable stops the cell the same way, then propagates.
    */
  def run(): Unit = {
    val _ = stopOnEscape(terminalFailures.withTry(runBatch()).fold(failure => { completion.recordFailure(failure); doStop() }, identity))
  }

  /** Stop immediately, discarding queued messages. Returns 1 if this call
    * performed the stop.
    */
  def stop(): Int = Locks.runLocked(admissionLock) {
    if (stopping.compareAndSet(false, true)) {
      val _ = trySchedule()
      1
    } else {
      0
    }
  }

  /** Close admission and schedule a serial drain of both queued lanes.
    * @return 1 when a batch was scheduled, 0 when already scheduled or stopped
    */
  def drain(): Int = Locks.runLocked(admissionLock) {
    draining.set(true)
    trySchedule()
  }

  def isStopped: Boolean = completion.isPublished

  /** Run one batch: replacements, an admin burst, then data messages up to the
    * pool's throughput. Returns the number of messages processed.
    */
  private def runBatch(): Int = {
    initializeBehavior()
    if (stopped.get()) {
      0
    } else if (stopping.get()) {
      doStop()
    } else {
      applyPendingReplacement()
      val adminProcessed = drainAdminBurst()
      if (!stopped.get()) { applyPendingReplacement() }
      val dataProcessed = if (stopped.get()) { 0 } else { processMessageBatch(0, pool.throughput) }
      finishBatch()
      adminProcessed + dataProcessed
    }
  }

  /** Resolve setup once on the first batch, stopping safely when setup fails.
    * @return 1 when initialized live, 0 when stopped or previously initialized
    */
  private def initializeBehavior(): Int = {
    if (initialized.compareAndSet(false, true)) {
      Try(unwrapState(state.get(), initialBehavior)).fold(failure => { completion.recordFailure(failure); doStop() }, advanceTo)
    } else {
      0
    }
  }

  @tailrec
  private def processMessageBatch(processed: Int, limit: Int): Int = {
    if (processed >= limit || stopped.get() || stopping.get()) {
      processed
    } else {
      drainAdminBurst()
      if (!stopped.get()) { applyPendingReplacement() }
      if (stopped.get()) {
        processed
      } else {
        dequeueData() match {
          case Some(msg) =>
            processMessage(msg)
            processMessageBatch(processed + 1, limit)
          case None =>
            processed
        }
      }
    }
  }

  private def dequeueData(): Option[A] = Locks.runLocked(admissionLock) {
    val next = CaptureDataLane.dequeue(mailbox)
    if (next.isDefined) {
      terminalRemaining.get().foreach { remaining =>
        terminalRemaining.set(Some(remaining - 1))
        if (remaining == 1) terminalDequeued.set(true)
      }
    }
    next
  }

  /** Re-arm or finish after a batch. Returns 1 if another batch was scheduled. */
  private def finishBatch(): Int = {
    if (stopped.get()) {
      0
    } else if (stopping.get() || (draining.get() && mailbox.isEmpty && adminQueue.isEmpty)) {
      doStop()
      0
    } else {
      scheduled.set(false)
      if (!mailbox.isEmpty || !adminQueue.isEmpty || pendingBehavior.get().isDefined ||
          stopping.get() || draining.get()) {
        trySchedule()
      } else {
        0
      }
    }
  }

  /** Process queued admin messages up to the burst limit. Returns the count processed. */
  private def drainAdminBurst(): Int = {
    @tailrec
    def burst(processed: Int): Int = {
      if (processed >= adminBurstLimit || stopped.get() || stopping.get()) {
        processed
      } else {
        Option(adminQueue.poll()) match {
          case Some(msg) =>
            processMessage(msg)
            burst(processed + 1)
          case None =>
            processed
        }
      }
    }
    burst(0)
  }

  /** Swap in a pending replacement if one is queued. Returns 1 if a
    * replacement took effect (including one that stopped the worker).
    */
  private def applyPendingReplacement(): Int = {
    pendingBehavior.getAndSet(None) match {
      case Some(replacement) =>
        val _ = advanceTo(unwrapState(state.get().copy(signalHandlers = Nil), replacement))
        1
      case None =>
        0
    }
  }

  /** Run one message through the current behavior. Returns 1 while the
    * worker is still live afterwards.
    */
  private def processMessage(msg: A): Int = {
    terminalFailures.withTry(dispatchToBehavior(msg)).fold(
      failure => {
        requests.release(msg).foreach(_.fail(failure))
        if (state.get().committed.isDefined) {
          val _ = msg.asInstanceOf[CommittedRequest[?, ?]].notApplied(failure)
        }
        failure match {
          case _: LinkageError => completion.recordFailure(failure); doStop()
          case _ => handleFailure(failure)
        }
      },
      next => {
        val replies = requests.release(msg)
        if (next eq Behavior.UnhandledMarker) {
          replies.foreach(_.fail(new IllegalStateException(s"Worker $workerName did not handle the request")))
        }
        interpretResult(next)
      },
    )
  }

  private def dispatchToBehavior(msg: A): Behavior[A] = {
    val current = state.get()
    current.committed match {
      case Some(execution) =>
        val _ = execution.transition(msg, next => {
          state.set(current.copy(committed = Some(next)))
          1
        })
        Behavior.same
      case None => dispatchOrdinary(current.behavior, msg)
    }
  }

  private def dispatchOrdinary(behavior: Behavior[A], msg: A): Behavior[A] = {
    behavior match {
      case b: Behavior.Receive[A, WorkerContext[A]] @unchecked => b.handler(ctx, msg)
      case b: Behavior.ReceiveMessage[A @unchecked]            => b.handler(msg)
      case _                                                   => Behavior.unhandled
    }
  }

  /** Apply the failure directive for a handler crash. Returns 1 while the
    * worker survived (restart), 0 when the directive stopped it.
    */
  private def handleFailure(failure: Throwable): Int = {
    if (terminalDequeued.get()) completion.recordFailure(failure)
    failureHandler(failure) match {
      case FailureDirective.Stop =>
        completion.recordFailure(failure)
        doStop()
        0
      case FailureDirective.Restart =>
        val _ = state.get().timers.cancelActive()
        val fresh = WorkerCellState.initial(initialBehavior, new ThreadedTimerScheduler[A](nativeScheduler, ref))
          .copy(committed = state.get().committed)
        state.set(fresh)
        advanceTo(unwrapState(fresh, initialBehavior))
    }
  }

  /** Fold the handler's answer into the cell state. Returns 1 while the
    * worker is still live afterwards.
    */
  private def interpretResult(next: Behavior[A]): Int = {
    if ((next eq Behavior.SameMarker) || (next eq Behavior.UnhandledMarker)) {
      1
    } else if (next eq Behavior.StoppedMarker) {
      doStop()
      0
    } else {
      advanceTo(unwrapState(state.get(), next))
    }
  }

  /** Publish the next state snapshot. Returns 1 while the worker is live,
    * stopping it when the snapshot's behavior is terminal.
    */
  private def advanceTo(transition: CaptureTransition[A]): Int = {
    val next = transition.state
    val published = Locks.runLocked(admissionLock) {
      if (captureCustody.publish(next.captureScope) == 1) {
        state.set(next)
        if (!next.isStopped) transition.observations.foreach(captureCustody.observe)
        captureCustody.pruneFinishedScopes()
        true
      } else false
    }
    if (published) transition.observations.foreach(_.ticket.publishEvidence())
    if (!published) {
      completion.recordFailure(new IllegalStateException("a sealed capture scope cannot be reopened"))
      doStop()
      0
    } else if (next.isStopped) {
      next.behavior match {
        case failed: Behavior.FailedMarker => completion.recordReason(failed.reason)
        case failed: Behavior.FailedCauseMarker => completion.recordCause(failed.cause)
        case _ => 0
      }
      doStop()
      0
    } else {
      1
    }
  }

  /** Resolve behavior layers into a terminal program. Publish registered
    * signals before invoking inner factories, so failed setup can clean up
    * through the handlers already installed by its outer layers.
    */
  private def unwrapState(current: WorkerCellState[A], b: Behavior[A]): CaptureTransition[A] = {
    unwrapScoped(current, b, current.scopedSignalHandlers, Nil, current.scopedStopCleanups, Nil, Nil)
  }

  @tailrec
  private def unwrapScoped(current: WorkerCellState[A], b: Behavior[A],
      previous: List[PartialFunction[(WorkerContext[A], Signal), Behavior[A]]],
      candidate: List[PartialFunction[(WorkerContext[A], Signal), Behavior[A]]],
      previousStop: List[() => Try[?]], candidateStop: List[() => Try[?]],
      observations: List[CaptureObservation]): CaptureTransition[A] = {
    if (b eq Behavior.StoppedMarker) {
      CaptureTransition(current.copy(behavior = Behavior.stopped), observations)
    } else if ((b eq Behavior.SameMarker) || (b eq Behavior.UnhandledMarker)) {
      CaptureTransition(current, observations)
    } else {
      b match {
        case b: Behavior.Setup[A, WorkerContext[A]] @unchecked =>
          unwrapScoped(current, b.factory(ctx), previous, candidate, previousStop, candidateStop, observations)
        case b: Behavior.WithTimers[A @unchecked] =>
          unwrapScoped(current, b.factory(current.timers), previous, candidate, previousStop, candidateStop, observations)
        case b: Behavior.WithCaptureScope[A @unchecked] =>
          unwrapScoped(current.copy(captureScope = b.scope), b.behavior, previous, candidate, previousStop, candidateStop, observations)
        case b: Behavior.ObserveCapture[A @unchecked] =>
          unwrapScoped(current, b.behavior, previous, candidate, previousStop, candidateStop,
            CaptureObservation(b.ticket, b.source, b.outcome) :: observations)
        case b: Behavior.SelectCapture[A @unchecked] =>
          val reached = Locks.runLocked(admissionLock) { captureCustody.reach(b.ticket, b.scope) }
          b.ticket.publishEvidence()
          val branch = reached match {
            case CaptureReach.Reached => b.selected
            case CaptureReach.Refused => b.fallback
            case CaptureReach.Invalid => Behavior.failed[A]("capture selection has invalid custody")
          }
          unwrapScoped(current, branch, previous, candidate, previousStop, candidateStop, observations)
        case b: Behavior.WithSignalHandler[A, WorkerContext[A]] @unchecked =>
          val registered = current.copy(signalHandlers = b.handler :: current.signalHandlers)
          state.set(registered)
          unwrapScoped(registered, b.behavior, previous, candidate, previousStop, candidateStop, observations)
        case b: Behavior.WithScopedSignalHandler[A, WorkerContext[A]] @unchecked =>
          val pending = b.handler :: candidate
          val registered = current.copy(scopedSignalHandlers = pending ::: previous)
          state.set(registered)
          unwrapScoped(registered, b.behavior, previous, pending, previousStop, candidateStop, observations)
        case b: Behavior.WithScopedStopCleanup[A, ?] @unchecked =>
          val pending = b.cleanup :: candidateStop
          val registered = current.copy(scopedStopCleanups = pending ::: previousStop)
          state.set(registered)
          unwrapScoped(registered, b.behavior, previous, candidate, previousStop, pending, observations)
        case terminal =>
          val resolved = current.copy(behavior = terminal)
          CaptureTransition(if (resolved.isStopped) resolved
            else resolved.copy(scopedSignalHandlers = candidate, scopedStopCleanups = candidateStop), observations)
      }
    }
  }

  /** Enter the terminal state exactly once. Returns 1 if this call stopped
    * the worker, 0 if it was already stopped.
    */
  private def doStop(): Int = {
    if (Locks.runLocked(admissionLock) {
      if (stopped.compareAndSet(false, true)) { captureCustody.seal(); true } else false
    }) {
      val cleanup = firePostStop()
      val _ = state.get().timers.cancelActive()
      // Committed workers own a growable FIFO whose requests settle as discarded below; captured workers own a CapturedMailbox
      // whose physically drained receipts settle through custody. The two lanes never share one cell.
      val discarded =
        if (state.get().committed.isDefined)
          mailbox.drainAll() ++ Iterator.continually(Option(adminQueue.poll())).takeWhile(_.isDefined).flatten.toVector
        else Vector.empty
      val discardedTickets = CaptureDataLane.drainTickets(mailbox)
      adminQueue.clear()
      val (unavailable, scopes) = Locks.runLocked(admissionLock) {
        discardedTickets.foreach(captureCustody.discard)
        captureCustody.finishStop(cleanup, completion.hasFailure)
      }
      (discardedTickets ++ unavailable).distinct.foreach(_.publishEvidence())
      scopes.foreach(_.signalCleanup())
      val _ = completion.publish(terminalDequeued.get()) { outcome =>
        requests.failOutstanding(workerName, outcome) + (if (state.get().committed.isDefined) {
          discarded.map(message => message.asInstanceOf[CommittedRequest[?, ?]].discarded(outcome)).sum
        } else 0)
      }
      1
    } else {
      0
    }
  }

  /** Fire PostStop at every registered signal handler, recording handler
    * crashes, including linkage failures, into the completion outcome before
    * continuing cleanup. Returns actual cleanup quality without replacing an earlier cause.
    */
  private def firePostStop(): CaptureCleanup = {
    val snapshot = state.get()
    val cleanups = snapshot.scopedStopCleanups.map { cleanup =>
      catchingPromiscuously[Try[?]](classOf[Throwable]).withTry(cleanup()).flatten
        .fold(cause => { completion.recordCause(cause); false }, _ => true)
    }
    val signals = (snapshot.scopedSignalHandlers ::: snapshot.signalHandlers).map { handler =>
      terminalFailures.withTry {
        if (handler.isDefinedAt((ctx, Signal.PostStop))) {
          handler((ctx, Signal.PostStop))
          true
        } else {
          true
        }
      }.fold(failure => { completion.recordFailure(failure); false }, identity)
    }
    if (cleanups.forall(identity) && signals.forall(identity)) CaptureCleanup.Succeeded else CaptureCleanup.Failed
  }

  /** Submit this cell to the pool unless a batch is already pending. Returns
    * 1 if this call scheduled the batch.
    */
  private def trySchedule(): Int = {
    if (!stopped.get() && scheduled.compareAndSet(false, true)) {
      val submitted = new AtomicBoolean(false)
      scala.util.control.Exception.ultimately {
        if (!submitted.get()) scheduled.set(false)
      } {
        val accepted = pool.submit(this)
        submitted.set(accepted == 1)
        accepted
      }
    } else {
      0
    }
  }
}
