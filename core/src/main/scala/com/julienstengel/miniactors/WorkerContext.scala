// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Per-message capability handed to a worker's behavior: its own identity, the shared scheduler, and the ability to spawn
  * children.
  *
  * A cell supplies this context on its own processing thread; JS creates a fresh instance for each restarting generation. A
  * behavior must not hand it off to another thread or worker, since `self`/`workerName`/`workerIndex` describe its actual owner,
  * not whichever one ends up holding the reference. `groupDispatcher` is `None` for a worker spawned via `spawnSingle` and `Some`
  * for one spawned as part of a `spawnGroup` batch, so a group member can route to its own siblings.
  *
  * @tparam A
  *   type of messages handled by the worker that owns this context
  */
trait WorkerContext[A] {

    /** Reference for sending messages back to the current worker.
      *
      * @return
      *   this worker's send-side handle
      */
    def self: WorkerRef[A]

    /** Scheduler shared by workers in this runtime.
      *
      * @return
      *   system-wide timer scheduler
      */
    def scheduler: Scheduler

    /** Name assigned to the current worker.
      *
      * @return
      *   stable worker name
      */
    def workerName: String

    /** Position assigned to the current worker within its spawn group.
      *
      * @return
      *   group position, or `0` for a standalone worker
      */
    def workerIndex: Int

    /** Dispatcher for this worker's siblings when it belongs to a group.
      *
      * @return
      *   `Some` for a group member, or `None` for a standalone worker
      */
    def groupDispatcher: Option[Dispatcher[A]]

    /** Install or update cleanup for this worker generation before later failable work.
      *
      * An accepted Adopt retains the logical key and replaces its callback without releasing the obsolete immutable view. The
      * default is an explicit Unsupported scaffold: no runtime ownership or completion is claimed until this operation is
      * implemented. On JS, an accepted generation is retired before restart initialization or stop; a context retained from that
      * generation cannot install into the next owner. Retire specifies actual consumption before invoking cleanup, an InProgress
      * response during that invocation and a cached Completed result for its exact retired capability, including after stop. Only
      * that existing retirement observation remains available after stop; it cannot install or adopt another resource. Existing
      * accumulated receiveSignal handlers remain unchanged. JS RetireWith replaces and consumes the latest view before invoking
      * its callback, so a reentrant stop cannot dispose the predecessor or repeat the latest view. Its returned retired
      * capability is the only revision accepted for cached Retire reads; stopped RetireWith cannot acquire or update ownership.
      *
      * @param expected
      *   fresh Install offer, current Adopt/RetireWith revision or exact current/retired capability for Retire
      * @param transition
      *   synchronous ownership change requested by this worker
      * @tparam R
      *   actual cleanup result type
      * @return
      *   accepted revision, actual retirement observation, or an explicit refusal without invoking cleanup
      */
    def transitionFinalizer[R](
        expected: FinalizerRegistration[R],
        transition: FinalizerTransition[R]
    ): FinalizationOutcome[R] = FinalizationOutcome.Rejected(FinalizerRejection.Unsupported)

    /** Spawn a child worker as a standalone sibling in the same runtime, with its own mailbox and failure policy independent of
      * this worker's.
      *
      * The child is not tied to this worker's lifecycle — stopping this worker does not stop the child — and a crash in the
      * child's handler is decided solely by the child's own `failureHandler`, never propagated back here. On JS, an initializer
      * failure resolved as Stop also belongs to that child: current cleanup is attempted and its actual per-key Try is published
      * before this call returns the stopped child ref. On Restart, the failed generation is finalized before a fresh initializer
      * is scheduled for a later JS timer batch, including synchronous dispatch. Data and admin messages remain queued until that
      * factory succeeds; a live ref returned while retry is pending is not a readiness receipt. A rejected spawn before startup
      * acquires nothing.
      *
      * @return
      *   a ref for sending directly to the newly spawned worker
      * @param name
      *   stable name assigned to the child
      * @param behavior
      *   initial behavior installed on the child
      * @param capacity
      *   maximum number of queued data messages
      * @param overflowPolicy
      *   result policy when the child's data lane is full
      * @param failureHandler
      *   directive applied to the child's message failure, and on JS also its initial factory failure
      * @tparam B
      *   type of messages handled by the child
      */
    def spawn[B](
        name: String,
        behavior: Behavior[B],
        capacity: Int = 64,
        overflowPolicy: OverflowPolicy = OverflowPolicy.RejectNew,
        failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop
    ): WorkerRef[B]
}
