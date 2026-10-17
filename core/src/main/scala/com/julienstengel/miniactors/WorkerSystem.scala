// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Root handle of a platform's actor runtime: spawns workers, owns the shared scheduler, and drives shutdown. Each platform (JVM,
  * JS, Native) provides one implementation; consumers program against this trait so a behavior runs unchanged on every platform.
  */
trait WorkerSystem {

    /** The system-wide timer scheduler workers and external code share.
      *
      * @return
      *   scheduler whose timers deliver through worker references
      */
    def scheduler: Scheduler

    /** Initiate shutdown in the given mode.
      *
      * @return
      *   1 if this call initiated the shutdown, 0 if the system was already shutting down (the mode of the first call wins)
      * @param mode
      *   shutdown policy applied when this call wins the transition
      */
    def shutdown(mode: ShutdownMode): Int

    /** Block (JVM/Native) or poll (JS) to check whether all workers have stopped.
      *
      * @param timeoutMs
      *   maximum wait or poll duration in milliseconds
      * @return
      *   true if every worker and scheduler terminated within the timeout
      */
    def hasTerminated(timeoutMs: Long): Boolean

    /** True once shutdown has been initiated, so callers can stop admitting work.
      *
      * @return
      *   whether this system has begun shutdown
      */
    def isShutdown: Boolean

    /** Spawn a routed group of identically-behaved workers.
      *
      * @param config
      *   names, sizes, mailbox policy, and failure policy for the group
      * @param behavior
      *   behavior installed on each worker
      * @tparam A
      *   type of messages handled by each worker
      * @return
      *   dispatcher that routes messages across the spawned group
      */
    def spawnGroup[A](
        config: WorkerConfig,
        behavior: Behavior[A]
    ): Dispatcher[A]

    /** Spawn one worker with its own mailbox.
      *
      * On JS, the first factory attempt executes before this call returns. A NonFatal initializer failure reaches that worker's
      * own policy. Stop attempts current cleanup before returning the actual stopped ref; Restart finalizes the failed generation
      * before scheduling a fresh attempt in a later timer batch. Pending data and admin messages wait for successful
      * initialization. Per-key Try records cleanup failures separately from the primary error; a live ref returned during retry
      * does not claim readiness. Pre-start refusal runs neither the factory nor its offered cleanup.
      *
      * @param name
      *   stable name assigned to the worker
      * @param capacity
      *   maximum number of data-lane messages retained
      * @param overflowPolicy
      *   result policy when the data lane has no room
      * @param behavior
      *   initial behavior for the worker
      * @param failureHandler
      *   directive applied when a message handler throws; JS also routes its initial factory failure here
      * @param adminBurstLimit
      *   maximum admin messages processed before yielding
      * @tparam A
      *   type of messages handled by the worker
      * @return
      *   reference used to send messages to the worker
      */
    def spawnSingle[A](
        name: String,
        capacity: Int,
        overflowPolicy: OverflowPolicy,
        behavior: Behavior[A],
        failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
        adminBurstLimit: Int = 16
    ): WorkerRef[A]

    /** Spawn one worker with a dynamically growing ordinary FIFO. No configured backlog limit rejects or evicts messages;
      * allocation and runtime failures remain failures. Sends never wait for a handler to consume capacity. Lifecycle admission,
      * failure and shutdown retain the platform's existing worker guarantees. A read message on this same lane fences earlier
      * accepted messages.
      *
      * @param name
      *   nonempty stable name assigned to the worker
      * @param behavior
      *   initial behavior for the worker
      * @param failureHandler
      *   directive applied when a message handler throws
      * @param adminBurstLimit
      *   positive maximum admin messages processed before yielding
      * @tparam A
      *   type of messages handled by the worker
      * @return
      *   reference used to send ordinary FIFO messages
      */
    def spawnGrowableSingle[A](
        name: String,
        behavior: Behavior[A],
        failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
        adminBurstLimit: Int = 16
    ): WorkerRef[A]

    /** Spawn a serial worker with a growable FIFO and directly readable immutable state. Results settle after actual publication,
      * never merely after enqueueing. Restart preserves the latest committed payload and fresh timers; the receive program remains
      * fixed.
      *
      * @param name
      *   nonempty stable worker name
      * @param initial
      *   initial immutable payload, retained only until superseded
      * @param receive
      *   state-independent program computing complete successors and operation results
      * @param failureHandler
      *   actual handler-failure supervision directive
      * @param adminBurstLimit
      *   positive maximum administrative burst
      * @tparam A
      *   command type
      * @tparam S
      *   immutable payload type
      * @tparam R
      *   operation result type
      * @return
      *   actual worker ref with read-only current state and single-use operation receipts
      */
    def spawnCommittedSingle[A, S, R](
        name: String,
        initial: S,
        receive: (S, A) => CommittedTransition[S, R],
        failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
        adminBurstLimit: Int = 16
    ): CommittedWorkerRef[A, S, R]

    /** Install a pending behavior replacement on the worker behind `ref`.
      *
      * Applied at the next batch boundary; mailbox contents and timers survive, rapid calls collapse to last-write-wins. Returns
      * 0 when the worker is stopped or the ref does not belong to a live cell (for example `WorkerRef.dead`). Lives on the system
      * instead of the ref so [[WorkerRef]] never references `Behavior` — see [[BehaviorReplaceable]].
      *
      * @param ref
      *   reference to the worker that should change behavior
      * @param newBehavior
      *   replacement installed at the next batch boundary
      * @tparam A
      *   message type handled by both behaviors
      * @return
      *   `1` if the replacement was accepted, or `0` if no live cell owns the ref
      */
    def replaceBehavior[A](ref: WorkerRef[A], newBehavior: Behavior[A]): Int =
        ref match {
            case host: BehaviorReplaceable[A @unchecked] => host.installReplacement(newBehavior)
            case _                                       => 0
        }
}
