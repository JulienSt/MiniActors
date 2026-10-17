// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference

import scala.util.Try

/** Observation of one logical cleanup obligation, independent of immutable resource views.
  *
  * A successful adoption keeps this identity while replacing the callback associated with it. Completion means that actual
  * cleanup returned or failed, not that a message was admitted or that the whole worker terminated. A supporting JS worker
  * publishes the actual Try only after explicit Retire, stop or generation retirement invokes its current cleanup. The key keeps
  * one consumed revision and its Running/Completed state; it retains no worker, callback history or resource view. Unsupported
  * runtimes leave this observation empty.
  *
  * @tparam R
  *   result returned by the actual cleanup callback
  */
final class WorkerFinalizer[R] private[miniactors] () {
    private val owner      = new AtomicReference[Option[FinalizerOwner]](None)
    private val retirement = new AtomicReference[Option[FinalizerRetirement[R]]](None)

    /** Observe the actual cleanup attempt without starting or repeating it.
      *
      * The result retains the original cleanup exception independently of any handler failure. It stays empty before and during
      * the cleanup callback, so a stop request or an in-progress callback cannot be mistaken for completed resource release.
      *
      * @return
      *   completed cleanup result, or None before actual completion
      */
    def pollFinalization: Option[Try[R]] =
        retirement.get().collect { case FinalizerRetirement.Completed(_, result) => result }

    private[miniactors] def claim(candidate: FinalizerOwner): FinalizerClaim =
        if(owner.compareAndSet(None, Some(candidate))) FinalizerClaim.Claimed else FinalizerClaim.Unavailable

    /** Read only the consumed revision belonging to this generation. The key returns its actual private retirement state;
      * converting that observation into a public capability result belongs to the owning runtime, so the key never depends on
      * registration objects or retains their cleanup callbacks. A different owner or revision receives no state.
      *
      * @param candidate
      *   generation token captured by the requesting context
      * @param revision
      *   exact consumed immutable resource view requested by the caller
      * @return
      *   the actual matching Running/Completed state, or None without invoking any callback
      */
    private[miniactors] def observeRetirement(
        candidate: FinalizerOwner,
        revision: Long
    ): Option[FinalizerRetirement[R]] =
        if(!owner.get().exists(current => current eq candidate)) None
        else {
            retirement.get().filter {
                case FinalizerRetirement.Running(current)      => current == revision
                case FinalizerRetirement.Completed(current, _) => current == revision
            }
        }

    /** Claim physical cleanup only after its registration was consumed from the owning generation's active set. Running records
      * the exact revision before callback code can reenter the runtime; the actual Try replaces it only after execution finishes.
      * Repeating an already completed revision reads its cached result, while a foreign owner or revision invokes nothing. The
      * Try retains the identical NonFatal cleanup exception independently of the worker's primary failure.
      *
      * @param candidate
      *   generation token which consumed the active registration
      * @param revision
      *   consumed immutable resource view, retained as the only retirement revision
      * @param cleanup
      *   actual callback from that consumed registration, never stored on the key
      * @return
      *   the actual completed Try, or None for an unowned, stale or still-running invocation
      */
    private[miniactors] def finish(candidate: FinalizerOwner, revision: Long, cleanup: () => R): Option[Try[R]] =
        if(!owner.get().exists(current => current eq candidate)) None
        else if(retirement.compareAndSet(None, Some(FinalizerRetirement.Running(revision)))) {
            val completed = Try(cleanup())
            retirement.set(Some(FinalizerRetirement.Completed(revision, completed)))
            Some(completed)
        } else {
            retirement.get().collect {
                case FinalizerRetirement.Completed(current, result) if current == revision => result
            }
        }
}
