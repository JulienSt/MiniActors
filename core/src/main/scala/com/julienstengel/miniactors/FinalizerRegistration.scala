// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** Immutable revision capability for a logical allocation managed by the current worker.
  *
  * Creating a registration only offers a cleanup callback; ownership begins after a successful Install. Adopt must return a new
  * revision for the same key without invoking the previous callback. Constructors remain private so callers cannot manufacture a
  * current revision. JS finalizes the latest accepted view when its generation stops or is retired before restart; a stale
  * context cannot claim a new allocation for the following generation. Explicit Retire consumes the exact current capability;
  * repeats can only observe its real cached result. JVM and Native remain explicitly Unsupported.
  *
  * @param key
  *   stable observation identity shared by revisions of this obligation
  * @param revision
  *   revision checked by the owning runtime before an update
  * @param cleanup
  *   callback for the resource view represented by this revision
  * @tparam R
  *   actual cleanup result type
  */
final class FinalizerRegistration[R] private[miniactors] (
    val key: WorkerFinalizer[R],
    private[miniactors] val revision: Long,
    private[miniactors] val cleanup: () => R
) {
    private[miniactors] def finish(owner: FinalizerOwner): Option[Try[R]] = key.finish(owner, revision, cleanup)
}

object FinalizerRegistration {

    /** Offer cleanup for a newly acquired logical allocation without running it.
      *
      * A new key must not be allocated for each immutable view of the same resource; those views use Adopt on the installed
      * registration instead.
      *
      * @param cleanup
      *   callback for the initial resource view
      * @tparam R
      *   actual cleanup result type
      * @return
      *   uninstalled revision capability with a fresh logical identity
      */
    def apply[R](cleanup: () => R): FinalizerRegistration[R] =
        new FinalizerRegistration(new WorkerFinalizer[R](), 0L, cleanup)
}
