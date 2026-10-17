// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.lang.ref.WeakReference

/** Opaque identity of one tracing lifetime, without retaining its application graph.
  * Use a fresh scope for each lifetime and keep its token alive while reporting it.
  * @param lifetime weak original lifetime identity
  * @tparam L caller's lifetime token type
  */
final class CaptureScope[L <: AnyRef] private (private val lifetime: WeakReference[L]) {
  /** Weak liveness is only a pruning condition for finished detached custody, never completion evidence. */
  private[miniactors] def isAlive: Boolean = Option(lifetime.get()).nonEmpty

  /** Compare the actual live referent without treating collection as completion.
    * @param candidate original lifetime token being checked
    * @return whether the weak identity still names that token
    */
  def isLifetime(candidate: L): Boolean = Option(lifetime.get()).exists(_ eq candidate)
}

object CaptureScope {
  /** Create a fresh weak identity before installing its owning behavior.
    * @param lifetime token whose graph must not be retained by capture receipts
    * @tparam L caller's lifetime token type
    * @return new opaque scope for this lifetime
    */
  def weak[L <: AnyRef](lifetime: L): CaptureScope[L] = new CaptureScope(new WeakReference(lifetime))
}
