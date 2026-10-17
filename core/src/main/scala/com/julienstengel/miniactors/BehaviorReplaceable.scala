// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.annotation.unchecked.uncheckedVariance

/** Internal capability of refs whose cell supports behavior replacement.
  *
  * Platform cells mix this into the ref objects they hand out;
  * `WorkerSystem.replaceBehavior` pattern-matches for it. Kept separate from
  * [[WorkerRef]] so the public ref type never references `Behavior` — that
  * reference is what used to close the ref → behavior → context → ref cycle
  * in the class dependency graph.
  */
private[miniactors] trait BehaviorReplaceable[-A] {

  /** Atomically install a pending behavior replacement.
    *
    * The replacement is applied at the next batch boundary — not mid-handler,
    * not necessarily at call time. Mailbox contents (both lanes) are preserved
    * and will be processed under the new behavior. Existing timers survive
    * replacement; timer callbacks fire under the currently active behavior
    * at dispatch time. Multiple rapid calls collapse to last-write-wins.
    *
    * @return 1 if the replacement was installed, 0 if the worker is stopped
    */
  def installReplacement(newBehavior: Behavior[A @uncheckedVariance]): Int
}
