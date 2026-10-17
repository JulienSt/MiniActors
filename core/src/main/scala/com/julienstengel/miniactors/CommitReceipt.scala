// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** Read-only, one-shot evidence for one actual committed request.
  * Pending observation or interrupted waiting never cancels an admitted operation.
  * @tparam R result of an applied transition
  */
trait CommitReceipt[+R] {
  /** Observe the terminal outcome without waiting or starting a worker.
    * @return None until this actual operation settles
    */
  def poll: Option[CommitOutcome[R]]

  /** Observe completion using Collector's bounded wait and interruption contract.
    * JavaScript rejects a positive pending blocking wait; a nonpositive budget polls.
    * @param timeoutMillis maximum waiting budget in milliseconds
    * @return actual completion predicate or original waiting failure
    */
  def hasCompleted(timeoutMillis: Long): Try[Boolean]
}
