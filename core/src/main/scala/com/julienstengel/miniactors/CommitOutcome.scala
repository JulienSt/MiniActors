// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** One terminal operation outcome; admission alone never implies application.
  * @tparam R result of an applied transition
  */
enum CommitOutcome[+R] {
  /** The successor was published before this result became observable. */
  case Applied(result: R)
  /** The handler failed before publishing a successor. */
  case NotApplied(cause: Throwable)
  /** This queued request was actually removed during worker stopping. */
  case Discarded(completion: WorkerCompletion)
  /** The original send refused admission. */
  case Rejected(admission: SendResult)
}
