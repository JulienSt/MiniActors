// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual cell-owned ref with a nonblocking read of its immutable committed payload.
  * The receive program is fixed; only the ordinary FIFO admits commands.
  * @tparam A command type
  * @tparam S immutable committed payload type
  * @tparam R operation result type
  */
trait CommittedWorkerRef[A, S, R] {
  /** Acquire the actual current payload without sending, starting, or projecting work.
    * After Applied this returns its successor or a later committed payload.
    * Stopping retains the final payload; callers must keep their object graphs immutable.
    * @return initial payload before the first commit, latest committed payload afterward
    */
  def readCommitted: S

  /** Claim and enqueue one actual request, preserving its receipt on duplicate sends.
    * A scheduling interruption can escape after enqueue; retain the receipt before calling.
    * @param request single-use command with its preallocated receipt
    * @return actual admission, rejection, or AlreadySubmitted without altering the first receipt
    */
  def send(request: CommittedRequest[A, R]): CommittedAdmission

  /** Append the final ordinary command and seal the real worker's admission.
    * Unsupported backends reject honestly; acceptance still requires receipt and completion observation.
    * @param request single-use final command
    * @return actual admission, backend rejection, or unchanged duplicate evidence
    */
  def sealWithTerminal(request: CommittedRequest[A, R]): CommittedAdmission

  /** Read actual worker cleanup completion; None means pending.
    * @return actual completion, including Unsupported on a backend without lifecycle receipts
    */
  def pollCompletion: Option[WorkerCompletion]

  /** Observe actual cleanup completion within the existing worker lifecycle contract.
    * @param timeoutMillis maximum observation budget in milliseconds
    * @return actual lifecycle completion or pending
    */
  def awaitCompletion(timeoutMillis: Long): Option[WorkerCompletion]

  /** Stable name of this actual cell.
    * @return worker name
    */
  def name: String
}
