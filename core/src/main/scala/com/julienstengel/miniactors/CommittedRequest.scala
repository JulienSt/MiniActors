// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicBoolean

/** Single-use actual command envelope. Retain its separate receipt before sending.
  * Duplicate sends refuse admission and leave the original receipt unchanged.
  * The receipt does not retain this envelope or its command.
  * @param command command evaluated by the actual serial worker
  * @tparam A command type
  * @tparam R operation result type
  */
final class CommittedRequest[A, R] private (val command: A) {
  private val claimed = new AtomicBoolean(false)
  private val outcome = new OneShotCommitReceipt[R]

  /** The read-only operation evidence, available before a potentially interrupted send.
    * @return this command's single permanent receipt
    */
  val receipt: CommitReceipt[R] = outcome

  private[miniactors] def canSubmitOnce(): Boolean = claimed.compareAndSet(false, true)
  private[miniactors] def applied(result: R): Int = outcome.complete(CommitOutcome.Applied(result))
  private[miniactors] def notApplied(cause: Throwable): Int = outcome.complete(CommitOutcome.NotApplied(cause))
  private[miniactors] def discarded(completion: WorkerCompletion): Int = outcome.complete(CommitOutcome.Discarded(completion))
  private[miniactors] def rejected(admission: SendResult): Int = outcome.complete(CommitOutcome.Rejected(admission))
}

object CommittedRequest {
  /** Prepare a single command and its receipt without admitting or starting work.
    * @param command actual command for one send attempt
    * @tparam A command type
    * @tparam R operation result type
    * @return single-use envelope whose receipt can be retained before send
    */
  def apply[A, R](command: A): CommittedRequest[A, R] = new CommittedRequest(command)
}
