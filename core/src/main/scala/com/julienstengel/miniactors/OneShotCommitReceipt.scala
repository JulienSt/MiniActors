// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicBoolean
import scala.util.Try

/** Private one-shot settlement authority; the public receipt never exposes its Collector.
  * @tparam R applied result type
  */
private[miniactors] final class OneShotCommitReceipt[R] extends CommitReceipt[R] {
  private val result = Collector[CommitOutcome[R]](1)
  private val settled = new AtomicBoolean(false)

  def poll: Option[CommitOutcome[R]] = result.successes.headOption
  def hasCompleted(timeoutMillis: Long): Try[Boolean] = result.hasCompleted(timeoutMillis)

  /** Retain the first actual terminal outcome without overwriting an earlier commit.
    * @param outcome actual operation evidence
    * @return one for the first settlement, zero when already settled
    */
  def complete(outcome: CommitOutcome[R]): Int = {
    if (settled.compareAndSet(false, true)) {
      val _ = result.succeed(outcome)
      1
    } else 0
  }
}
