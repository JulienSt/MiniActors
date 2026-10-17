// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicLong
import scala.annotation.tailrec

/** Saturating identity allocation; the initial position is injectable only in framework tests. */
private[miniactors] final class WorkerAddressSequence(lastIssued: Long) {
  private val current = new AtomicLong(lastIssued)

  /** Atomically issue the next positive word, retrying concurrent claims.
    * Exhaustion is permanent: the maximum word is issued once and never wraps.
    * @return a fresh word or the explicit exhausted outcome
    */
  @tailrec
  def next(): Either[AddressFailure, Long] = {
    val before = current.get()
    if (before == Long.MaxValue) Left(AddressFailure.Exhausted)
    else if (current.compareAndSet(before, before + 1L)) Right(before + 1L)
    else next()
  }
}
