// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.concurrent.{Await, Future}
import scala.concurrent.duration.DurationLong
import scala.util.Try

/** Actual blocking boundary for the threaded Collector, shared by read-only commit receipts. */
private[miniactors] object CollectorAwait {
  /** Await this real future within the supplied budget; callers preserve original interruption semantics.
    * @param completion actual collector completion future
    * @param timeoutMillis maximum waiting budget in milliseconds
    * @return true after completion, or the actual nonfatal waiting failure
    */
  def hasCompleted[A](completion: Future[A], timeoutMillis: Long): Try[Boolean] = {
    Try(Await.ready(completion, timeoutMillis.millis)).map(_ => true)
  }
}
