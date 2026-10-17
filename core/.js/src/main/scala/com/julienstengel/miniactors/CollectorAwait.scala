// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.concurrent.Future
import scala.util.{Failure, Try}

/** JavaScript cannot block its event loop to await the actual pending collector. */
private[miniactors] object CollectorAwait {
  /** Refuse only the actual positive pending blocking path; completed and nonpositive polls stay portable.
    * @param completion actual collector completion future, never awaited on this backend
    * @param timeoutMillis positive observation budget that requires unsupported blocking
    * @return the actual unsupported-blocking failure without cancelling the collector
    */
  def hasCompleted[A](completion: Future[A], timeoutMillis: Long): Try[Boolean] = {
    Failure(new UnsupportedOperationException("Pending Collector waits cannot block the JavaScript event loop"))
  }
}
