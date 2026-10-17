// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.concurrent.{Await, Promise, TimeoutException}
import scala.concurrent.duration.Duration
import scala.util.control.Exception.catchingPromiscuously

/** Private completion source: observers can block on an existing deadline, never install callbacks. */
private[miniactors] final class CaptureSignal {
  private val source = Promise[Unit]()

  /** Publish outside runtime coordination locks.
    * @return whether this call completed the genuine source
    */
  def complete(): CaptureUpdate = if (source.trySuccess(())) CaptureUpdate.Recorded else CaptureUpdate.Unchanged

  /** Await this source under the caller's original absolute monotonic deadline.
    * @param deadlineNanos existing absolute System.nanoTime deadline
    * @return actual completion, false for timeout or interruption
    */
  def hasCompleted(deadlineNanos: Long): Boolean = {
    catchingPromiscuously[Boolean](classOf[TimeoutException], classOf[InterruptedException]).withTry {
      val _ = Await.ready(source.future, Duration.fromNanos(math.max(0L, deadlineNanos - System.nanoTime())))
      true
    }.fold(cause => {
      if (cause.isInstanceOf[InterruptedException]) Thread.currentThread().interrupt()
      false
    }, identity)
  }
}
