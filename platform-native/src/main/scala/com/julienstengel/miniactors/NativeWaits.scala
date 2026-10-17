// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.locks.Condition
import scala.scalanative.unsafe.blocking

/** Native collector-aware waits used by the shared threaded runtime. */
private[miniactors] object NativeWaits extends ThreadedWaits {
  @blocking
  def take(queue: LinkedBlockingQueue[Runnable]): Runnable = queue.take()
  @blocking
  /** Join the thread within the timeout.
    * @return true when the thread has ended after the join
    */
  def hasThreadTerminated(thread: Thread, timeoutMs: Long): Boolean = {
    thread.join(timeoutMs)
    !thread.isAlive
  }
  @blocking
  /** Suspend this thread for the requested duration.
    * @return requested milliseconds after the sleep completes
    */
  def sleep(delayMs: Long): Long = {
    Thread.sleep(delayMs)
    delayMs
  }
  @blocking
  /** Await a condition signal while the caller holds its lock.
    * @return true once the blocking wait completes
    */
  def hasAwaited(condition: Condition): Boolean = {
    condition.await()
    true
  }
}
