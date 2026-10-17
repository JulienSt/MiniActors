// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.locks.Condition

/** Blocking boundaries supplied by each threaded platform. Native marks these
  * waits for its collector; JVM uses the JDK directly. Algorithms remain shared.
  */
private[miniactors] trait ThreadedWaits {
  def take(queue: LinkedBlockingQueue[Runnable]): Runnable
  def hasThreadTerminated(thread: Thread, timeoutMs: Long): Boolean
  def sleep(delayMs: Long): Long
  def hasAwaited(condition: Condition): Boolean
}
