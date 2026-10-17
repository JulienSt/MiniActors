// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.locks.ReentrantLock
import scala.util.Using

/** Lock-scoped execution without hand-written try/finally: the unlock rides on
  * `Using.resource`'s release path, so lock hygiene is guaranteed by the
  * standard library instead of repeated in every critical section.
  */
private[miniactors] object Locks {

  private given Using.Releasable[ReentrantLock] = lock => lock.unlock()

  /** Run `body` while holding `lock`, releasing it on every exit path. */
  def runLocked[T](lock: ReentrantLock)(body: => T): T = {
    lock.lock()
    Using.resource(lock)(_ => body)
  }
}
