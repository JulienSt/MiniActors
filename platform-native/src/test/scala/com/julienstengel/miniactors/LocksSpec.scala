// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.locks.ReentrantLock
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the lock-scope helper's release guarantee: the lock is free again
  * after every exit path — normal return AND a throwing body — because a lock
  * leaked on the exception path would deadlock the scheduler's next wait.
  */
class LocksSpec extends AnyFlatSpec with Matchers {

  "Locks.runLocked" should "return the body's value and release the lock" in {
    val lock = new ReentrantLock()
    val result = Locks.runLocked(lock) { 41 + 1 }
    result shouldBe 42
    lock.isLocked shouldBe false
  }

  it should "release the lock when the body throws" in {
    val lock = new ReentrantLock()
    an[IllegalStateException] should be thrownBy {
      Locks.runLocked(lock) { throw new IllegalStateException("boom") }
    }
    lock.isLocked shouldBe false
    // The next acquisition must succeed immediately — nothing leaked.
    lock.tryLock() shouldBe true
    lock.unlock()
  }

  it should "hold the lock while the body runs" in {
    val lock = new ReentrantLock()
    val heldInside = Locks.runLocked(lock) { lock.isHeldByCurrentThread }
    heldInside shouldBe true
  }

  it should "support reentrant nesting like the underlying lock" in {
    val lock = new ReentrantLock()
    val nested = Locks.runLocked(lock) {
      Locks.runLocked(lock) { "inner" }
    }
    nested shouldBe "inner"
    lock.isLocked shouldBe false
  }
}
