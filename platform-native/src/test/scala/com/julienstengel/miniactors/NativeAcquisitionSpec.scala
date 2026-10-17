// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.io.IOException
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Real timer-thread ownership on default-pool acquisition failure. The factory
  * throws before creating a pool, so these controls claim no partial-pool cleanup.
  */
class NativeAcquisitionSpec extends AnyFlatSpec with Matchers {

  private def failAcquisition(scheduler: NativeScheduler, failure: Throwable): Nothing = {
    val _ = new ThreadedWorkerSystem[NativePoolConfig, NativeWorkerPool](
      NativePoolConfig.blocking(1),
      _ => throw failure,
      scheduler,
    )
    throw new AssertionError("default-pool acquisition unexpectedly succeeded")
  }

  private def assertRollback(failure: Throwable): Unit = {
    val scheduler = new NativeScheduler()
    try {
      scheduler.hasTerminated(0L) shouldBe false
      val observed = intercept[Throwable] { failAcquisition(scheduler, failure) }
      observed should be theSameInstanceAs failure
      // Zero wait observes whether the constructor already finished the thread.
      // Waiting here would let an incomplete rollback falsely satisfy the test.
      scheduler.hasTerminated(0L) shouldBe true
    } finally {
      scheduler.shutdown()
      scheduler.hasTerminated(2000L) shouldBe true
    }
  }

  "Default-pool acquisition" should "finish the actual scheduler before rethrowing a nonfatal failure" in {
    assertRollback(new IOException("pool acquisition refused"))
  }

  it should "retain the identical linkage failure after physical scheduler rollback" in {
    assertRollback(new LinkageError("pool linkage refused"))
  }

  it should "retain the identical VM failure after physical scheduler rollback" in {
    assertRollback(new StackOverflowError("pool constructor overflow"))
  }

  it should "retain an interruption thrown by the factory without inventing an interrupt flag" in {
    Thread.currentThread().isInterrupted shouldBe false
    assertRollback(new InterruptedException("pool constructor interrupted"))
    Thread.currentThread().isInterrupted shouldBe false
  }

  it should "restore caller interruption after joining the actual scheduler" in {
    val scheduler = new NativeScheduler()
    val failure = new IOException("interrupted caller acquisition refused")
    try {
      scheduler.hasTerminated(0L) shouldBe false
      Thread.currentThread().interrupt()
      val observed = intercept[IOException] { failAcquisition(scheduler, failure) }
      observed should be theSameInstanceAs failure
      scheduler.hasTerminated(0L) shouldBe true
      Thread.currentThread().isInterrupted shouldBe true
    } finally {
      val _ = Thread.interrupted()
      scheduler.shutdown()
      scheduler.hasTerminated(2000L) shouldBe true
    }
  }

  it should "retain the original failure if cleanup throws after finishing the real scheduler" in {
    val cleanupFailure = new IOException("scheduler cleanup boundary failed")
    val scheduler = new NativeScheduler() {
      override def shutdown(): Int = {
        val result = super.shutdown()
        hasTerminated(2000L) shouldBe true
        if (result == 1) throw cleanupFailure else result
      }
    }
    val failure = new IOException("default pool refused")
    try {
      scheduler.hasTerminated(0L) shouldBe false
      val observed = intercept[IOException] { failAcquisition(scheduler, failure) }
      observed should be theSameInstanceAs failure
      observed.getSuppressed.toList shouldBe List(cleanupFailure)
      scheduler.hasTerminated(0L) shouldBe true
    } finally {
      // The red implementation never called shutdown; release its real resource
      // even when this regression assertion fails, without hiding that failure.
      try scheduler.shutdown()
      catch { case error: IOException if error eq cleanupFailure => () }
      scheduler.hasTerminated(2000L) shouldBe true
    }
  }
}
