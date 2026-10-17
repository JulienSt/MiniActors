// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the prewarming hand-off and the capacity rounding the ring relies on:
  * `take` must yield a usable mailbox typed to the caller plus an independent
  * next generation, and requested capacities always round up to the power of
  * two the mask-based indexing needs.
  */
class LockFreeMailboxPrewarmSpec extends AnyFlatSpec with Matchers {

  "LockFreeMailbox.prewarmed" should "hand out a working mailbox and an independent successor" in {
    val first = LockFreeMailbox.prewarmed[String](requestedCapacity = 8)
    val (mailbox, next) = first.take

    mailbox.enqueue("hello") shouldBe SendResult.Enqueued
    mailbox.dequeue() shouldBe Some("hello")

    val (successor, _) = next.take
    successor.enqueue("next") shouldBe SendResult.Enqueued
    // The generations are separate rings: draining one must not affect the other.
    mailbox.dequeue() shouldBe None
    successor.dequeue() shouldBe Some("next")
  }

  it should "enforce the Vyukov floor: a capacity-1 request yields a working two-slot ring" in {
    val mailbox = LockFreeMailbox[Int](1)
    mailbox.capacity shouldBe 2
    mailbox.enqueue(1) shouldBe SendResult.Enqueued
    mailbox.enqueue(2) shouldBe SendResult.Enqueued
    // The third message must be rejected, never overwrite an unconsumed slot.
    mailbox.enqueue(3) shouldBe SendResult.RejectedFull
    mailbox.dequeue() shouldBe Some(1)
    mailbox.dequeue() shouldBe Some(2)
    mailbox.dequeue() shouldBe None
  }

  it should "preserve the requested capacity across generations" in {
    val first = LockFreeMailbox.prewarmed[Int](requestedCapacity = 5)
    val (mailbox, next) = first.take
    // 5 rounds up to the ring's power-of-two capacity.
    mailbox.capacity shouldBe 8
    next.requestedCapacity shouldBe 5
  }

  "roundUpToPowerOf2" should "round any request up to the next power of two" in {
    LockFreeMailbox.roundUpToPowerOf2(1) shouldBe 1
    LockFreeMailbox.roundUpToPowerOf2(2) shouldBe 2
    LockFreeMailbox.roundUpToPowerOf2(3) shouldBe 4
    LockFreeMailbox.roundUpToPowerOf2(8) shouldBe 8
    LockFreeMailbox.roundUpToPowerOf2(9) shouldBe 16
    LockFreeMailbox.roundUpToPowerOf2(1000) shouldBe 1024
  }

  it should "clamp non-positive requests to the minimum ring size" in {
    LockFreeMailbox.roundUpToPowerOf2(0) shouldBe 1
    LockFreeMailbox.roundUpToPowerOf2(-5) shouldBe 1
  }

  it should "saturate at 2^30 instead of overflowing for gigantic requests" in {
    // highestOneBit(2^30) << 1 overflows Int into MinValue; a negative ring
    // capacity would crash the constructor with NegativeArraySizeException
    // deep below the WorkerConfig validation that already passed.
    val justOverLargestPower = (1 << 30) + 1
    LockFreeMailbox.roundUpToPowerOf2(justOverLargestPower) should be > 0
    LockFreeMailbox.roundUpToPowerOf2(justOverLargestPower) shouldBe (1 << 30)
    LockFreeMailbox.roundUpToPowerOf2(Int.MaxValue) shouldBe (1 << 30)
  }
}
