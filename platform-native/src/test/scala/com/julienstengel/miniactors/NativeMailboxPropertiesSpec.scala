// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Model-based property check of the Native mailboxes under single-threaded
  * op sequences: random enqueue/dequeue interleavings run in lockstep against
  * an immutable reference model, and every step's result, size, and emptiness
  * must agree. NativeMailbox is checked across all three policies; the
  * lock-free ring across its supported RejectNew policy with the rounded-up
  * capacity the ring actually allocates. Concurrency is exercised separately
  * by the saturation suite — these properties pin the sequential semantics.
  */
class NativeMailboxPropertiesSpec extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks {

  private sealed trait Op
  private case class Enq(value: Int) extends Op
  private case object Deq extends Op

  private val genOps: Gen[List[Op]] = Gen.listOf(Gen.oneOf(
    Gen.choose(0, 1000).map(Enq.apply),
    Gen.const(Deq),
  ))

  private def modelEnqueue(model: Vector[Int], value: Int, capacity: Int, policy: OverflowPolicy): (Vector[Int], SendResult) = {
    if (model.size < capacity) {
      (model :+ value, SendResult.Enqueued)
    } else {
      policy match {
        case OverflowPolicy.RejectNew  => (model, SendResult.RejectedFull)
        case OverflowPolicy.DropOldest => (model.drop(1) :+ value, SendResult.DroppedByPolicy)
        case OverflowPolicy.DropNewest => (model.init :+ value, SendResult.DroppedByPolicy)
      }
    }
  }

  private def checkAgainstModel(mailbox: Mailbox[Int], capacity: Int, policy: OverflowPolicy, ops: List[Op]): Unit = {
    val finalModel = ops.foldLeft(Vector.empty[Int]) { (model, op) =>
      op match {
        case Enq(value) =>
          val (nextModel, expected) = modelEnqueue(model, value, capacity, policy)
          mailbox.enqueue(value) shouldBe expected
          mailbox.size shouldBe nextModel.size
          nextModel
        case Deq =>
          mailbox.dequeue() shouldBe model.headOption
          model.drop(1)
      }
    }
    mailbox.isEmpty shouldBe finalModel.isEmpty
    mailbox.drainAll() shouldBe finalModel
    mailbox.isEmpty shouldBe true
  }

  "NativeMailbox" should "agree with the reference model under RejectNew" in {
    forAll(Gen.choose(1, 8), genOps) { (capacity, ops) =>
      checkAgainstModel(new NativeMailbox[Int](capacity, OverflowPolicy.RejectNew), capacity, OverflowPolicy.RejectNew, ops)
    }
  }

  it should "agree with the reference model under DropOldest" in {
    forAll(Gen.choose(1, 8), genOps) { (capacity, ops) =>
      checkAgainstModel(new NativeMailbox[Int](capacity, OverflowPolicy.DropOldest), capacity, OverflowPolicy.DropOldest, ops)
    }
  }

  it should "agree with the reference model under DropNewest" in {
    forAll(Gen.choose(1, 8), genOps) { (capacity, ops) =>
      checkAgainstModel(new NativeMailbox[Int](capacity, OverflowPolicy.DropNewest), capacity, OverflowPolicy.DropNewest, ops)
    }
  }

  "LockFreeMailbox" should "agree with the reference model at its rounded-up capacity" in {
    forAll(Gen.choose(1, 8), genOps) { (requested, ops) =>
      // Mirror of LockFreeMailbox.apply: rounded up with the Vyukov floor of 2
      // (shrinking may drive `requested` below the generator range on purpose).
      val rounded = math.max(2, LockFreeMailbox.roundUpToPowerOf2(requested))
      checkAgainstModel(LockFreeMailbox[Int](requested), rounded, OverflowPolicy.RejectNew, ops)
    }
  }

  "roundUpToPowerOf2" should "produce a positive power of two for EVERY input, minimal below the saturation point" in {
    forAll(Gen.choose(Int.MinValue, Int.MaxValue)) { n =>
      val rounded = LockFreeMailbox.roundUpToPowerOf2(n)
      rounded should be > 0
      (rounded & (rounded - 1)) shouldBe 0
      if (n >= 2 && n <= (1 << 30)) {
        rounded should be >= n
        (rounded.toLong / 2) should be < n.toLong
      }
    }
  }
}
