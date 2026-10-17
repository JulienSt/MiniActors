// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.collection.mutable.ArrayDeque
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class MailboxSpec extends AnyFlatSpec with Matchers {

  private class TestMailbox[A](
      val capacity: Int,
      val overflowPolicy: OverflowPolicy,
  ) extends Mailbox[A] {
    require(capacity > 0, "Mailbox capacity must be positive")
    private val queue: ArrayDeque[A] = ArrayDeque.empty

    def enqueue(msg: A): SendResult = {
      if (queue.size >= capacity) {
        overflowPolicy match {
          case OverflowPolicy.RejectNew =>
            SendResult.RejectedFull
          case OverflowPolicy.DropOldest =>
            queue.removeHead()
            queue.append(msg)
            SendResult.DroppedByPolicy
          case OverflowPolicy.DropNewest =>
            queue.removeLast()
            queue.append(msg)
            SendResult.DroppedByPolicy
        }
      } else {
        queue.append(msg)
        SendResult.Enqueued
      }
    }

    def dequeue(): Option[A] = {
      if (queue.isEmpty) None
      else Some(queue.removeHead())
    }

    def size: Int = queue.size
    def isEmpty: Boolean = queue.isEmpty
    def isFull: Boolean = queue.size >= capacity

    def drainAll(): Seq[A] = {
      val remaining = queue.toSeq
      queue.clear()
      remaining
    }
  }

  // --- FIFO ordering ---

  "enqueue and dequeue" should "maintain FIFO order" in {
    val mb = TestMailbox[String](8, OverflowPolicy.RejectNew)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.Enqueued

    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe Some("b")
    mb.dequeue() shouldBe Some("c")
    mb.dequeue() shouldBe None
  }

  "dequeue" should "return None on empty mailbox" in {
    val mb = TestMailbox[String](8, OverflowPolicy.RejectNew)
    mb.dequeue() shouldBe None
  }

  // --- size / isEmpty / isFull ---

  "size, isEmpty, isFull" should "reflect mailbox state" in {
    val mb = TestMailbox[Int](2, OverflowPolicy.RejectNew)
    mb.isEmpty shouldBe true
    mb.isFull shouldBe false
    mb.size shouldBe 0

    mb.enqueue(1)
    mb.isEmpty shouldBe false
    mb.isFull shouldBe false
    mb.size shouldBe 1

    mb.enqueue(2)
    mb.isFull shouldBe true
    mb.size shouldBe 2
  }

  it should "update after dequeue" in {
    val mb = TestMailbox[Int](2, OverflowPolicy.RejectNew)
    mb.enqueue(1)
    mb.enqueue(2)
    mb.isFull shouldBe true

    mb.dequeue()
    mb.isFull shouldBe false
    mb.size shouldBe 1
    mb.isEmpty shouldBe false

    mb.dequeue()
    mb.isEmpty shouldBe true
    mb.size shouldBe 0
  }

  // --- Capacity 1 edge case ---

  "a capacity-1 mailbox" should "accept one message and reject the next" in {
    val mb = TestMailbox[String](1, OverflowPolicy.RejectNew)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.isFull shouldBe true
    mb.enqueue("b") shouldBe SendResult.RejectedFull
    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe None
  }

  it should "support DropOldest with capacity 1" in {
    val mb = TestMailbox[String](1, OverflowPolicy.DropOldest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.DroppedByPolicy
    mb.size shouldBe 1
    mb.dequeue() shouldBe Some("b")
  }

  it should "support DropNewest with capacity 1" in {
    val mb = TestMailbox[String](1, OverflowPolicy.DropNewest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.DroppedByPolicy
    mb.size shouldBe 1
    // The incoming message replaces the most recently queued one, matching
    // JsMailbox and NativeMailbox — the reference double must not diverge.
    mb.dequeue() shouldBe Some("b")
  }

  // --- Capacity 0 ---

  "a capacity-0 mailbox" should "be rejected at construction" in {
    an[IllegalArgumentException] should be thrownBy {
      TestMailbox[String](0, OverflowPolicy.RejectNew)
    }
  }

  // --- RejectNew policy ---

  "RejectNew policy" should "reject when full" in {
    val mb = TestMailbox[String](2, OverflowPolicy.RejectNew)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.RejectedFull

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe Some("b")
  }

  it should "accept again after space frees up" in {
    val mb = TestMailbox[String](2, OverflowPolicy.RejectNew)
    mb.enqueue("a")
    mb.enqueue("b")
    mb.enqueue("c") shouldBe SendResult.RejectedFull
    mb.dequeue()
    mb.enqueue("d") shouldBe SendResult.Enqueued
    mb.dequeue() shouldBe Some("b")
    mb.dequeue() shouldBe Some("d")
  }

  // --- DropOldest policy ---

  "DropOldest policy" should "drop the oldest message when full" in {
    val mb = TestMailbox[String](2, OverflowPolicy.DropOldest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.DroppedByPolicy

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("b")
    mb.dequeue() shouldBe Some("c")
  }

  it should "keep dropping oldest on repeated overflow" in {
    val mb = TestMailbox[String](2, OverflowPolicy.DropOldest)
    mb.enqueue("a")
    mb.enqueue("b")
    mb.enqueue("c") shouldBe SendResult.DroppedByPolicy
    mb.enqueue("d") shouldBe SendResult.DroppedByPolicy
    mb.dequeue() shouldBe Some("c")
    mb.dequeue() shouldBe Some("d")
  }

  // --- DropNewest policy ---

  "DropNewest policy" should "replace the most recently queued message when full" in {
    val mb = TestMailbox[String](2, OverflowPolicy.DropNewest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.DroppedByPolicy

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe Some("c")
  }

  // --- drainAll ---

  "drainAll" should "return remaining messages and empty the mailbox" in {
    val mb = TestMailbox[String](8, OverflowPolicy.RejectNew)
    mb.enqueue("a")
    mb.enqueue("b")
    mb.enqueue("c")

    mb.drainAll() shouldBe Seq("a", "b", "c")
    mb.isEmpty shouldBe true
    mb.size shouldBe 0
  }

  it should "return empty seq on empty mailbox" in {
    val mb = TestMailbox[String](8, OverflowPolicy.RejectNew)
    mb.drainAll() shouldBe Seq.empty
  }

  it should "allow enqueue after drainAll" in {
    val mb = TestMailbox[String](2, OverflowPolicy.RejectNew)
    mb.enqueue("a")
    mb.enqueue("b")
    mb.drainAll()
    mb.enqueue("c") shouldBe SendResult.Enqueued
    mb.dequeue() shouldBe Some("c")
  }
}
