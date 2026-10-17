// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicInteger
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class NativeMailboxSpec extends AnyFlatSpec with Matchers {

  // --- FIFO ordering ---

  "NativeMailbox" should "preserve FIFO ordering" in {
    val mb = new NativeMailbox[Int](10, OverflowPolicy.RejectNew)
    mb.enqueue(1)
    mb.enqueue(2)
    mb.enqueue(3)

    mb.dequeue() shouldBe Some(1)
    mb.dequeue() shouldBe Some(2)
    mb.dequeue() shouldBe Some(3)
    mb.dequeue() shouldBe None
  }

  // --- RejectedFull ---

  it should "return RejectedFull when full with RejectNew policy" in {
    val mb = new NativeMailbox[String](2, OverflowPolicy.RejectNew)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.RejectedFull

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe Some("b")
  }

  // --- DropOldest ---

  it should "drop oldest when full with DropOldest policy" in {
    val mb = new NativeMailbox[String](2, OverflowPolicy.DropOldest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.DroppedByPolicy

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("b")
    mb.dequeue() shouldBe Some("c")
  }

  // --- DropNewest ---

  it should "drop newest when full with DropNewest policy" in {
    val mb = new NativeMailbox[String](2, OverflowPolicy.DropNewest)
    mb.enqueue("a") shouldBe SendResult.Enqueued
    mb.enqueue("b") shouldBe SendResult.Enqueued
    mb.enqueue("c") shouldBe SendResult.DroppedByPolicy

    mb.size shouldBe 2
    mb.dequeue() shouldBe Some("a")
    mb.dequeue() shouldBe Some("c")
  }

  // --- State tracking ---

  it should "track isEmpty and isFull correctly" in {
    val mb = new NativeMailbox[Int](2, OverflowPolicy.RejectNew)
    mb.isEmpty shouldBe true
    mb.isFull shouldBe false

    mb.enqueue(1)
    mb.isEmpty shouldBe false
    mb.isFull shouldBe false

    mb.enqueue(2)
    mb.isEmpty shouldBe false
    mb.isFull shouldBe true

    mb.dequeue()
    mb.isFull shouldBe false
  }

  // --- drainAll ---

  it should "drain and return remaining messages" in {
    val mb = new NativeMailbox[Int](10, OverflowPolicy.RejectNew)
    mb.enqueue(1)
    mb.enqueue(2)
    mb.enqueue(3)

    val remaining = mb.drainAll()
    remaining shouldBe Seq(1, 2, 3)
    mb.isEmpty shouldBe true
    mb.size shouldBe 0
  }

  // --- Thread-safe concurrent access ---

  it should "handle concurrent enqueue/dequeue safely" in {
    val mb = new NativeMailbox[Int](1000, OverflowPolicy.RejectNew)
    val enqueued = new AtomicInteger(0)
    val dequeued = new AtomicInteger(0)

    val producers = (0 until 4).map { _ =>
      new Thread {
        override def run(): Unit = {
          (0 until 250).foreach { i =>
            if (mb.enqueue(i) == SendResult.Enqueued) {
              enqueued.incrementAndGet()
            }
          }
        }
      }
    }

    val consumer = new Thread {
      override def run(): Unit = {
        while (dequeued.get() < 1000) {
          mb.dequeue() match {
            case Some(_) => dequeued.incrementAndGet()
            case None    => Thread.`yield`()
          }
        }
      }
    }

    producers.foreach(_.start())
    consumer.start()

    producers.foreach(_.join(5000))
    consumer.join(5000)

    enqueued.get() shouldBe 1000
    dequeued.get() shouldBe 1000
    mb.isEmpty shouldBe true
  }

  // --- Concurrent overflow policies ---

  it should "maintain capacity under concurrent DropOldest" in {
    val mb = new NativeMailbox[Int](10, OverflowPolicy.DropOldest)

    val producers = (0 until 4).map { tid =>
      new Thread {
        override def run(): Unit = {
          (0 until 100).foreach { i =>
            mb.enqueue(tid * 100 + i)
          }
        }
      }
    }

    producers.foreach(_.start())
    producers.foreach(_.join(5000))

    // Should never exceed capacity
    mb.size should be <= 10
  }

  // --- FIFO preserved under single-producer single-consumer ---

  it should "preserve FIFO under concurrent single-producer single-consumer" in {
    val mb = new NativeMailbox[Int](100, OverflowPolicy.RejectNew)
    val results = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
    val count = 500

    val producer = new Thread {
      override def run(): Unit = {
        (0 until count).foreach { i =>
          while (mb.enqueue(i) != SendResult.Enqueued) {
            Thread.`yield`()
          }
        }
      }
    }

    val consumer = new Thread {
      override def run(): Unit = {
        var consumed = 0
        while (consumed < count) {
          mb.dequeue() match {
            case Some(v) =>
              results.add(v)
              consumed += 1
            case None => Thread.`yield`()
          }
        }
      }
    }

    producer.start()
    consumer.start()
    producer.join(5000)
    consumer.join(5000)

    val ordered = new java.util.ArrayList[Int]()
    results.forEach(v => ordered.add(v))

    // Verify FIFO: each dequeued value should be in order
    (0 until ordered.size() - 1).foreach { i =>
      ordered.get(i) should be < ordered.get(i + 1)
    }
  }
}
