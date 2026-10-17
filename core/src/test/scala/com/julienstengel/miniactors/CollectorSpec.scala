// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class CollectorSpec extends AnyFlatSpec with Matchers {

  // --- Construction ---

  "Collector" should "require positive expected count" in {
    an[IllegalArgumentException] should be thrownBy {
      Collector[Int](0)
    }
    an[IllegalArgumentException] should be thrownBy {
      Collector[Int](-1)
    }
  }

  it should "start with zero received and not done" in {
    val c = Collector[String](3)
    c.expected shouldBe 3
    c.received shouldBe 0
    c.isDone shouldBe false
    c.replies shouldBe empty
    c.successes shouldBe empty
    c.failures shouldBe empty
  }

  // --- Collecting replies ---

  "succeed" should "accumulate successful results" in {
    val c = Collector[Int](2)
    c.succeed(10)
    c.received shouldBe 1
    c.isDone shouldBe false

    c.succeed(20)
    c.received shouldBe 2
    c.isDone shouldBe true

    c.successes shouldBe Seq(10, 20)
    c.failures shouldBe empty
    c.replies shouldBe Seq(Right(10), Right(20))
  }

  "fail" should "accumulate failure results" in {
    val c = Collector[Int](2)
    val err1 = new RuntimeException("boom1")
    val err2 = new RuntimeException("boom2")

    c.fail(err1)
    c.fail(err2)

    c.received shouldBe 2
    c.isDone shouldBe true
    c.successes shouldBe empty
    c.failures shouldBe Seq(err1, err2)
    c.replies shouldBe Seq(Left(err1), Left(err2))
  }

  // --- Mixed replies and failures ---

  "Collector" should "handle mixed replies and failures" in {
    val c = Collector[String](3)
    val err = new RuntimeException("oops")

    c.succeed("ok1")
    c.fail(err)
    c.succeed("ok2")

    c.received shouldBe 3
    c.isDone shouldBe true
    c.successes shouldBe Seq("ok1", "ok2")
    c.failures shouldBe Seq(err)
    c.replies shouldBe Seq(Right("ok1"), Left(err), Right("ok2"))
  }

  // --- Overflow (more replies than expected) ---

  it should "accept more replies than expected" in {
    val c = Collector[Int](1)
    c.succeed(1)
    c.isDone shouldBe true

    c.succeed(2)
    c.received shouldBe 2
    c.isDone shouldBe true
    c.successes shouldBe Seq(1, 2)
  }

  // --- Single worker ---

  it should "work with expected=1" in {
    val c = Collector[String](1)
    c.isDone shouldBe false

    c.succeed("only")
    c.isDone shouldBe true
    c.successes shouldBe Seq("only")
  }

  // --- ReplyRef conformance ---

  it should "be usable as a ReplyRef" in {
    val c = Collector[Int](2)
    val ref: ReplyRef[Int] = c
    ref.succeed(42)
    ref.fail(new RuntimeException("err"))

    c.received shouldBe 2
    c.isDone shouldBe true
  }

  // --- Partial completion ---

  it should "stay not done when fewer replies than expected" in {
    val c = Collector[Int](100)
    c.succeed(1)
    c.received shouldBe 1
    c.isDone shouldBe false
    c.successes shouldBe Seq(1)
  }

  // --- Consistency ---

  it should "have successes + failures == received" in {
    val c = Collector[String](4)
    c.succeed("a")
    c.fail(new RuntimeException("x"))
    c.succeed("b")
    c.fail(new RuntimeException("y"))

    c.successes.size + c.failures.size shouldBe c.received
    c.replies.size shouldBe c.received
  }

  // --- Drain/snapshot pattern ---

  "drain pattern" should "work with Dispatcher broadcast" in {
    import scala.collection.mutable

    sealed trait Cmd
    case class Drain(replyTo: ReplyRef[List[Int]]) extends Cmd

    // Simulate 3 workers that each hold local data
    val workerData = Seq(List(1, 2), List(3), List(4, 5, 6))

    // Create collector for 3 workers
    val collector = Collector[List[Int]](3)

    // Simulate each worker receiving the drain and replying
    workerData.foreach { data =>
      collector.succeed(data)
    }

    collector.isDone shouldBe true
    collector.successes.flatten shouldBe Seq(1, 2, 3, 4, 5, 6)
  }
}
