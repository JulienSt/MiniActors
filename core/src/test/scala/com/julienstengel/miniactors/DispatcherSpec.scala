// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.collection.mutable
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class DispatcherSpec extends AnyFlatSpec with Matchers {

  private class TestWorkerRef[A](
      val name: String,
      val result: SendResult = SendResult.Enqueued,
  ) extends WorkerRef[A] {
    val received: mutable.Buffer[A] = mutable.Buffer.empty
    def send(msg: A): SendResult = {
      received += msg
      result
    }
    def sendAdmin(msg: A): SendResult = {
      received += msg
      result
    }
    def replaceBehavior(newBehavior: Behavior[A]): Boolean = false
  }

  /** Test dispatcher with a simple single-threaded round-robin counter.
    * NOT safe for concurrent use — only valid for single-threaded core tests.
    */
  private class TestDispatcher[A](
      refs: IndexedSeq[WorkerRef[A]]
  ) extends AbstractDispatcher[A](refs) {
    private var counter: Int = 0
    def route(msg: A): SendResult = {
      val idx = counter
      counter = idx + 1
      worker(idx).send(msg)
    }
  }

  private def makeDispatcher[A](
      count: Int,
      result: SendResult = SendResult.Enqueued,
  ): (TestDispatcher[A], IndexedSeq[TestWorkerRef[A]]) = {
    val refs = (0 until count).map(i => TestWorkerRef[A](s"worker-$i", result))
    val d = new TestDispatcher[A](refs)
    (d, refs)
  }

  // --- workerCount ---

  "workerCount" should "return the number of workers" in {
    val (d, _) = makeDispatcher[String](3)
    d.workerCount shouldBe 3
  }

  it should "be 1 for a single-worker dispatcher" in {
    val (d, _) = makeDispatcher[String](1)
    d.workerCount shouldBe 1
  }

  // --- worker(index) ---

  "worker" should "return the ref at the given index" in {
    val (d, refs) = makeDispatcher[String](3)
    d.worker(0) shouldBe theSameInstanceAs(refs(0))
    d.worker(1) shouldBe theSameInstanceAs(refs(1))
    d.worker(2) shouldBe theSameInstanceAs(refs(2))
  }

  it should "wrap around for out-of-range indices" in {
    val (d, refs) = makeDispatcher[String](3)
    d.worker(3) shouldBe theSameInstanceAs(refs(0))
    d.worker(5) shouldBe theSameInstanceAs(refs(2))
  }

  it should "handle negative indices" in {
    val (d, refs) = makeDispatcher[String](3)
    d.worker(-1) shouldBe theSameInstanceAs(refs(2))
  }

  it should "allow direct send bypassing routing" in {
    val (d, refs) = makeDispatcher[String](3)
    d.worker(1).send("direct") shouldBe SendResult.Enqueued
    refs(0).received shouldBe empty
    refs(1).received shouldBe Seq("direct")
    refs(2).received shouldBe empty
  }

  // --- route (round-robin) ---

  "route" should "round-robin across workers" in {
    val (d, refs) = makeDispatcher[String](3)
    d.route("a") shouldBe SendResult.Enqueued
    d.route("b") shouldBe SendResult.Enqueued
    d.route("c") shouldBe SendResult.Enqueued
    d.route("d") shouldBe SendResult.Enqueued

    refs(0).received shouldBe Seq("a", "d")
    refs(1).received shouldBe Seq("b")
    refs(2).received shouldBe Seq("c")
  }

  it should "always route to the same worker with size 1" in {
    val (d, refs) = makeDispatcher[String](1)
    d.route("a")
    d.route("b")
    d.route("c")
    refs(0).received shouldBe Seq("a", "b", "c")
  }

  // --- routeBy ---

  "routeBy" should "send to the correct worker by index" in {
    val (d, refs) = makeDispatcher[String](3)
    d.routeBy(0, "a")
    d.routeBy(1, "b")
    d.routeBy(2, "c")
    d.routeBy(5, "d") // wraps to index 2

    refs(0).received shouldBe Seq("a")
    refs(1).received shouldBe Seq("b")
    refs(2).received shouldBe Seq("c", "d")
  }

  it should "handle negative indices" in {
    val (d, refs) = makeDispatcher[String](3)
    d.routeBy(-1, "a")
    refs(2).received shouldBe Seq("a")
  }

  it should "always hit the sole worker with size 1" in {
    val (d, refs) = makeDispatcher[String](1)
    d.routeBy(0, "a")
    d.routeBy(1, "b")
    d.routeBy(999, "c")
    refs(0).received shouldBe Seq("a", "b", "c")
  }

  // --- routeByKey ---

  "routeByKey" should "route by key modulo worker count" in {
    val (d, refs) = makeDispatcher[String](3)
    d.routeByKey(0L, "a")
    d.routeByKey(1L, "b")
    d.routeByKey(3L, "c")

    refs(0).received shouldBe Seq("a", "c")
    refs(1).received shouldBe Seq("b")
  }

  it should "handle negative keys" in {
    val (d, refs) = makeDispatcher[String](3)
    d.routeByKey(-1L, "a")
    refs(2).received shouldBe Seq("a")
  }

  it should "handle Long.MinValue" in {
    val (d, _) = makeDispatcher[String](3)
    noException should be thrownBy d.routeByKey(Long.MinValue, "a")
  }

  it should "handle Long.MaxValue" in {
    val (d, _) = makeDispatcher[String](3)
    noException should be thrownBy d.routeByKey(Long.MaxValue, "a")
  }

  // --- broadcast ---

  "broadcast" should "send to all workers and return Accepted" in {
    val (d, refs) = makeDispatcher[String](3)
    d.broadcast("hello") shouldBe BroadcastResult.Accepted(3)
    refs.foreach(_.received shouldBe Seq("hello"))
  }

  it should "work with a single worker" in {
    val (d, refs) = makeDispatcher[String](1)
    d.broadcast("hello") shouldBe BroadcastResult.Accepted(1)
    refs(0).received shouldBe Seq("hello")
  }

  it should "return PartiallyAccepted on mixed results" in {
    val good = TestWorkerRef[String]("ok", SendResult.Enqueued)
    val bad  = TestWorkerRef[String]("full", SendResult.RejectedFull)
    val d    = new TestDispatcher[String](IndexedSeq(good, bad))

    d.broadcast("hello") shouldBe BroadcastResult.PartiallyAccepted(1, 1)
  }

  it should "return AllRejected when all workers reject (stopped)" in {
    val (d, _) = makeDispatcher[String](2, SendResult.RejectedStopped)
    d.broadcast("hello") shouldBe BroadcastResult.AllRejected(2)
  }

  it should "return AllRejected when all workers reject (full)" in {
    val (d, _) = makeDispatcher[String](3, SendResult.RejectedFull)
    d.broadcast("msg") shouldBe BroadcastResult.AllRejected(3)
  }

  it should "return AllRejected when all workers drop by policy" in {
    val (d, _) = makeDispatcher[String](2, SendResult.DroppedByPolicy)
    d.broadcast("msg") shouldBe BroadcastResult.AllRejected(2)
  }

  // --- construction ---

  "constructor" should "reject empty worker list" in {
    an[IllegalArgumentException] should be thrownBy {
      new TestDispatcher[String](IndexedSeq.empty)
    }
  }
}
