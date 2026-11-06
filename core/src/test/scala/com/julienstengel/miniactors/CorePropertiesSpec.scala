// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalacheck.Gen
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.scalatestplus.scalacheck.ScalaCheckPropertyChecks

/** Property sweeps over the pure core surfaces: key equality must mirror name
  * equality exactly, every routing computation must land inside the worker
  * range for ANY index or key (including negative ones — the floorMod
  * arithmetic is precisely what these properties attack), broadcast tallies
  * must partition the group, and every picker must stay in range for every
  * group size.
  */
class CorePropertiesSpec extends AnyFlatSpec with Matchers with ScalaCheckPropertyChecks {

  "TimerKey equality" should "hold exactly when the names are equal" in {
    forAll { (a: String, b: String) =>
      (TimerKey(a) == TimerKey(b)) shouldBe (a == b)
    }
  }

  it should "imply hash equality for equal names" in {
    forAll { (a: String) =>
      TimerKey(a).hashCode shouldBe TimerKey(a).hashCode
    }
  }

  private class CountingRef(val index: Int) extends WorkerRef[String] {
    var received: Int = 0
    def send(msg: String): SendResult = {
      received += 1
      SendResult.Enqueued
    }
    def sendAdmin(msg: String): SendResult = send(msg)
    def name: String = s"w$index"
  }

  private class CountingDispatcher(refs: IndexedSeq[CountingRef]) extends AbstractDispatcher[String](refs) {
    def route(msg: String): SendResult = routeBy(0, msg)
  }

  "routeBy" should "deliver exactly one message inside the group for any index" in {
    forAll(Gen.choose(1, 12), Gen.choose(Int.MinValue, Int.MaxValue)) { (workerCount, index) =>
      val refs = IndexedSeq.tabulate(workerCount)(new CountingRef(_))
      val dispatcher = new CountingDispatcher(refs)
      dispatcher.routeBy(index, "msg") shouldBe SendResult.Enqueued
      refs.map(_.received).sum shouldBe 1
    }
  }

  "routeByKey" should "deliver exactly one message inside the group for any key" in {
    forAll(Gen.choose(1, 12), Gen.choose(Long.MinValue, Long.MaxValue)) { (workerCount, key) =>
      val refs = IndexedSeq.tabulate(workerCount)(new CountingRef(_))
      val dispatcher = new CountingDispatcher(refs)
      dispatcher.routeByKey(key, "msg") shouldBe SendResult.Enqueued
      refs.map(_.received).sum shouldBe 1
    }
  }

  it should "route equal keys to the same worker" in {
    forAll(Gen.choose(1, 12), Gen.choose(Long.MinValue, Long.MaxValue)) { (workerCount, key) =>
      val refs = IndexedSeq.tabulate(workerCount)(new CountingRef(_))
      val dispatcher = new CountingDispatcher(refs)
      dispatcher.routeByKey(key, "msg")
      dispatcher.routeByKey(key, "msg")
      refs.count(_.received == 2) shouldBe 1
      refs.map(_.received).sum shouldBe 2
    }
  }

  "worker(index)" should "resolve inside the group for any index" in {
    forAll(Gen.choose(1, 12), Gen.choose(Int.MinValue, Int.MaxValue)) { (workerCount, index) =>
      val refs = IndexedSeq.tabulate(workerCount)(new CountingRef(_))
      val dispatcher = new CountingDispatcher(refs)
      refs.contains(dispatcher.worker(index)) shouldBe true
    }
  }

  "broadcast" should "partition the group into accepted and rejected" in {
    forAll(Gen.choose(1, 12)) { workerCount =>
      val refs = IndexedSeq.tabulate(workerCount)(new CountingRef(_))
      val dispatcher = new CountingDispatcher(refs)
      dispatcher.broadcast("msg") shouldBe BroadcastResult.Accepted(workerCount)
      refs.forall(_.received == 1) shouldBe true
    }
  }

  "xorShift" should "spread its sequence with the SplitMix64 finalizer" in {
    val picker = WorkerPicker.xorShift
    Seq.fill(6)(picker.pick(1000003)) shouldBe Seq(0, 477455, 596936, 638506, 285047, 367422)
  }

  "threadSticky" should "return one worker for a whole burst, then start a new burst" in {
    forAll(Gen.choose(1, 16), Gen.choose(1, 64)) { (burstSize, workerCount) =>
      val picker = WorkerPicker.threadSticky(burstSize)
      val first  = Seq.fill(burstSize)(picker.pick(workerCount))
      first.distinct should have size 1
      val second = Seq.fill(burstSize)(picker.pick(workerCount))
      second.distinct should have size 1
    }
  }

  "every picker" should "stay inside [0, workerCount) for every group size" in {
    val pickers = Seq(
      WorkerPicker.roundRobin,
      WorkerPicker.random,
      WorkerPicker.xorShift,
      WorkerPicker.threadSticky(burstSize = 4),
    )
    forAll(Gen.choose(1, 64), Gen.choose(1, 50)) { (workerCount, picks) =>
      pickers.foreach { picker =>
        (1 to picks).foreach { _ =>
          val pick = picker.pick(workerCount)
          pick should be >= 0
          pick should be < workerCount
        }
      }
    }
  }

  "Collector" should "partition any reply sequence into successes and failures" in {
    forAll(Gen.nonEmptyListOf(Gen.oneOf(true, false))) { outcomes =>
      val collector = Collector[Int](expected = outcomes.size)
      outcomes.zipWithIndex.foreach {
        case (true, i)  => collector.succeed(i) shouldBe SendResult.Enqueued
        case (false, i) => collector.fail(new RuntimeException(s"e$i")) shouldBe SendResult.Enqueued
      }
      collector.received shouldBe outcomes.size
      collector.isDone shouldBe true
      collector.successes.size shouldBe outcomes.count(identity)
      collector.failures.size shouldBe outcomes.count(!_)
      collector.replies.size shouldBe outcomes.size
    }
  }
}
