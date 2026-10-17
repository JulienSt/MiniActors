// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the TimerKey identity contract consumers build their timer wiring on:
  * domain case objects give identity-based keys, `TimerKey(name)` gives
  * value-based keys, and the two families never collide. A game loop that
  * re-arms `GravityKey` from one call site and cancels it from another relies
  * on exactly these equalities.
  */
class TimerKeySpec extends AnyFlatSpec with Matchers {

  private case object GravityKey extends TimerKey
  private case object LockKey extends TimerKey

  "TimerKey(name)" should "be equal for equal names across separate calls" in {
    TimerKey("tick") shouldBe TimerKey("tick")
    TimerKey("tick").hashCode shouldBe TimerKey("tick").hashCode
  }

  it should "differ for different names" in {
    TimerKey("tick") should not be TimerKey("tock")
  }

  it should "never collide with a domain case-object key" in {
    TimerKey("GravityKey") should not be GravityKey
  }

  "domain case-object keys" should "be distinct from each other" in {
    (GravityKey: TimerKey) should not be (LockKey: TimerKey)
  }

  it should "be usable interchangeably where TimerKey is expected" in {
    val keys: Set[TimerKey] = Set(GravityKey, LockKey, TimerKey("tick"), TimerKey("tick"))
    keys should have size 3
  }
}
