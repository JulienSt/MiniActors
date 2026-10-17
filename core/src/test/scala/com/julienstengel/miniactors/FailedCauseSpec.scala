// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.funsuite.AnyFunSuite

class FailedCauseSpec extends AnyFunSuite {
  test("cause factory retains the original object without evaluating metadata") {
    val cause = new IllegalStateException("original") {
      override def getMessage(): String = throw new AssertionError("factory read message")
      override def toString: String = throw new AssertionError("factory forced text")
    }
    val behavior = Behavior.failed[Int](cause)
    val marker = behavior.asInstanceOf[Behavior.FailedCauseMarker]
    assert(marker.cause eq cause)
  }

  test("String failure factory keeps its original reason-only marker") {
    val behavior = Behavior.failed[Int]("explicit reason")
    assert(behavior.asInstanceOf[Behavior.FailedMarker].reason == "explicit reason")
  }
}
