// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.funsuite.AnyFunSuite

class ScopeFailureSpec extends AnyFunSuite {
  test("public failure rendering never evaluates hostile cause text outside its guarded boundary") {
    val cause = new LinkageError("original scope cause") {
      override def toString: String = throw new AssertionError("hostile cause text")
    }
    val failures = Vector(ScopeFailure.AcquisitionFailed(cause), ScopeFailure.AcquisitionUncertain(cause),
      ScopeFailure.StartupFailed(cause), ScopeFailure.PreparationFailed(cause), ScopeFailure.BehaviorFailed(cause),
      ScopeFailure.SpawnFailed(cause), ScopeFailure.ClosingFailed(cause))
    failures.foreach { failure =>
      val expected = s"${failure.productPrefix}(${cause.getClass.getName})"
      assert(failure.toString == expected)
      assert(ScopeClosure.Pending(Some(failure)).toString == s"Pending(Some($expected))")
      assert(failure.productElement(0).asInstanceOf[Throwable] eq cause)
    }
    assert(ScopeFailure.BehaviorFailed(cause) == failures(4))
  }

  test("ordinary causes and every non-cause variant preserve their generated diagnostic format") {
    val cause = new IllegalStateException("original scope cause")
    val failures = Vector(ScopeFailure.AcquisitionFailed(cause), ScopeFailure.AcquisitionUncertain(cause),
      ScopeFailure.StartupFailed(cause), ScopeFailure.PreparationFailed(cause), ScopeFailure.BehaviorFailed(cause),
      ScopeFailure.SpawnFailed(cause), ScopeFailure.ClosingFailed(cause))
    failures.foreach { failure =>
      assert(failure.toString == s"${failure.productPrefix}(java.lang.IllegalStateException: original scope cause)")
      assert(failure.productElement(0).asInstanceOf[Throwable] eq cause)
    }
    Vector(ScopeFailure.UnknownScope, ScopeFailure.Exhausted, ScopeFailure.InvalidPlan, ScopeFailure.ScopeSealed,
      ScopeFailure.Preparing, ScopeFailure.UnplannedWorker, ScopeFailure.WorkerAlreadyClaimed,
      ScopeFailure.ConfigurationMismatch).foreach(failure => assert(failure.toString == failure.productPrefix))
    assert(ScopeFailure.BindRejected(AddressFailure.AlreadyBound).toString == "BindRejected(AlreadyBound)")
    val custom = new IllegalArgumentException("custom text") { override def toString: String = "actual custom cause" }
    assert(ScopeFailure.SpawnFailed(custom).toString == "SpawnFailed(actual custom cause)")
  }
}
