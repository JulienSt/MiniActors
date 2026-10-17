// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.{Failure, Success}

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Request computations retain the original actor failure rather than boxing fatal causes. */
class ReplyRefRequestSpec extends AnyFlatSpec with Matchers {

  "ReplyRef.request" should "retain a fatal reply and reject later completion" in {
    val cause = new LinkageError("failed actor operation")
    val computation = ReplyRef.request[Int] { reply =>
      reply.fail(cause) shouldBe SendResult.Enqueued
      reply.succeed(42) shouldBe SendResult.RejectedStopped
      Success(SendResult.Enqueued)
    }
    computation.value shouldBe Some(Success(Failure(cause)))
  }

  it should "retain typed and thrown fatal admission failures as data" in {
    val cause = new LinkageError("failed request admission")
    ReplyRef.request[Int](_ => Failure(cause)).value shouldBe Some(Success(Failure(cause)))
    ReplyRef.request[Int](_ => throw cause).value shouldBe Some(Success(Failure(cause)))
  }

  it should "settle a refused request without requiring an actor reply" in {
    val computation = ReplyRef.request[Int](_ => Success(SendResult.RejectedStopped))
    computation.value match {
      case Some(Success(Failure(cause))) =>
        cause shouldBe a[IllegalStateException]
      case other => fail(s"Expected explicit refusal data, observed $other")
    }
  }

}
