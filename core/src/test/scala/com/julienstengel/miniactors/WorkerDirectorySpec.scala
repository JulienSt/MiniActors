// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.funsuite.AnyFunSuite

class WorkerDirectorySpec extends AnyFunSuite {
  test("reservation release consumes its scalar word without inventing a completed worker") {
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    assert(directory.releaseReservation(address) == Right(address))
    assert(directory.pollCompletion(address) == Left(AddressFailure.UnknownAddress))
    assert(directory.retire(address) == RetirementOutcome.Rejected(AddressFailure.UnknownAddress))
    assert(directory.bind(address, WorkerRef.dead[String]("never-bound")) == Left(AddressFailure.UnknownAddress))
    assert(directory.releaseReservation(address) == Left(AddressFailure.UnknownAddress))
    assert(directory.reserve().toOption.get.word > address.word)
  }

  test("routing snapshot remains sorted when concurrent reservations commit words out of issue order") {
    val first = WorkerRef.dead[String]("first")
    val second = WorkerRef.dead[String]("second")
    val later = WorkerRoutingTable.empty[String].updated(2L, second)
    val both = later.updated(1L, first)
    assert(both.lookup(1L) eq first)
    assert(both.lookup(2L) eq second)
    assert(later.get(1L).isEmpty)
    assert(both.removed(1L).lookup(2L) eq second)
    assert(both.removed(2L).lookup(1L) eq first)
    assert(both.updated(1L, second).lookup(1L) eq second)
    assert(both.lookup(1L) eq first)
  }

  test("word allocation saturates permanently without wrapping or reissuing the last word") {
    val words = new WorkerAddressSequence(Long.MaxValue - 1L)
    assert(words.next() == Right(Long.MaxValue))
    assert(words.next() == Left(AddressFailure.Exhausted))
    assert(words.next() == Left(AddressFailure.Exhausted))
  }

  test("unsupported completion keeps the original route and precise unsupported receipt") {
    val directory = new WorkerDirectory[String]
    val address = directory.reserve().toOption.get
    val unsupported = new WorkerRef[String] {
      def name: String = "unsupported-backend"
      def send(message: String): SendResult = SendResult.DroppedByPolicy
      def sendAdmin(message: String): SendResult = SendResult.RejectedFull
    }
    assert(directory.bind(address, unsupported) == Right(address))
    assert(directory.pollCompletion(address) == Right(Some(WorkerCompletion.Unsupported)))
    assert(directory.awaitCompletion(address, 0L) == Right(Some(WorkerCompletion.Unsupported)))
    assert(directory.retire(address) == RetirementOutcome.CompletionUnsupported)
    assert(directory.send(address, "retained") == SendResult.DroppedByPolicy)
    assert(directory.sendAdmin(address, "retained-admin") == SendResult.RejectedFull)
    assert(directory.bind(address, WorkerRef.dead[String]("other")) == Left(AddressFailure.AlreadyBound))
  }

  test("reserved addresses are positive non-reused scalar words across directories") {
    val first = new WorkerDirectory[String]
    val second = new WorkerDirectory[Int]
    val words = Vector(first.reserve().toOption.get.word, second.reserve().toOption.get.word,
      first.reserve().toOption.get.word)
    assert(words.forall(_ > 0L))
    assert(words == words.sorted.distinct)
    assert(WorkerAddress.fromWord[String](words.head).word == words.head)
  }
}
