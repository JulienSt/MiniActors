// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.lang.ref.WeakReference
import java.util.concurrent.TimeUnit
import org.scalatest.funsuite.AnyFunSuite
import scala.util.Success

/** The same physical weak-reachability proof runs on each real threaded backend. */
abstract class CommittedRetentionContract extends AnyFunSuite {
  protected def newRetentionSystem(): WorkerSystem

  private final case class Payload(id: Int, words: Vector[Int])

  protected final def eventuallyCollected(references: Seq[WeakReference[?]], deadline: Long): Boolean = {
    if (references.forall(_.get() == null)) true
    else if (System.nanoTime() >= deadline) false
    else {
      System.gc()
      Thread.sleep(10L)
      eventuallyCollected(references, deadline)
    }
  }

  private def newPayloadWorker(system: WorkerSystem): (CommittedWorkerRef[Payload, Payload, Int], WeakReference[Payload]) = {
    val initial = Payload(0, Vector.fill(1024)(0))
    val reference = new WeakReference(initial)
    val worker = system.spawnCommittedSingle[Payload, Payload, Int]("history-free", initial,
      (_, next) => CommittedTransition(next, next.id))
    (worker, reference)
  }

  private def publishPayload(ref: CommittedWorkerRef[Payload, Payload, Int], id: Int): WeakReference[Payload] = {
    val next = Payload(id, Vector.fill(1024)(id))
    val reference = new WeakReference(next)
    val request = CommittedRequest[Payload, Int](next)
    assert(ref.send(request) == CommittedAdmission.Accepted)
    assert(request.receipt.hasCompleted(10000L) == Success(true))
    assert(request.receipt.poll.contains(CommitOutcome.Applied(id)))
    reference
  }

  private def replaceWhileReadHeld(ref: CommittedWorkerRef[Payload, Payload, Int], predecessor: WeakReference[Payload]): Unit = {
    val captured = ref.readCommitted
    publishPayload(ref, 2)
    System.gc()
    assert(predecessor.get() eq captured)
    assert(captured.words.forall(_ == 1))
  }

  test("initial and historical payloads collect after their actual reader releases them while the final view remains live") {
    val system = newRetentionSystem()
    try {
      val (ref, initial) = newPayloadWorker(system)
      val predecessor = publishPayload(ref, 1)
      replaceWhileReadHeld(ref, predecessor)
      assert(eventuallyCollected(Seq(initial, predecessor), System.nanoTime() + TimeUnit.SECONDS.toNanos(10L)))
      assert(ref.readCommitted.id == 2)
      assert(ref.readCommitted.words.forall(_ == 2))
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      assert(system.hasTerminated(10000L))
    }
  }

}
