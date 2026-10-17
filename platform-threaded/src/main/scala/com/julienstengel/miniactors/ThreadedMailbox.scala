// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec

/** Bounded mailbox for the drop-capable overflow policies, held as an
  * immutable vector in one atomic cell and advanced through compare-and-swap.
  *
  * `LockFreeMailbox` covers the RejectNew fast path; this one exists because
  * DropOldest/DropNewest must replace an element and append atomically, which
  * the ring buffer cannot express — a pure vector-to-vector transition under
  * CAS can. Every reader sees a consistent snapshot without any lock.
  */
private[miniactors] class ThreadedMailbox[A](
    val capacity: Int,
    val overflowPolicy: OverflowPolicy,
) extends Mailbox[A] {

  private val buffer: AtomicReference[Vector[A]] = new AtomicReference(Vector.empty)

  /** CAS-swap `buffer` from its current `Vector` snapshot to one with `msg`
    * appended (or, under overflow, with one element replaced). A lost race
    * retries against the fresh snapshot rather than merging, since a vector
    * transition is only atomic as a whole-value swap.
    *
    * @return `Enqueued` when there was room, `RejectedFull` when the policy is
    *         `RejectNew` and the mailbox is at capacity, or `DroppedByPolicy`
    *         when a `DropOldest`/`DropNewest` eviction made room instead
    */
  def enqueue(msg: A): SendResult = {
    @tailrec
    def attempt(): SendResult = {
      val current = buffer.get()
      if (current.size < capacity) {
        if (buffer.compareAndSet(current, current :+ msg)) { SendResult.Enqueued }
        else { attempt() }
      } else {
        overflowPolicy match {
          case OverflowPolicy.RejectNew =>
            SendResult.RejectedFull
          case OverflowPolicy.DropOldest =>
            if (buffer.compareAndSet(current, current.drop(1) :+ msg)) { SendResult.DroppedByPolicy }
            else { attempt() }
          case OverflowPolicy.DropNewest =>
            if (buffer.compareAndSet(current, current.init :+ msg)) { SendResult.DroppedByPolicy }
            else { attempt() }
        }
      }
    }
    attempt()
  }

  /** CAS-swap `buffer` from its current snapshot to its tail, taking the head
    * element along the way. Uses the same retry-on-lost-race pattern as
    * `enqueue` so this mailbox stays safe for multiple concurrent consumers
    * even though `ThreadedWorkerCell` only ever calls it from one thread at a
    * time — `LockFreeMailbox.dequeue` is the variant that trades that
    * generality away for a lock-free single-consumer fast path.
    *
    * @return `Some` head message, or `None` when the mailbox is empty
    */
  def dequeue(): Option[A] = {
    @tailrec
    def attempt(): Option[A] = {
      val current = buffer.get()
      current.headOption match {
        case None =>
          None
        case some =>
          if (buffer.compareAndSet(current, current.tail)) { some }
          else { attempt() }
      }
    }
    attempt()
  }

  def size: Int = buffer.get().size

  def isEmpty: Boolean = buffer.get().isEmpty

  def isFull: Boolean = buffer.get().size >= capacity

  def drainAll(): Seq[A] = {
    buffer.getAndSet(Vector.empty)
  }
}
