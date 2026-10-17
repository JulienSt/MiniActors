// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicLong
import scala.annotation.tailrec

/** Lock-free bounded MPSC (multi-producer single-consumer) mailbox.
  *
  * Uses a Vyukov-style ring buffer with per-slot sequence numbers. Producers
  * CAS on the tail to claim slots. The single consumer (guaranteed by
  * ThreadedWorkerCell's scheduled AtomicBoolean) advances head without
  * contention.
  *
  * Capacity is rounded up to the next power of 2 internally. Supports the
  * RejectNew overflow policy lock-free. DropOldest and DropNewest are not
  * supported — use ThreadedMailbox for those.
  */
private[miniactors] class LockFreeMailbox[A] private (
    requestedCapacity: Int,
    val capacity: Int,
    private val sequences: Array[AtomicLong],
    private val data: Array[Option[A]],
    private val tail: AtomicLong,
    private val head: AtomicLong,
) extends Mailbox[A] {

  val overflowPolicy: OverflowPolicy = OverflowPolicy.RejectNew

  private val mask: Int = capacity - 1

  /** CAS-claim the next ring slot for `msg`. A producer that loses the race
    * on `tail` retries from the fresh tail rather than backing off, since the
    * ring has no lock to wait on.
    *
    * @return `Enqueued` once the slot is claimed and published, or
    *         `RejectedFull` when the ring has wrapped all the way around to
    *         a slot the consumer has not yet freed (the only overflow policy
    *         this mailbox supports — see the class docs)
    */
  def enqueue(msg: A): SendResult = {
    @tailrec
    def claimSlot(): SendResult = {
      val pos = tail.get()
      val idx = (pos & mask).toInt
      val diff = sequences(idx).get() - pos
      if (diff == 0L) {
        // Slot is available — try to claim it; on a lost race another producer
        // took this position, so retry from the fresh tail.
        if (tail.compareAndSet(pos, pos + 1L)) {
          data(idx) = Some(msg)
          sequences(idx).set(pos + 1L) // publish: makes data visible to consumer
          SendResult.Enqueued
        } else {
          claimSlot()
        }
      } else if (diff < 0L) {
        SendResult.RejectedFull
      } else {
        // diff > 0: slot was recycled by the consumer but we read a stale tail, retry.
        claimSlot()
      }
    }
    claimSlot()
  }

  /** Read the slot at `head` and recycle it for producers if a message has
    * been published there. Safe to implement with a plain `get`/`set` pair
    * instead of a CAS because the caller (`ThreadedWorkerCell`) guarantees only
    * one thread ever calls `dequeue` at a time via its `scheduled` flag.
    *
    * @return `Some` message once the producer's publish is visible at this
    *         slot, or `None` when the consumer has caught up with the tail
    */
  def dequeue(): Option[A] = {
    val pos = head.get()
    val idx = (pos & mask).toInt
    val diff = sequences(idx).get() - (pos + 1L)
    if (diff == 0L) {
      val value = data(idx)
      data(idx) = None // release the message reference for GC
      sequences(idx).set(pos + capacity.toLong) // recycle slot for producers
      head.set(pos + 1L)
      value
    } else {
      None
    }
  }

  /** Approximate queue depth from the gap between `tail` and `head`, read as
    * two independent atomics rather than under one lock. Concurrent
    * producers can move `tail` between the two reads, so the result is a
    * snapshot that may already be stale by the time the caller sees it; the
    * `Math.max(0, ...)` guards against reading a momentarily negative gap
    * from that same race.
    *
    * @return the number of messages queued at the moment of the read
    */
  def size: Int = {
    val h = head.get()
    val t = tail.get()
    Math.max(0, (t - h).toInt)
  }

  def isEmpty: Boolean = { head.get() >= tail.get() }

  def isFull: Boolean = { tail.get() - head.get() >= capacity }

  /** Repeatedly `dequeue` until the ring reports empty, collecting every
    * message that was available. Used for `ShutdownMode.Immediate`, which
    * discards this result rather than processing it.
    *
    * @return every message that was queued, in FIFO order
    */
  def drainAll(): Seq[A] = {
    @tailrec
    def collectRemaining(collectedRev: List[A]): List[A] = {
      dequeue() match {
        case Some(item) => collectRemaining(item :: collectedRev)
        case None       => collectedRev.reverse
      }
    }
    collectRemaining(Nil)
  }
}

private[miniactors] object LockFreeMailbox {

  /** A ready-built mailbox plus the recipe for the next one, so spawn paths
    * that must not pay ring-allocation latency can take a warm instance and
    * immediately start warming its successor. The element type is fixed when
    * warming the first generation and preserved by every hand-off.
    */
  final case class Prewarmed[A] private[miniactors] (
      requestedCapacity: Int,
      current: LockFreeMailbox[A],
  ) {

    /** Take the warm mailbox typed to the caller's element type and return the
      * next prewarmed generation alongside it.
      */
    def take: (LockFreeMailbox[A], Prewarmed[A]) = {
      val mailbox = current
      val next = LockFreeMailbox[A](requestedCapacity)
      (mailbox, Prewarmed(requestedCapacity, next))
    }
  }

  /** Build the first prewarmed generation for the given capacity. */
  def prewarmed[A](requestedCapacity: Int): Prewarmed[A] =
    Prewarmed(requestedCapacity, LockFreeMailbox[A](requestedCapacity))

  /** Build a mailbox, rounding the capacity up to the next power of two, with
    * a hard floor of 2: Vyukov's sequence scheme overloads one counter for
    * producer readiness (seq == pos) and consumer readiness (seq == pos + 1),
    * and with a single slot every position maps to index 0, so the producer at
    * pos 1 reads the just-published seq 1 as "free" and silently overwrites
    * the unconsumed message instead of rejecting.
    */
  def apply[A](requestedCapacity: Int): LockFreeMailbox[A] = {
    val capacity = math.max(2, roundUpToPowerOf2(requestedCapacity))
    val sequences = Array.tabulate(capacity) { idx => new AtomicLong(idx.toLong) }
    new LockFreeMailbox[A](
      requestedCapacity,
      capacity,
      sequences,
      Array.fill[Option[A]](capacity)(None),
      new AtomicLong(0L),
      new AtomicLong(0L),
    )
  }

  /** Round `n` up to the next power of two (minimum 1), matching the ring's
    * mask-based indexing. Saturates at 2^30 — the largest positive Int power
    * of two — because shifting `highestOneBit` once more overflows into
    * `Int.MinValue`, and a negative capacity would crash the ring's array
    * allocation far below the request-validation layer that already passed.
    */
  def roundUpToPowerOf2(n: Int): Int = {
    val largestPositivePower = 1 << 30
    if (n <= 1) { 1 }
    else if (n > largestPositivePower) { largestPositivePower }
    else { Integer.highestOneBit(n - 1) << 1 }
  }
}
