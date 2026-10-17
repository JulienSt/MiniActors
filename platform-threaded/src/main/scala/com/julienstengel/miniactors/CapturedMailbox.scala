// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Opt-in bounded RejectNew queue with actual entry metadata; ordinary mailboxes stay unchanged.
  * Every offer on this opt-in lane allocates one packet, including uncaptured and rejected offers.
  * No side inventory, second capacity array, or application equality/identity lookup is used.
  * @param requestedCapacity original bounded ordinary lane capacity
  * @tparam A original command type
  */
private[miniactors] final class CapturedMailbox[A](requestedCapacity: Int) extends DataMailbox[A] {
  private val underlying = LockFreeMailbox[CapturedMessage[A]](requestedCapacity)
  def enqueue(msg: A): SendResult = underlying.enqueue(CapturedMessage(msg, None))
  def enqueueCaptured(msg: A, ticket: CaptureTicket): SendResult = underlying.enqueue(CapturedMessage(msg, Some(ticket)))
  def dequeueEntry(): Option[CapturedMessage[A]] = underlying.dequeue()
  def dequeue(): Option[A] = dequeueEntry().map(_.message)
  def size: Int = underlying.size
  def isEmpty: Boolean = underlying.isEmpty
  def isFull: Boolean = underlying.isFull
  def drainEntries(): Seq[CapturedMessage[A]] = underlying.drainAll()
  def drainAll(): Seq[A] = drainEntries().map(_.message)
}
