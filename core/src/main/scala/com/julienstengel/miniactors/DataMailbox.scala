// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Ordinary FIFO operations used by a worker, independently of a bounded capacity.
  * A successful enqueue publishes one message; dequeue and drain remove it once.
  * Implementations do not own worker admission or stopping: the cell fences those operations.
  * @tparam A message type retained by this data lane
  */
trait DataMailbox[A] {
  /** Offer one message, reporting its actual admission or overflow outcome.
    * @param msg message to publish
    * @return the actual queue admission
    */
  def enqueue(msg: A): SendResult

  /** Remove the oldest available message.
    * @return the next message, or None when empty
    */
  def dequeue(): Option[A]

  /** Read the current queued message count.
    * @return messages waiting in this data lane
    */
  def size: Int

  /** Observe whether no messages are queued.
    * @return true when the lane is empty
    */
  def isEmpty: Boolean

  /** Observe a configured capacity refusal, absent for a growable lane.
    * @return true only when another enqueue would exceed the capacity
    */
  def isFull: Boolean

  /** Remove queued messages in FIFO order; the worker fences concurrent admission during cleanup.
    * @return the removed messages
    */
  def drainAll(): Seq[A]
}
