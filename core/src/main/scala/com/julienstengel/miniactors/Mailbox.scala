// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Bounded message queue for a single worker.
  *
  * Implementations must ensure `capacity > 0`.
  *
  * @tparam A type of messages stored in the mailbox
  */
trait Mailbox[A] extends DataMailbox[A] {
  /** Maximum number of retained data messages.
    *
    * @return configured mailbox capacity
    */
  def capacity: Int

  /** Policy applied when the data lane has reached capacity.
    *
    * @return configured overflow policy
    */
  def overflowPolicy: OverflowPolicy

  /** Offer a message to the bounded queue.
    *
    * @param msg message to enqueue
    * @return whether the message was enqueued, dropped, or rejected
    */
  def enqueue(msg: A): SendResult

  /** Remove the next queued message if one is available.
    *
    * @return next message in queue order, or `None` when empty
    */
  def dequeue(): Option[A]

  /** Current number of queued messages.
    *
    * @return queued message count
    */
  def size: Int

  /** Whether no messages are waiting to be processed.
    *
    * @return `true` when the queue is empty
    */
  def isEmpty: Boolean

  /** Whether another message would exceed the configured capacity.
    *
    * @return `true` when the queue is full
    */
  def isFull: Boolean

  /** Remove all queued messages while preserving queue order.
    *
    * @return removed messages in delivery order
    */
  def drainAll(): Seq[A]
}
