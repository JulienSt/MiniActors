// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec

/** Dynamically growing ordinary FIFO without a configured backlog limit or eviction.
  * Atomic immutable queue transitions preserve publication order among concurrent callers.
  * Allocation and runtime failures propagate; this does not promise bounded memory or wait-free admission.
  * @tparam A message type retained by this data lane
  */
private[miniactors] final class GrowableMailbox[A] extends DataMailbox[A] {
  private val buffer = new AtomicReference(Vector.empty[A])

  /** Publish one message by atomically appending to the ordinary FIFO.
    * Contending producers retry without eviction or waiting for a handler to consume capacity.
    * Allocation and other runtime failures propagate before an admission result is returned.
    * @param msg message appended exactly once by the successful transition
    * @return Enqueued after publication, never a configured backlog refusal
    */
  def enqueue(msg: A): SendResult = {
    @tailrec def attempt(): SendResult = {
      val current = buffer.get()
      if (buffer.compareAndSet(current, current :+ msg)) SendResult.Enqueued
      else attempt()
    }
    attempt()
  }

  /** Remove the oldest published message through a single atomic queue transition.
    * Lost races retry against the actual current queue, without repeating a successful removal.
    * @return the removed head, or None when this observation found no message
    */
  def dequeue(): Option[A] = {
    @tailrec def attempt(): Option[A] = {
      val current = buffer.get()
      current.headOption match {
        case None => None
        case head =>
          if (buffer.compareAndSet(current, current.tail)) head
          else attempt()
      }
    }
    attempt()
  }

  def size: Int = buffer.get().size
  def isEmpty: Boolean = buffer.get().isEmpty
  def isFull: Boolean = false
  def drainAll(): Seq[A] = buffer.getAndSet(Vector.empty)
}
