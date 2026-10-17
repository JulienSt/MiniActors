// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Interpret real opt-in queue packets without adding arrays or packets to ordinary workers. */
private[miniactors] object CaptureDataLane {
  def isSupported[A](mailbox: DataMailbox[A]): Boolean = mailbox.isInstanceOf[CapturedMailbox[?]]

  /** Offer only through the supported opt-in lane after original custody registration.
    * @param mailbox actual original ordinary mailbox
    * @param message original application message
    * @param ticket receipt paired with this actual queue entry
    * @tparam A original message type
    * @return actual offer result, or stopped refusal for an unsupported internal caller
    */
  def enqueue[A](mailbox: DataMailbox[A], message: A, ticket: CaptureTicket): SendResult = mailbox match {
    case captured: CapturedMailbox[A @unchecked] => captured.enqueueCaptured(message, ticket)
    case _ => SendResult.RejectedStopped
  }

  /** Remove the exact real packet, marking delivery without inspecting application equality.
    * @param mailbox actual original data lane
    * @tparam A original message type
    * @return the actual FIFO message, independently of priority/admin traffic
    */
  def dequeue[A](mailbox: DataMailbox[A]): Option[A] = mailbox match {
    case captured: CapturedMailbox[A @unchecked] => captured.dequeueEntry().map { entry =>
      entry.ticket.foreach(_.progress.recordDelivery(CaptureDelivery.Delivered))
      entry.message
    }
    case _ => mailbox.dequeue()
  }

  /** Physically remove the actual packets before declaring their receipts discarded.
    * @param mailbox actual original data lane, already closed to admission
    * @tparam A original message type
    * @return only receipts of the actual physically drained queue entries
    */
  def drainTickets[A](mailbox: DataMailbox[A]): Vector[CaptureTicket] = mailbox match {
    case captured: CapturedMailbox[A @unchecked] => captured.drainEntries().flatMap(_.ticket).toVector
    case _ => mailbox.drainAll(); Vector.empty
  }
}
