// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.locks.ReentrantLock

/** Capture-custody side of one threaded cell's ref.
  *
  * Every custody decision runs under the cell's admission lock, so it is
  * ordered against ordinary sends, sealing and stop; ticket evidence is
  * published after the lock is released so evidence observers never run
  * inside admission. The cell keeps its lifecycle flags and scheduling and
  * hands them in, which keeps the custody protocol out of the batch loop.
  * @param mailbox the cell's data mailbox, which must opt into capture to bind receipts
  * @param admissionLock the cell's admission lock shared with ordinary sends
  * @param custody the cell's custody metadata
  * @param isClosed whether the cell has stopped, is draining or is stopping
  * @param schedule submits a batch for the cell when none is pending
  * @tparam A accepted ordinary command type
  */
private[miniactors] final class ThreadedCaptureAdmission[A](
    mailbox: DataMailbox[A],
    admissionLock: ReentrantLock,
    custody: ThreadedCaptureCustody,
    isClosed: () => Boolean,
    schedule: () => Int,
) {

  /** Register the fixed boundary custody for a receipt.
    * @param ticket original preallocated receipt
    * @return Boundary/Closed/Unsupported binding, or None for a duplicate receipt
    */
  def boundary(ticket: CaptureTicket): Option[CaptureBinding] = {
    val binding = Locks.runLocked(admissionLock) {
      custody.boundary(ticket, CaptureDataLane.isSupported(mailbox), isClosed())
    }
    ticket.publishEvidence()
    binding
  }

  /** Bind custody atomically with the mailbox offer, then schedule a batch
    * when the offer reached the mailbox.
    * @param message original message offered to the ordinary mailbox
    * @param ticket preallocated receipt, usable for exactly one submission
    * @return actual SendResult, or None for a duplicate/unsupported ticket
    */
  def admit(message: A, ticket: CaptureTicket): Option[SendResult] = {
    val outcome = Locks.runLocked(admissionLock) { offer(message, ticket) }
    ticket.publishEvidence()
    outcome.filter(result => result == SendResult.Enqueued || result == SendResult.DroppedByPolicy)
      .foreach(_ => schedule())
    outcome
  }

  /** @param scope exact weak scope installed on this cell
    * @return live/sealed cut, or None for an unknown scope
    */
  def read(scope: CaptureScope[?]): Option[CaptureCut] =
    Locks.runLocked(admissionLock) { custody.read(scope) }

  /** @param ticket original receipt of this cell's capture
    * @return winning custody, or None for a foreign, unbound or Closed receipt
    */
  def fallback(ticket: CaptureTicket): Option[CaptureDecision] = {
    val decision = Locks.runLocked(admissionLock) { custody.fallback(ticket) }
    ticket.publishEvidence()
    decision
  }

  /** @param ticket original receipt of this cell
    * @param operation entire original physical callback and its cleanup
    * @tparam B original callback result type
    * @return callback result or typed refusal without executing it
    */
  def execute[B](ticket: CaptureTicket)(operation: () => B): Either[CaptureExecutionRefusal, B] =
    ThreadedCaptureExecution.execute(ticket, admissionLock, custody, operation)

  private def offer(message: A, ticket: CaptureTicket): Option[SendResult] = {
    if (custody.claim(ticket).isEmpty) None
    else if (!CaptureDataLane.isSupported(mailbox)) { ticket.record(CaptureBinding.Unsupported); None }
    else if (isClosed()) {
      ticket.record(CaptureBinding.Closed)
      Some(SendResult.RejectedStopped)
    } else {
      val scope = custody.register(ticket)
      val result = CaptureDataLane.enqueue(mailbox, message, ticket)
      ticket.record(CaptureBinding.Bound(scope, result))
      if (result == SendResult.Enqueued) ticket.progress.recordDelivery(CaptureDelivery.Queued)
      if (result == SendResult.RejectedFull || result == SendResult.DroppedByPolicy) {
        custody.fallback(ticket)
        custody.unavailable(ticket, CaptureIssue.RejectedFull)
      }
      Some(result)
    }
  }
}
