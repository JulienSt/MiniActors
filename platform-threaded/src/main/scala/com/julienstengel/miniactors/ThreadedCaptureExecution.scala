// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.locks.ReentrantLock
import scala.util.control.Exception.ultimately

/** Original physical bracket; user callbacks never execute under admission coordination. */
private[miniactors] object ThreadedCaptureExecution {
  /** Preserve the whole original callback and exact result/cause without retaining its graph.
    * @param ticket original preallocated cell-owned receipt
    * @param lock actual short admission coordination lock
    * @param custody actual original cell custody, never stored in the ticket
    * @param operation entire original callback including restoration and every original finally
    * @tparam B original result type
    * @return result or refusal; original thrown failures propagate unchanged
    */
  def execute[B](ticket: CaptureTicket, lock: ReentrantLock, custody: ThreadedCaptureCustody,
      operation: () => B): Either[CaptureExecutionRefusal, B] = {
    Locks.runLocked(lock) { custody.enter(ticket) } match {
      case Some(refusal) => Left(refusal)
      case None =>
        Right(ultimately {
          val phase = if (ticket.progress.hasCallbackReturned) CapturePhysical.Returned else CapturePhysical.Threw
          val _ = Locks.runLocked(lock) { custody.exit(ticket, phase) }
          ticket.progress.exited.complete()
        } {
          val result = operation()
          ticket.progress.noteReturn()
          result
        })
    }
  }
}
