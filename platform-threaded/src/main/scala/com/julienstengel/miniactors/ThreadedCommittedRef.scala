// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Typed committed view over one threaded cell's ordinary ref.
  *
  * It adds no projection, queue or executor: requests travel through the
  * cell's own FIFO and terminal seal, and completion is the cell's own, so the
  * committed program stays serial with every other message of that cell.
  * @param ordinary the cell's ordinary ref that admits and seals requests
  * @param committed reads the cell's current committed execution
  * @tparam A the cell's ordinary command type
  * @tparam C committed command type
  * @tparam S immutable committed payload type
  * @tparam R operation result type
  */
private[miniactors] final class ThreadedCommittedRef[A, C, S, R](
    ordinary: WorkerRef[A],
    committed: () => CommittedExecution[A],
) extends CommittedWorkerRef[C, S, R] {
  def readCommitted: S = committed().read[S]
  def send(request: CommittedRequest[C, R]): CommittedAdmission = admit(request, ordinary.send)
  def sealWithTerminal(request: CommittedRequest[C, R]): CommittedAdmission = admit(request, ordinary.sealWithTerminal)
  def pollCompletion: Option[WorkerCompletion] = ordinary.pollCompletion
  def awaitCompletion(timeoutMillis: Long): Option[WorkerCompletion] = ordinary.awaitCompletion(timeoutMillis)
  def name: String = ordinary.name

  /** Claim the request once, offer it through the ordinary lane and settle
    * its receipt as rejected when the cell refused it.
    * @param request single-use committed request
    * @param offer ordinary send or terminal seal of the cell
    * @return Accepted, Rejected with the cell's answer, or AlreadySubmitted
    */
  private def admit(request: CommittedRequest[C, R], offer: A => SendResult): CommittedAdmission = {
    if (!request.canSubmitOnce()) CommittedAdmission.AlreadySubmitted
    else {
      val admission = offer(request.asInstanceOf[A])
      if (admission == SendResult.Enqueued) CommittedAdmission.Accepted
      else {
        val _ = request.rejected(admission)
        CommittedAdmission.Rejected(admission)
      }
    }
  }
}
