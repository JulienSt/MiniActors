// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual cell reference with original weak-scope custody, not a committed application-state view.
  * @tparam A accepted ordinary command type
  */
trait CaptureWorkerRef[-A] extends WorkerRef[A] {
  /** Register fixed original A/None custody before an original stop/boundary target enters.
    * This local operation shares actual scope admission/publication/sealing coordination;
    * it performs no ordinary offer, scheduling, message, callback or wait. Original None,
    * actual Closed and Unsupported remain distinct. It cannot create old-session writer custody.
    * @param ticket original preallocated receipt, used once on the physical caller
    * @return actual Boundary/Closed/Unsupported binding, or None for a duplicate receipt
    */
  def captureBoundary(ticket: CaptureTicket): Option[CaptureBinding]

  /** Register original custody atomically with the real ordinary mailbox offer.
    * Full retains the obligation although no message was admitted. Closed admission
    * records Closed without reopening a detached scope. Scheduling happens afterward;
    * retain the ticket if that scheduling step throws after actual admission.
    * @param message original message offered to the existing ordinary mailbox
    * @param ticket preallocated receipt, usable for exactly one submission
    * @return actual SendResult, or None for a duplicate/unsupported ticket without another offer
    */
  def sendCaptured(message: A, ticket: CaptureTicket): Option[SendResult]

  /** Choose original fallback custody unless actual owner selection already won.
    * Call before the original physical fallback, using only its existing timeout/refusal
    * decision. This local coordination adds no actor message, wait budget or physical
    * execution. Reached winners stay selected; Full is already frozen before send returns.
    * Repeated claims observe the same winner. Closed/foreign receipts have no live None scope.
    * @param ticket original receipt of this actual cell's capture
    * @return winning exact custody, or None for a foreign, unbound or Closed receipt
    */
  def claimFallback(ticket: CaptureTicket): Option[CaptureDecision]

  /** Execute the unchanged original callback, including all original finally/restoration,
    * once on its admitting caller after custody arbitration. No runtime lock covers it.
    * Return/throw records physical exit only: actual owner phase evidence must still be
    * verified by an existing transition. The original result or cause propagates unchanged.
    * @param ticket original receipt of this cell
    * @param operation entire original physical callback and its cleanup
    * @tparam B original callback result type
    * @return callback result or typed refusal without executing it
    */
  def executeCaptured[B](ticket: CaptureTicket)(operation: () => B): Either[CaptureExecutionRefusal, B]

  /** Observe actual original/reached custody, including after detachment or stop.
    * A live cut is provisional. An absent scope is not a sealed empty scope.
    * @param scope exact weak scope originally installed on this cell
    * @return actual live/sealed cut, or None for an unknown scope
    */
  def readCaptureCut(scope: CaptureScope[?]): Option[CaptureCut]
}
