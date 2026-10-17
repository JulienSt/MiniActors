// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual cell-owned original obligations for one weak lifetime.
  * A live cut is provisional; a sealed cut cannot receive another original capture.
  * Invocation, physical exit, owner verification and worker cleanup remain separate facts.
  * @param scope exact weak lifetime of this actual cut
  * @param isSealed whether actual scope departure closed original admission
  * @param tickets original receipts registered before that departure
  * @param evidence compact shared genuine unavailable and physical cleanup source
  */
final case class CaptureCut private[miniactors](scope: CaptureScope[?], isSealed: Boolean, tickets: Vector[CaptureTicket],
    private[miniactors] val evidence: CaptureScopeEvidence = new CaptureScopeEvidence) {
  /** First genuine unavailable observation remains visible after all settled tickets retire. */
  def firstIssue: Option[CaptureIssue] = evidence.firstIssue

  /** Actual scope-relevant worker cleanup; never substituted for the external physical source. */
  def pollCleanup: CaptureCleanup = evidence.pollCleanup
  /** Observe the same tickets' actual subsequent decisions, including from an older cut.
    * Reached B/None discharges preliminary A without waiting for B physical completion.
    * Every remaining ticket is unresolved; this method invents no physical success.
    * @return obligations still owned by this cut's exact lifetime
    */
  def pendingTickets: Vector[CaptureTicket] = tickets.filter(_.isPendingFor(scope))

  /** Cold report fence before the existing owner report transition. Live cuts are provisional.
    * Transfers discharge this lifetime before waiting for another lifetime's physical work.
    * @param deadlineNanos caller's existing absolute System.nanoTime deadline
    * @return whether every obligation physically exited or transferred by that deadline
    */
  def hasPhysicalCompleted(deadlineNanos: Long): Boolean = tickets.forall(_.hasPhysicalCompletedFor(scope, deadlineNanos))

  /** Fence owner verification after its actual report reply, which can precede commit.
    * @param deadlineNanos same original absolute deadline used by the entire report
    * @return whether every obligation genuinely settled or transferred
    */
  def hasSettled(deadlineNanos: Long): Boolean =
    tickets.forall(_.hasSettledFor(scope, deadlineNanos)) && evidence.hasCleanupCompleted(deadlineNanos)
}
