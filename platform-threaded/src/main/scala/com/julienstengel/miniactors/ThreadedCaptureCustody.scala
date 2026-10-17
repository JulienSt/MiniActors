// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference

/** Original custody metadata of one actual cell; every operation uses its admission lock.
  * It contains weak scope identities and receipts only, never application state or commands.
  */
private[miniactors] final class ThreadedCaptureCustody {
  private val current = new AtomicReference[Option[CaptureScope[?]]](None)
  private val cuts = new AtomicReference[Map[CaptureScope[?], CaptureCut]](Map.empty)
  private val authority = new CaptureAuthority

  /** Claim once for this actual cell without exposing the cell's application graph.
    * @param ticket original preallocated capture receipt
    * @return actual payload-free authority only for a first submission
    */
  def claim(ticket: CaptureTicket): Option[CaptureAuthority] = ticket.claim(authority).map { claimed =>
    ticket.progress.claimCaller(Thread.currentThread().getId)
    claimed
  }

  /** Register fixed original scope before physical boundary entry, independently of queue capacity.
    * @param ticket original preallocated receipt claimed on this caller
    * @param isSupported whether this actual cell opted into capture custody
    * @param isClosed actual admission state read under the same coordination lock
    * @return genuine immutable original boundary/Closed/Unsupported binding, or duplicate
    */
  def boundary(ticket: CaptureTicket, isSupported: Boolean, isClosed: Boolean): Option[CaptureBinding] = {
    if (claim(ticket).isEmpty) None
    else {
      val binding = if (!isSupported) CaptureBinding.Unsupported
        else if (isClosed) CaptureBinding.Closed
        else CaptureBinding.Boundary(register(ticket))
      ticket.record(binding)
      binding match {
        case CaptureBinding.Boundary(original) => ticket.decide(CaptureDecision.Fixed(original))
        case _ => ()
      }
      Some(binding)
    }
  }

  /** Reserve physical entry on the original caller, after the custody winner exists. */
  def enter(ticket: CaptureTicket): Option[CaptureExecutionRefusal] = {
    if (!ticket.isOwnedBy(authority)) Some(CaptureExecutionRefusal.Foreign)
    else if (ticket.pollBinding.contains(CaptureBinding.Unsupported)) Some(CaptureExecutionRefusal.Unsupported)
    else if (ticket.pollDecision.isEmpty && !ticket.pollBinding.contains(CaptureBinding.Closed))
      Some(CaptureExecutionRefusal.Undecided)
    else ticket.progress.enter(Thread.currentThread().getId)
  }

  /** Record outer physical exit only; even a returned callback is not owner verification. */
  def exit(ticket: CaptureTicket, outcome: CapturePhysical): CaptureUpdate = {
    val recorded = ticket.progress.exit(outcome)
    retireScopes(ticket)
    recorded
  }

  /** Publish genuine reached-owner assessment after live state publication and physical exit.
    * @param observation original actual owner's phase assessment, not callback return/throw
    * @return whether the unclassified owned receipt accepted the original assessment
    */
  def observe(observation: CaptureObservation): CaptureUpdate = {
    val ticket = observation.ticket
    if (!ticket.isOwnedBy(authority) || !ticket.progress.isPhysicalDone || ticket.pollSettlement.nonEmpty) CaptureUpdate.Unchanged
    else if (!hasObservationAuthority(observation)) CaptureUpdate.Unchanged
    else observation.outcome match {
        case CaptureSettlement.Verified =>
          val recorded = ticket.progress.verify()
          retireScopes(ticket)
          recorded
        case CaptureSettlement.Unavailable(CaptureIssue.OwnerPhaseFailed) => unavailable(ticket, CaptureIssue.OwnerPhaseFailed)
        case _ => CaptureUpdate.Unchanged
    }
  }

  /** Match the genuine fixed/reached source, never guessing from present scope selection. */
  private def hasObservationAuthority(observation: CaptureObservation): Boolean =
    (observation.source, observation.ticket.pollDecision, observation.ticket.pollBinding) match {
      case (CaptureObservationSource.Reached, Some(CaptureDecision.Reached(_)), Some(CaptureBinding.Bound(_, SendResult.Enqueued))) => true
      case (CaptureObservationSource.Boundary, Some(CaptureDecision.Fixed(_)), Some(CaptureBinding.Boundary(_))) => true
      case _ => false
    }

  /** Preserve genuine unavailable evidence independently of physical exit and owner verification.
    * The scope issue is published before the ticket's settlement: an old-cut reader that sees the settled ticket leave
    * its pending set must also see the compact firstIssue that replaces it.
    */
  def unavailable(ticket: CaptureTicket, issue: CaptureIssue): CaptureUpdate = {
    effectiveScope(ticket).flatMap(cuts.get().get).foreach(_.evidence.recordIssue(issue))
    val recorded = ticket.progress.unavailable(issue)
    retireScopes(ticket)
    recorded
  }

  /** Settle actual queue discard only after the packet was physically removed by drain. */
  def discard(ticket: CaptureTicket): CaptureUpdate = {
    ticket.progress.recordDelivery(CaptureDelivery.Discarded)
    fallback(ticket)
    unavailable(ticket, CaptureIssue.DiscardedBeforeDispatch)
  }

  /** Complete real cleanup and conservatively close delivered-but-unverified application custody.
    * @param cleanup actual PostStop cleanup result, distinct from prior worker failure
    * @param workerFailed whether the real worker retained a primary failure
    * @return private sources to signal after releasing the admission lock
    */
  def finishStop(cleanup: CaptureCleanup, workerFailed: Boolean): (Vector[CaptureTicket], Vector[CaptureScopeEvidence]) = {
    val tickets = cuts.get().valuesIterator.flatMap(_.pendingTickets).toVector.distinct
    tickets.foreach { ticket =>
      fallback(ticket)
      unavailable(ticket, if (workerFailed) CaptureIssue.WorkerFailed else CaptureIssue.StoppedUnobserved)
    }
    val scopes = cuts.get().valuesIterator.map(_.evidence).filter(_.pollCleanup == CaptureCleanup.Pending).toVector
    scopes.foreach { evidence =>
      if (cleanup == CaptureCleanup.Failed) evidence.recordIssue(CaptureIssue.CleanupFailed)
      evidence.finishCleanup(cleanup == CaptureCleanup.Failed)
    }
    tickets -> scopes
  }

  /** Only the winning actual ownership determines which scope receives unavailable evidence. */
  private def effectiveScope(ticket: CaptureTicket): Option[CaptureScope[?]] = ticket.pollDecision.flatMap {
    case CaptureDecision.Reached(scope) => scope
    case CaptureDecision.Fallback(scope) => scope
    case CaptureDecision.Fixed(scope) => scope
  }

  /** Remove finished receipts from their at-most-two actual custody cuts; old cuts share scalar evidence. */
  private def retireScopes(ticket: CaptureTicket): Vector[CaptureScope[?]] = {
    val original = ticket.pollBinding.collect {
      case CaptureBinding.Bound(scope, _) => scope
      case CaptureBinding.Boundary(scope) => scope
    }.flatten
    val scopes = (original.toVector ++ effectiveScope(ticket)).distinct
    if (ticket.progress.isSettled) scopes.foreach { scope =>
      val _ = cuts.updateAndGet(entries => entries.get(scope).fold(entries) { cut =>
        entries.updated(scope, cut.copy(tickets = cut.tickets.filterNot(_ eq ticket)))
      })
    }
    scopes
  }

  /** Register before the actual mailbox offer, retaining even a Full obligation.
    * @param ticket original receipt, already claimed by this cell's submission
    * @return actual published weak scope, or observed None
    */
  def register(ticket: CaptureTicket): Option[CaptureScope[?]] = {
    current.get().foreach { scope =>
      val _ = cuts.updateAndGet(entries => entries.updated(scope,
        entries(scope).copy(tickets = entries(scope).tickets :+ ticket)))
    }
    current.get()
  }

  /** Publish only after actual behavior resolution, atomically sealing the predecessor.
    * @param next narrow scope of the fully resolved successor
    * @return one for an accepted successor, zero for attempted sealed-identity reuse
    */
  def publish(next: Option[CaptureScope[?]]): Int = {
    if (next == current.get()) 1
    else if (next.exists(scope => !scope.isAlive)) 0
    else if (next.exists(scope => cuts.get().get(scope).exists(_.isSealed))) 0
    else {
      sealCurrent()
      next.foreach { scope =>
        val _ = cuts.updateAndGet(entries => entries.updated(scope,
          entries.getOrElse(scope, CaptureCut(scope, false, Vector.empty))))
      }
      current.set(next)
      1
    }
  }

  /** Close actual current capture ownership before physical stop cleanup begins.
    * @return one after sealing and removing current selection
    */
  def seal(): Int = {
    cuts.get().valuesIterator.filter(cut => current.get().contains(cut.scope) || cut.pendingTickets.nonEmpty)
      .foreach(_.evidence.requireCleanup())
    val _ = cuts.updateAndGet(_.map((scope, cut) => scope -> cut.copy(isSealed = true)))
    current.set(None)
    1
  }

  /** Read the actual exact-scope cut under the owning cell's coordination.
    * @param scope original installed weak identity
    * @return live or sealed original custody, or unknown identity
    */
  def read(scope: CaptureScope[?]): Option[CaptureCut] = {
    val _ = pruneFinishedScopes()
    cuts.get().get(scope)
  }

  /** Prune only dead finished history at actual committed lifecycle maintenance or cut reads.
    * Current selection, physical/application custody and actual pending cleanup remain owned.
    * Old immutable cuts keep their genuine compact evidence independently of registry removal.
    * @return retained narrow scope inventory, never application state
    */
  def pruneFinishedScopes(): Map[CaptureScope[?], CaptureCut] = cuts.updateAndGet(_.filter { (identity, cut) =>
    current.get().contains(identity) || identity.isAlive || cut.pendingTickets.nonEmpty || cut.pollCleanup == CaptureCleanup.Pending
  })

  /** Transfer only a genuinely admitted ticket before executing its cold selected branch.
    * @param ticket receipt belonging to this actual cell
    * @param selected exact scope selected by actual policy, independent of current publication
    * @return typed branch choice; invalid ownership/sealed selection cannot authorize permission
    */
  def reach(ticket: CaptureTicket, selected: Option[CaptureScope[?]]): CaptureReach = {
    if (!ticket.isOwnedBy(authority)) CaptureReach.Invalid
    else ticket.pollBinding match {
      case Some(CaptureBinding.Bound(_, SendResult.Enqueued)) =>
        if (ticket.pollDecision.nonEmpty) CaptureReach.Refused
        else if (selected.exists(scope => !scope.isAlive || cuts.get().get(scope).exists(_.isSealed))) CaptureReach.Invalid
        else {
          selected.foreach(scope => registerSelection(scope, ticket))
          ticket.decide(CaptureDecision.Reached(selected))
          CaptureReach.Reached
        }
      case Some(CaptureBinding.Bound(_, _)) => CaptureReach.Refused
      case _ => CaptureReach.Invalid
    }
  }

  /** Freeze original fallback custody or observe the actual reached winner under the same lock.
    * @param ticket actual cell-owned receipt retained before original admission
    * @return existing/new winning custody; foreign, Closed or not-yet-bound is unavailable
    */
  def fallback(ticket: CaptureTicket): Option[CaptureDecision] = {
    if (!ticket.isOwnedBy(authority)) None
    else ticket.pollDecision.orElse {
      ticket.pollBinding match {
        case Some(CaptureBinding.Bound(original, _)) => Some(ticket.decide(CaptureDecision.Fallback(original)))
        case _ => None
      }
    }
  }

  /** Register actual selected custody before publishing the ticket's reached decision.
    * @param scope actual selected weak lifetime
    * @param ticket original receipt, never a command or permission callback
    * @return current selected cut after registering that receipt at most once
    */
  private def registerSelection(scope: CaptureScope[?], ticket: CaptureTicket): CaptureCut = {
    val previous = cuts.get().getOrElse(scope, CaptureCut(scope, false, Vector.empty))
    val next = if (previous.tickets.contains(ticket)) previous else previous.copy(tickets = previous.tickets :+ ticket)
    val _ = cuts.updateAndGet(_.updated(scope, next))
    next
  }

  /** Seal only the actual predecessor; receipts remain original custody evidence.
    * @return number of scopes sealed by this operation
    */
  private def sealCurrent(): Int = {
    current.get().fold(0) { scope =>
      val _ = cuts.updateAndGet(entries => entries.updated(scope, entries(scope).copy(isSealed = true)))
      1
    }
  }
}
