// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference

/** Preallocated single-use receipt containing no command, state, callback or result payload.
  * Invocation evidence belongs to the original application protocol; physical exit and
  * committed owner verification are separate framework sources.
  */
final class CaptureTicket {
  private val owner = new AtomicReference[Option[CaptureAuthority]](None)
  private val binding = new AtomicReference[Option[CaptureBinding]](None)
  private val decision = new AtomicReference[Option[CaptureDecision]](None)
  private[miniactors] val progress = new CaptureProgress

  /** Actual outer caller exit, never inferred from invocation return or an actor reply. */
  def pollPhysical: CapturePhysical = progress.pollPhysical

  /** Whether the actual owner committed verification after physical exit. */
  def isOwnerVerified: Boolean = progress.isVerified

  /** Actual queue entry outcome; handler return and deferred storage are only Delivered. */
  def pollDelivery: CaptureDelivery = progress.pollDelivery

  /** Genuine owner verification or framework unavailable evidence, separate from physical exit. */
  def pollSettlement: Option[CaptureSettlement] = progress.pollSettlement

  /** Publish only genuinely recorded decision/owner sources outside runtime coordination locks.
    * @return actual settlement snapshot, never an inferred invocation or physical result
    */
  private[miniactors] def publishEvidence(): Option[CaptureSettlement] = {
    val outcome = pollSettlement
    if (pollDecision.nonEmpty) progress.decided.complete()
    if (outcome.nonEmpty) progress.observed.complete()
    outcome
  }

  /** Read actual admission evidence without sending or waiting.
    * @return None before the original submission records its outcome
    */
  def pollBinding: Option[CaptureBinding] = binding.get()

  /** Read the winning custody decision without replacing immutable original admission.
    * @return actual reached selection or frozen fallback, or None while undecided
    */
  def pollDecision: Option[CaptureDecision] = decision.get()

  /** Reserve this receipt once, including across different cells.
    * @param authority payload-free identity of the actual admitting cell
    * @return claimed authority only for the original submission
    */
  private[miniactors] def claim(authority: CaptureAuthority): Option[CaptureAuthority] =
    Option.when(owner.compareAndSet(None, Some(authority)))(authority)

  /** Validate actual cell ownership without retaining that cell or its state graph.
    * @param authority actual cell's payload-free identity
    * @return whether the original submission belongs to that cell
    */
  private[miniactors] def isOwnedBy(authority: CaptureAuthority): Boolean = owner.get().contains(authority)

  /** Determine remaining custody from the actual reached scope or original binding.
    * @param scope exact weak lifetime whose immutable cut is being observed
    * @return true while this ticket remains that lifetime's unresolved obligation
    */
  private[miniactors] def isPendingFor(scope: CaptureScope[?]): Boolean = !progress.isSettled && (pollDecision match {
    case Some(CaptureDecision.Reached(actual)) => actual.contains(scope)
    case Some(CaptureDecision.Fallback(original)) => original.contains(scope)
    case Some(CaptureDecision.Fixed(original)) => original.contains(scope)
    case None => pollBinding match {
      case Some(CaptureBinding.Bound(original, _)) => original.contains(scope)
      case Some(CaptureBinding.Boundary(original)) => original.contains(scope)
      case Some(CaptureBinding.Closed | CaptureBinding.Unsupported) => false
      case None => true
    }
  })

  /** Wait only this lifetime's true physical source, discharging a reached transfer first. */
  private[miniactors] def hasPhysicalCompletedFor(scope: CaptureScope[?], deadlineNanos: Long): Boolean = {
    if (!isPendingFor(scope)) true
    else if (!progress.decided.hasCompleted(deadlineNanos)) !isPendingFor(scope)
    else !isPendingFor(scope) || progress.exited.hasCompleted(deadlineNanos)
  }

  /** Fence the actual committed owner observation using the same original deadline. */
  private[miniactors] def hasSettledFor(scope: CaptureScope[?], deadlineNanos: Long): Boolean = {
    if (!hasPhysicalCompletedFor(scope, deadlineNanos)) false
    else !isPendingFor(scope) || progress.observed.hasCompleted(deadlineNanos)
  }

  /** Publish one winning decision after the corresponding custody exists.
    * The actual owning cell serializes every caller; no arbitrary callback settles this source.
    * @param outcome genuine reached selection or original-scope fallback claim
    * @return the same decision now observable by the original caller and cuts
    */
  private[miniactors] def decide(outcome: CaptureDecision): CaptureDecision = {
    decision.set(Some(outcome))
    outcome
  }

  /** Publish the original cell's actual observation exactly once.
    * @param observation weak custody and actual mailbox result, or actual closure
    * @return one if this call published the binding, zero if already published
    */
  private[miniactors] def record(observation: CaptureBinding): Int =
    if (binding.compareAndSet(None, Some(observation))) 1 else 0
}
