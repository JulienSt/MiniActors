// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong, AtomicReference}

/** Payload-free physical and committed owner evidence; no caller Thread, result or Throwable is retained. */
private[miniactors] final class CaptureProgress {
  private val caller = new AtomicLong(-1L)
  private val physical = new AtomicReference[CapturePhysical](CapturePhysical.NotEntered)
  private val callbackReturned = new AtomicBoolean(false)
  private val settlement = new AtomicReference[Option[CaptureSettlement]](None)
  private val delivery = new AtomicReference[CaptureDelivery](CaptureDelivery.NotQueued)
  val decided = new CaptureSignal
  val exited = new CaptureSignal
  val observed = new CaptureSignal

  def claimCaller(threadId: Long): CaptureUpdate =
    if (caller.compareAndSet(-1L, threadId)) CaptureUpdate.Recorded else CaptureUpdate.Unchanged
  def pollPhysical: CapturePhysical = physical.get()
  def pollSettlement: Option[CaptureSettlement] = settlement.get()
  def pollDelivery: CaptureDelivery = delivery.get()
  def isVerified: Boolean = pollSettlement.contains(CaptureSettlement.Verified)
  def isPhysicalDone: Boolean = pollPhysical == CapturePhysical.Returned || pollPhysical == CapturePhysical.Threw
  def isSettled: Boolean = isPhysicalDone && pollSettlement.nonEmpty
  def hasCallbackReturned: Boolean = callbackReturned.get()
  def noteReturn(): CaptureUpdate =
    if (callbackReturned.compareAndSet(false, true)) CaptureUpdate.Recorded else CaptureUpdate.Unchanged
  def recordDelivery(observed: CaptureDelivery): CaptureDelivery = delivery.getAndSet(observed)

  /** Reserve entry exactly once on the original submitting caller.
    * @param threadId actual runtime thread identity, retained as a scalar only
    * @return refusal without execution, or None for the genuine first entry
    */
  def enter(threadId: Long): Option[CaptureExecutionRefusal] = {
    if (caller.get() != threadId) Some(CaptureExecutionRefusal.WrongCaller)
    else if (physical.compareAndSet(CapturePhysical.NotEntered, CapturePhysical.Running)) None
    else Some(CaptureExecutionRefusal.AlreadyEntered)
  }

  def exit(outcome: CapturePhysical): CaptureUpdate =
    if (physical.compareAndSet(CapturePhysical.Running, outcome)) CaptureUpdate.Recorded else CaptureUpdate.Unchanged
  def verify(): CaptureUpdate =
    if (isPhysicalDone && settlement.compareAndSet(None, Some(CaptureSettlement.Verified))) CaptureUpdate.Recorded
    else CaptureUpdate.Unchanged
  def unavailable(issue: CaptureIssue): CaptureUpdate =
    if (settlement.compareAndSet(None, Some(CaptureSettlement.Unavailable(issue)))) CaptureUpdate.Recorded
    else CaptureUpdate.Unchanged
}
