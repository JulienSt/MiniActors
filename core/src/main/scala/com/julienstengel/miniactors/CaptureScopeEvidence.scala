// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference

/** Compact shared scope evidence: old immutable cuts observe genuine later unavailable/cleanup facts. */
private[miniactors] final class CaptureScopeEvidence {
  private val issue = new AtomicReference[Option[CaptureIssue]](None)
  private val cleanup = new AtomicReference[CaptureCleanup](CaptureCleanup.NotRequired)
  private val completed = new CaptureSignal

  def firstIssue: Option[CaptureIssue] = issue.get()
  def pollCleanup: CaptureCleanup = cleanup.get()
  def recordIssue(observed: CaptureIssue): CaptureUpdate =
    if (issue.compareAndSet(None, Some(observed))) CaptureUpdate.Recorded else CaptureUpdate.Unchanged
  def requireCleanup(): CaptureCleanup = cleanup.getAndSet(CaptureCleanup.Pending)
  def finishCleanup(failed: Boolean): CaptureCleanup =
    cleanup.getAndSet(if (failed) CaptureCleanup.Failed else CaptureCleanup.Succeeded)
  def signalCleanup(): CaptureUpdate = completed.complete()
  def hasCleanupCompleted(deadlineNanos: Long): Boolean =
    pollCleanup != CaptureCleanup.Pending || completed.hasCompleted(deadlineNanos)
}
