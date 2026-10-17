// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Compact terminal values, retained after live system/mailbox ownership is released. */
enum ScopeReceipt {
  case NotAcquired(failure: Option[ScopeFailure])
  case SystemTerminated(workerCompletions: Vector[WorkerCompletion], failure: Option[ScopeFailure])
}
