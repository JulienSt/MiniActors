// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Close observation: only Closed contains an actual terminal ownership receipt. */
enum ScopeClosure {
  case Rejected(failure: ScopeFailure)
  case Pending(failure: Option[ScopeFailure])
  case Closed(receipt: ScopeReceipt)
}
