// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Strategy a bounded [[Mailbox]] applies once it is at capacity.
  *
  * `RejectNew` refuses the incoming message and reports
  * [[SendResult.RejectedFull]], leaving the queue's contents untouched.
  * `DropOldest` and `DropNewest` instead evict a queued message to make room
  * and report [[SendResult.DroppedByPolicy]] — the lock-free ring mailbox
  * only implements `RejectNew`; the two drop policies need the vector-based
  * mailbox that can evict and append in one atomic step.
  */
enum OverflowPolicy {
  case RejectNew
  case DropNewest
  case DropOldest
}
