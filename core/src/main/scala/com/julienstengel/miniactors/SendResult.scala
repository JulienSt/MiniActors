// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Outcome of one message delivery attempt against a [[Mailbox]] or [[WorkerRef]].
  *
  * `Enqueued` means the message sits in the queue waiting for a handler. The
  * remaining three all mean it never will, for distinct reasons:
  * `RejectedFull` is a `RejectNew` mailbox at capacity, `DroppedByPolicy` is a
  * `DropOldest`/`DropNewest` mailbox that evicted a different message to make
  * room for this one, and `RejectedStopped` is a ref whose worker no longer
  * exists.
  */
enum SendResult {
  case Enqueued
  case RejectedFull
  case DroppedByPolicy
  case RejectedStopped
}
