// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Outcome of [[AbstractDispatcher.broadcast]]: how many of the group's
  * workers actually queued the message, since a bounded mailbox under
  * `RejectNew` can turn a broadcast into a partial delivery rather than an
  * all-or-nothing send.
  */
enum BroadcastResult {

  /** Every worker in the group queued the message; `workerCount` is the group size. */
  case Accepted(workerCount: Int)

  /** Only some workers queued the message; `accepted` and `rejected` split the
    * group size between the two outcomes.
    */
  case PartiallyAccepted(accepted: Int, rejected: Int)

  /** No worker in the group queued the message; `workerCount` is the group size. */
  case AllRejected(workerCount: Int)
}
