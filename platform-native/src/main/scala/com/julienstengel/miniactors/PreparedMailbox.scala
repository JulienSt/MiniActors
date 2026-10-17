// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Scalar prewarm plan, reserved by the domain before acquiring any Native system.
  * @param workerWord actual already issued directory address word
  * @param capacity requested bounded RejectNew mailbox capacity
  */
final case class PreparedMailbox(workerWord: Long, capacity: Int)
