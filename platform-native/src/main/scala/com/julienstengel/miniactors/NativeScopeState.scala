// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.collection.immutable.LongMap

/** Cold lifecycle snapshot. Only a physically fenced terminal snapshot drops resources.
  * @param system retained actual threadless or started system
  * @param mailboxes retained prewarms, transferred once to the matching worker
  * @param claimed never-repeated worker preparation identities
  * @param preparing first acquisition and complete prewarm still in flight
  * @param inFlight admitted preparations whose actual resources are not yet settled
  * @param sealedAdmission irreversible refusal of new workers or late route publication
  * @param failure first actual failure, preserved across repeated close
  * @param uncertain unexpected acquisition throw without known physical resources
  * @param terminal compact terminal values after proven physical fences
  */
private[miniactors] final case class NativeScopeState(
    system: Option[NativeWorkerSystem] = None,
    mailboxes: LongMap[Mailbox[?]] = LongMap.empty,
    claimed: Set[Long] = Set.empty,
    preparing: Boolean = false,
    inFlight: Int = 0,
    sealedAdmission: Boolean = false,
    failure: Option[ScopeFailure] = None,
    uncertain: Boolean = false,
    terminal: Option[ScopeReceipt] = None
)
