// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Immutable successor and actual result computed by one serial committed transition.
  * @param state complete next immutable payload
  * @param result operation result published only after the successor
  * @tparam S immutable payload type
  * @tparam R operation result type
  */
final case class CommittedTransition[S, R](state: S, result: R)
