// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** The single consumed revision of one logical allocation, without retaining its callback or owning worker. Running is published
  * before invoking cleanup; Completed replaces it only after that invocation returns its actual Try. Old revisions are never
  * accumulated, and observing Running cannot be mistaken for completed resource release.
  *
  * @tparam R
  *   actual cleanup result retained after the callback finishes
  */
private[miniactors] enum FinalizerRetirement[R] {
    case Running(revision: Long)
    case Completed(revision: Long, result: Try[R])
}
