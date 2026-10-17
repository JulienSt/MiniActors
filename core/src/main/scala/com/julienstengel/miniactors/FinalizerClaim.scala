// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Outcome of the actual atomic ownership claim, separate from cleanup completion.
  *
  * Claimed means this cell installed its private owner token on a fresh logical key. Unavailable leaves the existing token
  * unchanged. Neither outcome invokes a resource callback or represents a worker-termination acknowledgement.
  */
private[miniactors] enum FinalizerClaim {
    case Claimed
    case Unavailable
}
