// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Internal result chooses a cold behavior branch only after cell coordination ends. */
private[miniactors] enum CaptureReach {
  case Reached, Refused, Invalid
}
