// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Distinct genuine actual owner phase sources; a fixed stop cannot masquerade as a selected Receive. */
private[miniactors] enum CaptureObservationSource {
  case Reached, Boundary
}
