package com.julienstengel.miniactors

/** Distinct genuine actual owner phase sources; a fixed stop cannot masquerade as a selected Receive. */
private[miniactors] enum CaptureObservationSource {
  case Reached, Boundary
}
