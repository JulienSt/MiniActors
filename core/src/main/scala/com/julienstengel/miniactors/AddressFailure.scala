package com.julienstengel.miniactors

/** A rejected address-space transition; no outcome implies resource cleanup. */
enum AddressFailure {
  case UnknownAddress, Unbound, AlreadyBound, ReservationsSealed, Exhausted
}
