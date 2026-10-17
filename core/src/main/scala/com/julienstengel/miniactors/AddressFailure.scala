// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** A rejected address-space transition; no outcome implies resource cleanup. */
enum AddressFailure {
  case UnknownAddress, Unbound, AlreadyBound, ReservationsSealed, Exhausted
}
