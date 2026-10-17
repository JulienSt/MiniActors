// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Process-local scalar system-scope identity, validated by the receiving scope owner. */
opaque type SystemAddress = Long

/** Scalar encoding at Native scope boundaries; decoding grants no membership. */
object SystemAddress {
  inline def fromWord(word: Long): SystemAddress = word
  extension (address: SystemAddress) {
    inline def word: Long = address
  }
}
