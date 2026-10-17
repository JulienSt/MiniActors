// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Process-local scalar worker identity. The receiving directory validates membership. */
opaque type WorkerAddress[A] = Long

/** Scalar encoding at typed process-local boundaries; decoding never validates membership. */
object WorkerAddress {
  /** Decode a word at a typed boundary; this alone grants no routing authority. */
  inline def fromWord[A](word: Long): WorkerAddress[A] = word

  extension [A](address: WorkerAddress[A]) {
    /** Encode this identity without retaining a worker, directory or mutable cell. */
    inline def word: Long = address
  }
}
