// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual owner selection, distinct from original admission and physical completion. */
enum CaptureDecision {
  /** The actual state handler reached this scope before selected permission ran.
    * @param scope genuinely selected weak scope, or positively observed None
    */
  case Reached(scope: Option[CaptureScope[?]])

  /** Full or the original caller's fallback claim froze its genuine original custody.
    * @param scope original weak scope, or positively observed original None
    */
  case Fallback(scope: Option[CaptureScope[?]])

  /** The original physical boundary owns this lifetime before target entry; later selection cannot transfer it.
    * @param scope original weak lifetime, or positively observed live None
    */
  case Fixed(scope: Option[CaptureScope[?]])
}
