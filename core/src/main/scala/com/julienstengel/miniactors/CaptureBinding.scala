// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual original custody and admission, never application or physical completion evidence. */
enum CaptureBinding {
  /** Bound before the real bounded offer returned; None is observed unassigned scope.
    * @param scope actual original weak scope, or observed live None
    * @param admission real ordinary mailbox outcome
    */
  case Bound(scope: Option[CaptureScope[?]], admission: SendResult)

  /** Capture-only original boundary custody, without an ordinary mailbox offer or selection.
    * @param scope actual original weak lifetime, or positively observed live None
    */
  case Boundary(scope: Option[CaptureScope[?]])

  /** Admission was already closed; the last sealed scope was not reopened. */
  case Closed

  /** This actual cell uses an ordinary mailbox without opt-in packet metadata. */
  case Unsupported
}
