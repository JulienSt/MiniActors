// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Whether a genuine one-shot evidence source accepted its original observation. */
private[miniactors] enum CaptureUpdate {
  case Recorded, Unchanged
}
