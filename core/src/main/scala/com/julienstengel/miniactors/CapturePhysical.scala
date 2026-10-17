// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual outer original-caller phase, independently of invocation and owner verification. */
enum CapturePhysical {
  case NotEntered, Running, Returned, Threw
}

