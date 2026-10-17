package com.julienstengel.miniactors

/** Actual outer original-caller phase, independently of invocation and owner verification. */
enum CapturePhysical {
  case NotEntered, Running, Returned, Threw
}

