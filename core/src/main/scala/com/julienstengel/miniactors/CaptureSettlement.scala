package com.julienstengel.miniactors

/** Committed owner verification or genuine framework unavailability; neither implies the other. */
enum CaptureSettlement {
  case Verified
  case Unavailable(issue: CaptureIssue)
}
