package com.julienstengel.miniactors

/** Actual internal ordinary queue-entry lifecycle; Delivered does not prove application. */
enum CaptureDelivery {
  case NotQueued, Queued, Delivered, Discarded
}
