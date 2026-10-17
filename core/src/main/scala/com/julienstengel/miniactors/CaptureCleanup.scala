package com.julienstengel.miniactors

/** Actual worker cleanup evidence for this scope, independently of external physical completion. */
enum CaptureCleanup {
  case NotRequired, Pending, Succeeded, Failed
}
