package com.julienstengel.miniactors

/** Compact genuine unavailable evidence, without retaining an application cause or payload. */
enum CaptureIssue {
  case RejectedFull, DiscardedBeforeDispatch, StoppedUnobserved, WorkerFailed, CleanupFailed, OwnerPhaseFailed
}
