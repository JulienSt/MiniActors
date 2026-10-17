package miniactors

/** Whether a genuine one-shot evidence source accepted its original observation. */
private[miniactors] enum CaptureUpdate {
  case Recorded, Unchanged
}
