package com.julienstengel.miniactors

/** Directory removal outcome; even Retired says nothing about the worker system's threads. */
enum RetirementOutcome {
  case Retired(completion: WorkerCompletion)
  case Pending
  case CompletionUnsupported
  case Rejected(failure: AddressFailure)
}
