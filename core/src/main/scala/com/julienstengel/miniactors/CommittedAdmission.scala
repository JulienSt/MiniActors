// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual admission of a single-use committed request; acceptance is never application. */
enum CommittedAdmission {
  /** The request was enqueued in this real worker's ordinary FIFO. */
  case Accepted
  /** This first send attempt refused admission with the actual backend result. */
  case Rejected(admission: SendResult)
  /** Another send attempt already claimed this request; its original receipt is unchanged. */
  case AlreadySubmitted
}
