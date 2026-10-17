// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual internal ordinary queue-entry lifecycle; Delivered does not prove application. */
enum CaptureDelivery {
  case NotQueued, Queued, Delivered, Discarded
}
