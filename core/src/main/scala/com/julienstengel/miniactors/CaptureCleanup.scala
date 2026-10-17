// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Actual worker cleanup evidence for this scope, independently of external physical completion. */
enum CaptureCleanup {
  case NotRequired, Pending, Succeeded, Failed
}
