// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Refusal of an original physical bracket; its callback has not executed. */
enum CaptureExecutionRefusal {
  case Foreign, Unsupported, Undecided, WrongCaller, AlreadyEntered
}
