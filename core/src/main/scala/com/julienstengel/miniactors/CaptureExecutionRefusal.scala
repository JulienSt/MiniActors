package com.julienstengel.miniactors

/** Refusal of an original physical bracket; its callback has not executed. */
enum CaptureExecutionRefusal {
  case Foreign, Unsupported, Undecided, WrongCaller, AlreadyEntered
}
