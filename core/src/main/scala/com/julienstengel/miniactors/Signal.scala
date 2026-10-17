// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Lifecycle event a worker can react to through `Behavior.receiveSignal`,
  * separate from its ordinary message stream.
  *
  * `PostStop` fires exactly once, when the worker enters its terminal stopped
  * state, at every signal handler it accumulated across its behavior
  * transitions — delivered before its active timers are cancelled.
  */
enum Signal {
  case PostStop
}
