// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Decision a worker's failure handler returns after a message handler
  * throws.
  *
  * `Stop` tears the worker down permanently: it enters its terminal state and
  * its timers are cancelled. `Restart` instead cancels every active timer and
  * re-enters the worker's initial behavior with fresh state, while the
  * mailbox and the worker's identity (ref, name) survive untouched.
  */
enum FailureDirective {
  case Stop
  case Restart
}