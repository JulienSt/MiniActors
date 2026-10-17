// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Requested teardown behavior for [[WorkerSystem.shutdown]].
  *
  * `GracefulDrain` lets each worker finish everything already sitting in its
  * mailbox before it stops, so in-flight work completes. `Immediate` discards
  * every worker's queued messages and stops it right away, trading queued
  * work for a faster teardown.
  */
enum ShutdownMode {
  case GracefulDrain
  case Immediate
}
