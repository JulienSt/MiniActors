// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Spawn-time shape of a worker group: naming, sizing, mailbox, and failure policy.
  * Keeping these choices together gives every worker in the group the same
  * lifecycle and backpressure settings.
  *
  * @param name base name used when assigning worker identities
  * @param workerCount number of workers created for the group
  * @param capacity maximum number of queued data messages per worker
  * @param overflowPolicy mailbox result when a worker's data lane is full
  * @param failureHandler directive applied when a worker's message handler throws
  * @param adminBurstLimit maximum admin messages handled before data work
  */
case class WorkerConfig(
    name: String = "worker",
    workerCount: Int = 1,
    capacity: Int = 64,
    overflowPolicy: OverflowPolicy = OverflowPolicy.RejectNew,
    failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
    adminBurstLimit: Int = 16,
) {
  require(workerCount > 0, s"workerCount must be positive, got $workerCount")
  require(capacity > 0, s"capacity must be positive, got $capacity")
  require(name.nonEmpty, "name must not be empty")
  require(adminBurstLimit > 0, s"adminBurstLimit must be positive, got $adminBurstLimit")
}
