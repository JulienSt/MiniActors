// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Callback interface for external profiling/metrics systems.
  *
  * Called inline on the hot path — implementations must be cheap. Hook
  * failures are swallowed and never break worker execution. Each callback
  * returns 1 if the hook recorded the event, 0 otherwise, so instrumented call
  * sites can count observation coverage instead of firing into a void; the
  * `noop` hook answers 0 everywhere.
  */
trait InstrumentationHook {

  /** Record a message accepted into a lane.
    *
    * @param workerName stable worker identifier
    * @param isAdmin whether the message entered the admin lane
    * @return `1` if recorded, otherwise `0`
    */
  def recordMessageEnqueued(workerName: String, isAdmin: Boolean): Int

  /** Record a message handled by the behavior.
    *
    * @param workerName stable worker identifier
    * @param isAdmin whether the message came from the admin lane
    * @return `1` if recorded, otherwise `0`
    */
  def recordMessageProcessed(workerName: String, isAdmin: Boolean): Int

  /** Record a message dropped by the overflow policy.
    *
    * @param workerName stable worker identifier
    * @return `1` if recorded, otherwise `0`
    */
  def recordMessageDropped(workerName: String): Int

  /** Record a message rejected at enqueue time.
    *
    * @param workerName stable worker identifier
    * @param isAdmin whether the rejected message targeted the admin lane
    * @return `1` if recorded, otherwise `0`
    */
  def recordMessageRejected(workerName: String, isAdmin: Boolean): Int

  /** Record a behavior replacement taking effect.
    *
    * @param workerName stable worker identifier
    * @return `1` if recorded, otherwise `0`
    */
  def recordBehaviorReplaced(workerName: String): Int

  /** Record a worker's terminal stop.
    *
    * @param workerName stable worker identifier
    * @return `1` if recorded, otherwise `0`
    */
  def recordWorkerStopped(workerName: String): Int
}

object InstrumentationHook {

  /** The do-nothing hook: records no events and answers 0 everywhere. */
  val noop: InstrumentationHook = new InstrumentationHook {
    def recordMessageEnqueued(workerName: String, isAdmin: Boolean): Int = 0
    def recordMessageProcessed(workerName: String, isAdmin: Boolean): Int = 0
    def recordMessageDropped(workerName: String): Int = 0
    def recordMessageRejected(workerName: String, isAdmin: Boolean): Int = 0
    def recordBehaviorReplaced(workerName: String): Int = 0
    def recordWorkerStopped(workerName: String): Int = 0
  }
}
