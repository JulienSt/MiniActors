// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** System-wide timer facility, shared by every worker in a [[WorkerSystem]],
  * that fires by sending a message to a [[WorkerRef]] rather than invoking a
  * callback — a timer therefore delivers through the same mailbox and
  * overflow policy as any other message.
  *
  * Implementations run their own timer thread (or platform event-loop hook on
  * JS) and fire targets outside any internal lock, so one slow or blocked
  * `send` cannot delay other pending timers.
  *
  * @tparam A message type delivered by a scheduled timer
  */
trait Scheduler {

  /** Fire once after registration and offer the message to the target's data lane.
    *
    * @param delayMs milliseconds to wait before the first delivery
    * @param target worker that receives the timer message
    * @param msg message offered when the timer fires
    * @tparam A message type accepted by the target
    * @return handle that cancels the pending delivery
    */
  def schedule[A](delayMs: Long, target: WorkerRef[A], msg: A): Cancellable

  /** Fire repeatedly — first after `initialDelayMs`, then every `intervalMs`
    * — sending `msg` to `target`'s data lane on each tick until the returned
    * handle is cancelled.
    *
    * @param initialDelayMs milliseconds before the first delivery
    * @param intervalMs milliseconds between later deliveries
    * @param target worker that receives each timer message
    * @param msg message offered on every tick
    * @tparam A message type accepted by the target
    * @return handle that cancels future deliveries
    */
  def scheduleRepeatedly[A](
      initialDelayMs: Long,
      intervalMs: Long,
      target: WorkerRef[A],
      msg: A,
  ): Cancellable
}
