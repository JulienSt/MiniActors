// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.util.Try

/** Per-worker keyed timer facility handed to `Behavior.withTimerScheduler` factories.
  *
  * Keys are [[TimerKey]] values (never `Any`), and every start method returns
  * the timer's [[Cancellable]] so a caller can cancel by handle without
  * remembering the key. Starting a timer under an already-active key replaces
  * the previous registration.
  *
  * @tparam A message type delivered by timers from this scheduler
  */
trait TimerScheduler[A] {

  /** Schedule a one-shot timer that delivers via the data lane. Replaces any
    * active timer under the same key and returns the new registration's handle.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg message delivered when the timer fires
    * @param delayMs milliseconds before the one-shot delivery
    * @return handle for cancelling this timer registration
    */
  def startSingleTimer(key: TimerKey, msg: A, delayMs: Long): Cancellable

  /** Arm a one-shot timer whose only cancellation identity is its KEY: the same
    * registration as [[startSingleTimer]], without handing back the handle. For
    * slot-keyed consumers (cancel-by-key callers) the returned Cancellable is
    * redundant surface a value-flow-disciplined caller could never meaningfully
    * use; the Try carries the one thing that can genuinely go wrong, a
    * scheduler that refuses the registration.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg message delivered when the timer fires
    * @param delayMs milliseconds before the one-shot delivery
    * @return success when registration is accepted, otherwise the scheduler failure
    */
  final def armSingleTimer(key: TimerKey, msg: A, delayMs: Long): Try[Unit] =
    Try { val _ = startSingleTimer(key, msg, delayMs) }

  /** Arm a one-shot timer and hand the scheduler back for fluent chaining.
    * Slot-keyed callers can thread this value through their state and later
    * cancel by key; use [[armSingleTimer]] when a `Try` failure channel is needed.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg message delivered when the timer fires
    * @param delayMs milliseconds before the one-shot delivery
    * @return this scheduler so callers can continue configuring timers
    */
  final def armTimer(key: TimerKey, msg: A, delayMs: Long): TimerScheduler[A] = {
    val _ = startSingleTimer(key, msg, delayMs)
    this
  }

  /** Cancel the timer under KEY and hand the scheduler back for fluent
    * chaining, the slot-keyed sibling of [[cancel]]: a caller that arms and
    * clears by key can thread one scheduler value through its state instead
    * of receiving a cancelled-count it has no use for.
    *
    * @param key identity of the timer registration to cancel
    * @return this scheduler so callers can continue configuring timers
    */
  final def clearTimer(key: TimerKey): TimerScheduler[A] = {
    val _ = cancel(key)
    this
  }

  /** Schedule a repeating timer that delivers via the data lane. Replaces any
    * active timer under the same key and returns the new registration's handle.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg message delivered on each tick
    * @param intervalMs milliseconds between deliveries
    * @return handle for cancelling this timer registration
    */
  def startTimerAtFixedRate(key: TimerKey, msg: A, intervalMs: Long): Cancellable

  /** Schedule a one-shot timer that delivers via the admin lane. Use for urgent
    * control messages (deadlines, stop signals) that must not be delayed behind
    * data traffic.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg control message delivered when the timer fires
    * @param delayMs milliseconds before the one-shot delivery
    * @return handle for cancelling this timer registration
    */
  def startSingleAdminTimer(key: TimerKey, msg: A, delayMs: Long): Cancellable

  /** Schedule a repeating timer that delivers via the admin lane. Replaces any
    * active timer under the same key and returns the new registration's handle.
    *
    * @param key identity used to replace or cancel this timer
    * @param msg control message delivered on each tick
    * @param intervalMs milliseconds between deliveries
    * @return handle for cancelling this timer registration
    */
  def startAdminTimerAtFixedRate(key: TimerKey, msg: A, intervalMs: Long): Cancellable

  /** Cancel the timer registered under `key`.
    *
    * @return 1 if an active timer was cancelled, 0 if the key was idle
    * @param key identity of the timer registration to cancel
    */
  def cancel(key: TimerKey): Int

  /** Cancel every currently active timer.
    *
    * @return the number of timers that were cancelled
    */
  def cancelActive(): Int

  /** True while a timer is registered under `key`. A fired one-shot retires
    * its registration, so this answers false once the delivery happened —
    * only pending one-shots and live repeating timers count as active.
    *
    * @param key identity of the timer registration to inspect
    * @return whether an active registration currently uses `key`
    */
  def isTimerActive(key: TimerKey): Boolean
}
