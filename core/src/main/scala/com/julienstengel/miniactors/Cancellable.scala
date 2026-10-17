// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Handle to one timer registration, returned by every `Scheduler` and
  * `TimerScheduler` start method so a caller can cancel later without holding
  * onto the original key or target ref.
  *
  * Cancelling is idempotent and safe from any thread: a timer that already
  * fired or was cancelled earlier just reports that this call had no effect,
  * it never throws or blocks waiting on the timer thread.
  */
trait Cancellable {

  /** Cancel the represented timer registration.
    *
    * @return 1 if this call cancelled it, 0 if it had already fired or was cancelled before
    */
  def cancel(): Int
}

object Cancellable {

  /** A handle for a timer that was never actually armed, so cancelling it is
    * always a no-op that reports 0.
    */
  val noop: Cancellable = new Cancellable {
    def cancel(): Int = 0
  }
}
