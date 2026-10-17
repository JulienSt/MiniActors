// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec

/** Per-worker keyed timer management for JVM and Native: an immutable key-to-cancellable
  * map in one atomic cell, advanced through compare-and-swap. Re-starting a key
  * replaces the previous registration, and because `cancelActive` swaps the whole
  * map out in one step, an external stop racing the batch thread's timer
  * registrations can never observe or corrupt a half-updated map.
  */
private[miniactors] class ThreadedTimerScheduler[A](
    scheduler: ThreadedScheduler,
    target: WorkerRef[A],
) extends TimerScheduler[A] {

  private val registered: AtomicReference[Map[TimerKey, Cancellable]] =
    new AtomicReference(Map.empty)

  def startSingleTimer(key: TimerKey, msg: A, delayMs: Long): Cancellable = {
    registerOneShot(key, delayMs, () => { val _ = target.send(msg) })
  }

  def startTimerAtFixedRate(key: TimerKey, msg: A, intervalMs: Long): Cancellable = {
    register(key, scheduler.scheduleRepeatedly(intervalMs, intervalMs, target, msg))
  }

  def startSingleAdminTimer(key: TimerKey, msg: A, delayMs: Long): Cancellable = {
    registerOneShot(key, delayMs, () => { val _ = target.sendAdmin(msg) })
  }

  def startAdminTimerAtFixedRate(key: TimerKey, msg: A, intervalMs: Long): Cancellable = {
    register(key, scheduler.scheduleRepeatedlyAdmin(intervalMs, intervalMs, target, msg))
  }

  /** Remove `key` from `registered` via compare-and-swap, then cancel the
    * timer that was there. Cancelling only flips an `AtomicBoolean` on the
    * underlying `TimerEntry` — the dedicated scheduler thread notices it on
    * its next due-scan and drops the entry, unlike the JS side, which clears
    * the browser/Node handle synchronously in the same call.
    *
    * @return 1 if a timer was registered under `key` and got cancelled,
    *         0 if the key was idle
    */
  def cancel(key: TimerKey): Int = {
    removeRegistration(key) match {
      case Some(c) =>
        val _ = c.cancel()
        1
      case None =>
        0
    }
  }

  /** Cancel every timer this worker currently has registered, used when the
    * cell restarts (fresh behavior, stale timers must not survive) or stops.
    * Pool threads can call `register` concurrently with a restart on this
    * same worker, so the `getAndSet` matters for correctness here, not just
    * bookkeeping: whichever entries were not yet visible at the swap belong
    * to the new behavior and are left registered.
    *
    * @return the number of timers that were registered at the moment of the swap
    */
  def cancelActive(): Int = {
    val all = registered.getAndSet(Map.empty)
    all.values.foreach(c => c.cancel())
    all.size
  }

  def isTimerActive(key: TimerKey): Boolean = {
    registered.get().contains(key)
  }

  /** Retire the exact one-shot registration before publishing its message,
    * so a fast worker observes the consumed key as inactive and can re-arm it instead
    * of reporting a spent registration as live. The fired task only removes
    * the mapping if it still points at its own handle — a replacement armed
    * in the meantime must not be swept away.
    *
    * @return the new registration's handle
    */
  private def registerOneShot(key: TimerKey, delayMs: Long, deliver: () => Unit): Cancellable =
    scheduler.scheduleOnce(delayMs, handle => {
      val _ = register(key, handle)
      () => {
        val _ = removeIfCurrent(key, handle)
        deliver()
      }
    })

  private def register(key: TimerKey, cancellable: Cancellable): Cancellable = {
    val _ = cancel(key)
    val _2 = registered.updateAndGet(timers => timers + (key -> cancellable))
    cancellable
  }

  /** Drop the registration under `key` only while it still maps to `expected`.
    * Returns 1 if this call removed it, 0 if the key was idle or already
    * re-armed with a different handle.
    */
  @tailrec
  private def removeIfCurrent(key: TimerKey, expected: Cancellable): Int = {
    val current = registered.get()
    current.get(key) match {
      case Some(c) if c eq expected =>
        if (registered.compareAndSet(current, current - key)) { 1 }
        else { removeIfCurrent(key, expected) }
      case _ =>
        0
    }
  }

  @tailrec
  private def removeRegistration(key: TimerKey): Option[Cancellable] = {
    val current = registered.get()
    current.get(key) match {
      case None =>
        None
      case some =>
        if (registered.compareAndSet(current, current - key)) { some }
        else { removeRegistration(key) }
    }
  }
}
