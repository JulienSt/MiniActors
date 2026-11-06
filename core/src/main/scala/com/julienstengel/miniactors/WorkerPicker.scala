// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

/** Selects which worker receives a routed message. */
trait WorkerPicker {
  /** Select an index for the current worker group.
    *
    * @param workerCount number of available workers
    * @return index of the selected worker within `[0, workerCount)`
    */
  def pick(workerCount: Int): Int
}

object WorkerPicker {

  /** Select workers in a rotating order so sustained traffic is spread across the group.
    *
    * @return picker that advances one position per selection
    */
  def roundRobin: WorkerPicker = new WorkerPicker {
    private val counter: AtomicInteger = new AtomicInteger(0)
    def pick(workerCount: Int): Int = {
      Math.floorMod(counter.getAndIncrement(), workerCount)
    }
  }

  /** Select a random worker independently for each message, without a shared counter.
    *
    * @return picker backed by the platform thread-local random generator
    */
  def random: WorkerPicker = new WorkerPicker {
    def pick(workerCount: Int): Int = {
      java.util.concurrent.ThreadLocalRandom.current().nextInt(workerCount)
    }
  }

  /** SplitMix64 hash of an atomic sequence counter.
    * Lower contention than AtomicInteger round-robin under high
    * producer counts because the counter increment is the only
    * contended op, and the mix spreads values well.
    *
    * @return picker that hashes an atomic sequence into worker indexes
    */
  def xorShift: WorkerPicker = new WorkerPicker {
    private val seq: AtomicLong = new AtomicLong(0L)

    /** Hash the next sequence number, so concurrent producers contend only on one increment.
      *
      * @param workerCount number of available workers; must be positive
      * @return index of the selected worker within `[0, workerCount)`
      */
    def pick(workerCount: Int): Int = {
      val z = mix64(seq.getAndIncrement())
      Math.floorMod(z, workerCount.toLong).toInt
    }

    private def mix64(n: Long): Long = {
      val first  = (n ^ (n >>> 30)) * 0xbf58476d1ce4e5b9L
      val second = (first ^ (first >>> 27)) * 0x94d049bb133111ebL
      second ^ (second >>> 31)
    }
  }

  /** Stays on the same worker for `burstSize` picks per thread,
    * then reseeds. Good for cache locality when producers send
    * bursts of related messages.
    *
    * @param burstSize picks retained on one worker per thread before reselection
    * @return picker that favors worker reuse within each producer thread
    */
  def threadSticky(burstSize: Int = 16): WorkerPicker = new WorkerPicker {
    private final class StickyState(val currentWorker: Int, val remaining: Int)

    // The classic initialValue override instead of ThreadLocal.withInitial:
    // Scala Native's javalib does not ship the Supplier-based factory, so the
    // withInitial form fails to LINK the moment Native code reaches this
    // picker — the override keeps it usable on every platform.
    private val state: ThreadLocal[StickyState] = new ThreadLocal[StickyState] {
      override def initialValue(): StickyState = new StickyState(currentWorker = 0, remaining = 0)
    }

    /** Keep the calling thread on its current worker until its burst is used up or the group shrank below it, then reseed
      * from the thread-local random generator.
      *
      * @param workerCount number of available workers; must be positive
      * @return index of the selected worker within `[0, workerCount)`
      */
    def pick(workerCount: Int): Int = {
      val current = state.get()
      val next =
        if (current.remaining <= 0 || current.currentWorker >= workerCount) {
          new StickyState(java.util.concurrent.ThreadLocalRandom.current().nextInt(workerCount), burstSize - 1)
        } else {
          new StickyState(current.currentWorker, current.remaining - 1)
        }
      state.set(next)
      next.currentWorker
    }
  }
}
