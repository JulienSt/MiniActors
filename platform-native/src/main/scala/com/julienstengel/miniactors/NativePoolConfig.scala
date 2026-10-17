// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Sizing for one `NativeWorkerPool`: how many dedicated OS threads back it
  * (`threadCount`) and how many messages a cell processes per scheduled batch
  * before yielding the thread back to the pool (`throughput`).
  *
  * Read once at pool construction and immutable afterward — a pool's thread
  * count cannot change while cells are running on it. Both fields must be
  * positive, enforced by the `require` calls below.
  */
case class NativePoolConfig(
    threadCount: Int = 1,
    throughput: Int = Int.MaxValue,
) {
  require(threadCount > 0, s"threadCount must be positive, got $threadCount")
  require(throughput > 0, s"throughput must be positive, got $throughput")
}

object NativePoolConfig {

  /** Creates a pool config for workers that may block on I/O or native calls.
    *
    * Supplies `workerCount` shared pool threads and yields after each data
    * message. Workers remain serial but can move between threads. This sizing
    * permits that many simultaneous blocked handlers; it establishes no
    * dedicated worker-to-thread assignment or unconditional starvation bound.
    */
  def blocking(workerCount: Int): NativePoolConfig = {
    NativePoolConfig(threadCount = workerCount, throughput = 1)
  }
}
