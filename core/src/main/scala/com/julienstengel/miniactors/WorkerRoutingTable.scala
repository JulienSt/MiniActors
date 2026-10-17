// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.annotation.tailrec

/** Immutable primitive-key routing snapshot. Arrays are private and never mutated after construction.
  * Cold updates copy keys and references; hot lookup allocates no key, Option or closure.
  */
private[miniactors] final class WorkerRoutingTable[A] private (
    private val words: Array[Long],
    private val workers: Vector[WorkerRef[A]]
) {
  /** Resolve a route directly, using the inert rejection ref for unknown words. */
  def lookup(word: Long): WorkerRef[A] = {
    val index = indexOf(word, 0, words.length - 1)
    if (index < 0) WorkerRoutingTable.unbound else workers(index)
  }

  /** Distinguish an unknown word from an existing reservation on cold paths. */
  def get(word: Long): Option[WorkerRef[A]] = {
    val index = indexOf(word, 0, words.length - 1)
    if (index < 0) None else Some(workers(index))
  }

  /** Insert a newly issued word, or replace an existing route on cold paths.
    * Concurrent reservations may commit in a different order from word allocation.
    * @param word existing key or fresh process-wide reservation
    * @param worker actual target or inert reservation marker
    * @return an independent immutable snapshot
    */
  def updated(word: Long, worker: WorkerRef[A]): WorkerRoutingTable[A] = {
    val index = indexOf(word, 0, words.length - 1)
    if (index < 0) new WorkerRoutingTable(words.patch(-index - 1, Array(word), 0),
      workers.patch(-index - 1, Vector(worker), 0))
    else new WorkerRoutingTable(words, workers.updated(index, worker))
  }

  /** Remove an existing key without retaining its worker in the returned snapshot.
    * @param word completed worker key to forget
    * @return the original snapshot when absent, otherwise a copied snapshot
    */
  def removed(word: Long): WorkerRoutingTable[A] = {
    val index = indexOf(word, 0, words.length - 1)
    if (index < 0) this
    else new WorkerRoutingTable(words.patch(index, Array.emptyLongArray, 1), workers.patch(index, Nil, 1))
  }

  /** Count reservations blocked by a new admission seal; this is a cold traversal. */
  def unboundCount: Int = workers.count(_ eq WorkerRoutingTable.unbound)

  @tailrec
  private def indexOf(word: Long, low: Int, high: Int): Int = {
    if (low > high) -low - 1
    else {
      val middle = low + ((high - low) >>> 1)
      val candidate = words(middle)
      if (word == candidate) middle
      else if (word < candidate) indexOf(word, low, middle - 1)
      else indexOf(word, middle + 1, high)
    }
  }
}

/** Empty immutable routing snapshots and their shared resource-free reservation marker. */
private[miniactors] object WorkerRoutingTable {
  val unbound: WorkerRef[Any] = WorkerRef.dead[Any]("unbound-address")
  def empty[A]: WorkerRoutingTable[A] = new WorkerRoutingTable(Array.emptyLongArray, Vector.empty)
}
