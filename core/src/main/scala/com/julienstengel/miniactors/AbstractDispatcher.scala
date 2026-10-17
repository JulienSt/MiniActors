// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Provides shared index, key, and broadcast routing for a non-empty worker group.
  * Subclasses choose the concurrent strategy for ordinary routing, while this
  * class ensures direct indexes always wrap into the valid worker range.
  *
  * @param workers references routed by this dispatcher
  * @tparam A message type accepted by the group
  * @throws IllegalArgumentException when `workers` is empty
  */
abstract class AbstractDispatcher[A](
    private val workers: IndexedSeq[WorkerRef[A]]
) extends Dispatcher[A] {
  require(workers.nonEmpty, "Dispatcher requires at least one worker")

  /** Number of worker references routed by this dispatcher.
    *
    * @return positive group size
    */
  def workerCount: Int = workers.size

  /** Route to the worker at `index`, wrapping the index into the group range.
    *
    * @param index requested worker position
    * @param msg message offered to the selected worker
    * @return outcome reported by that worker's mailbox
    */
  def routeBy(index: Int, msg: A): SendResult = {
    workers(Math.floorMod(index, workers.size)).send(msg)
  }

  /** Route by key so equal keys select the same worker within this group.
    *
    * @param key value mapped to a worker index
    * @param msg message offered to the selected worker
    * @return outcome reported by that worker's mailbox
    */
  def routeByKey(key: Long, msg: A): SendResult = {
    routeBy(Math.floorMod(key, workers.size.toLong).toInt, msg)
  }

  /** Send `msg` to every worker in the group independently, tallying how many
    * queued it against how many rejected it (full mailbox, stopped worker, ...).
    *
    * @param msg message offered independently to every worker
    * @return [[BroadcastResult.Accepted]] if every worker queued the message,
    *         [[BroadcastResult.AllRejected]] if none did, otherwise
    *         [[BroadcastResult.PartiallyAccepted]] with the accepted/rejected split
    */
  def broadcast(msg: A): BroadcastResult = {
    val (accepted, rejected) = workers.foldLeft((0, 0)) { case ((ok, ko), ref) =>
      ref.send(msg) match {
        case SendResult.Enqueued => (ok + 1, ko)
        case _                   => (ok, ko + 1)
      }
    }
    if (rejected == 0) BroadcastResult.Accepted(accepted)
    else if (accepted == 0) BroadcastResult.AllRejected(workers.size)
    else BroadcastResult.PartiallyAccepted(accepted, rejected)
  }

  /** Return the worker reference at `index`, wrapping it into the group range.
    *
    * @param index requested worker position
    * @return reference for the selected worker
    */
  def worker(index: Int): WorkerRef[A] = {
    workers(Math.floorMod(index, workers.size))
  }
}
