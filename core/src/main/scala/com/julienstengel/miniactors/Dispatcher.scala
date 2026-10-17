// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Routing facade over a group of workers: distributes messages across the
  * group by strategy, index, key, or broadcast. Obtained from
  * `WorkerSystem.spawnGroup`; see [[AbstractDispatcher]] for the shared
  * routing arithmetic.
  *
  * @tparam A message type accepted by the worker group
  */
trait Dispatcher[-A] {

  /** Route one message to a worker chosen by the dispatcher's strategy.
    *
    * @param msg message offered to the selected worker
    * @return outcome reported by that worker's mailbox
    */
  def route(msg: A): SendResult

  /** Route to the worker at `index`, wrapping it into the group's range.
    *
    * @param index requested worker position; any integer maps into the group
    * @param msg message offered to the selected worker
    * @return outcome reported by that worker's mailbox
    */
  def routeBy(index: Int, msg: A): SendResult

  /** Route by key so equal keys select the same worker in a fixed-size group.
    *
    * @param key value mapped onto a worker position
    * @param msg message offered to the selected worker
    * @return outcome reported by that worker's mailbox
    */
  def routeByKey(key: Long, msg: A): SendResult

  /** Send the message independently to every worker in the group.
    *
    * @param msg message offered to each worker
    * @return accepted and rejected delivery counts for the group
    */
  def broadcast(msg: A): BroadcastResult

  /** The number of workers in the group.
    *
    * @return positive group size
    */
  def workerCount: Int

  /** The ref of the worker at `index`, wrapping it into the group's range.
    *
    * @param index requested worker position; any integer maps into the group
    * @return reference for the selected worker
    */
  def worker(index: Int): WorkerRef[A]
}
