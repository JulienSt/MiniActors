// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Multi-threaded dispatcher for JVM and Native. Unlike the JS dispatcher, `route`
  * can be called concurrently by any number of producer threads at once —
  * pool workers, other actors, or external callers — so `picker` must itself
  * be thread-safe (see `WorkerPicker`'s atomic-based implementations); the
  * dispatcher does no locking of its own around the pick-then-send sequence.
  */
private[miniactors] class ThreadedDispatcher[A](
    workers: IndexedSeq[WorkerRef[A]],
    picker: WorkerPicker = WorkerPicker.roundRobin,
) extends AbstractDispatcher[A](workers) {

  /** Pick one worker via `picker` and forward `msg` to it. May race other
    * threads calling `route` on the same dispatcher at the same time; the
    * routing decision itself never blocks, only the target worker's mailbox
    * enqueue can reject under contention or overflow.
    *
    * @return the chosen worker's [[SendResult]] (`Enqueued`, `RejectedFull`,
    *         `DroppedByPolicy`, or `RejectedStopped`)
    */
  override def route(msg: A): SendResult = {
    val idx = picker.pick(workers.size)
    workers(idx).send(msg)
  }
}
