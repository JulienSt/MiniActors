// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Read-only snapshot of a worker's runtime metrics.
  *
  * Queue depths are best-effort snapshots — not linearizable. Counters are
  * monotonically increasing and may be read from any thread. The lane-shaped
  * sub-groups keep the constructor at a readable arity: depth and counter
  * values travel as one [[WorkerMetrics.QueueDepths]] and one
  * [[WorkerMetrics.LaneCounters]] instead of ten loose numbers.
  *
  * @param workerName stable worker identifier
  * @param workerIndex position in the worker group, or zero for a single worker
  * @param queues best-effort depth of each message lane
  * @param counters cumulative per-lane activity counts
  * @param isStopped whether the worker has stopped
  * @param isDraining whether shutdown is processing queued messages
  */
final case class WorkerMetrics(
    workerName: String,
    workerIndex: Int,
    queues: WorkerMetrics.QueueDepths,
    counters: WorkerMetrics.LaneCounters,
    isStopped: Boolean,
    isDraining: Boolean,
)

object WorkerMetrics {

  /** Best-effort snapshot of both lane depths at read time.
    *
    * @param data current data-lane depth
    * @param admin current admin-lane depth
    */
  final case class QueueDepths(
      data: Int,
      admin: Int,
  )

  /** Monotonic per-lane counters used to compare worker activity.
    * `dropped` counts the data lane only because the admin lane is unbounded.
    *
    * @param dataProcessed data-lane messages handled
    * @param adminProcessed admin-lane messages handled
    * @param processed total messages handled across both lanes
    * @param dropped data-lane messages discarded by overflow policy
    * @param dataRejected data-lane messages rejected at enqueue time
    * @param adminRejected admin-lane messages rejected at enqueue time
    */
  final case class LaneCounters(
      dataProcessed: Long,
      adminProcessed: Long,
      processed: Long,
      dropped: Long,
      dataRejected: Long,
      adminRejected: Long,
  )

  /** The all-zero snapshot of a worker that never ran. */
  val zero: WorkerMetrics = WorkerMetrics(
    workerName = "",
    workerIndex = 0,
    queues = QueueDepths(data = 0, admin = 0),
    counters = LaneCounters(
      dataProcessed = 0,
      adminProcessed = 0,
      processed = 0,
      dropped = 0,
      dataRejected = 0,
      adminRejected = 0,
    ),
    isStopped = true,
    isDraining = false,
  )
}
