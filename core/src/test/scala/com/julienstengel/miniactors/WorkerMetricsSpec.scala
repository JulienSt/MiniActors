// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Pins the metrics snapshot's documented shape: the `zero` value describes a
  * worker that never ran (and is therefore STOPPED, not idle), and the grouped
  * queue/counter sub-shapes carry their values through construction unchanged.
  */
class WorkerMetricsSpec extends AnyFlatSpec with Matchers {

  "WorkerMetrics.zero" should "describe a never-started worker as stopped" in {
    WorkerMetrics.zero.isStopped shouldBe true
    WorkerMetrics.zero.isDraining shouldBe false
  }

  it should "carry empty identity and all-zero queues and counters" in {
    val zero = WorkerMetrics.zero
    zero.workerName shouldBe ""
    zero.workerIndex shouldBe 0
    zero.queues shouldBe WorkerMetrics.QueueDepths(data = 0, admin = 0)
    zero.counters.dataProcessed shouldBe 0
    zero.counters.adminProcessed shouldBe 0
    zero.counters.processed shouldBe 0
    zero.counters.dropped shouldBe 0
    zero.counters.dataRejected shouldBe 0
    zero.counters.adminRejected shouldBe 0
  }

  "a populated snapshot" should "read back its grouped values unchanged" in {
    val metrics = WorkerMetrics(
      workerName = "worker-7",
      workerIndex = 7,
      queues = WorkerMetrics.QueueDepths(data = 12, admin = 3),
      counters = WorkerMetrics.LaneCounters(
        dataProcessed = 100,
        adminProcessed = 8,
        processed = 108,
        dropped = 2,
        dataRejected = 5,
        adminRejected = 0,
      ),
      isStopped = false,
      isDraining = true,
    )

    metrics.workerName shouldBe "worker-7"
    metrics.queues.data shouldBe 12
    metrics.queues.admin shouldBe 3
    metrics.counters.processed shouldBe 108
    metrics.counters.dropped shouldBe 2
    metrics.isDraining shouldBe true
  }

  it should "support snapshot evolution via copy without touching siblings" in {
    val next = WorkerMetrics.zero.copy(
      counters = WorkerMetrics.zero.counters.copy(processed = 1, dataProcessed = 1)
    )
    next.counters.processed shouldBe 1
    next.queues shouldBe WorkerMetrics.zero.queues
    WorkerMetrics.zero.counters.processed shouldBe 0
  }
}
