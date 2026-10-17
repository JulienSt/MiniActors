// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Function that spawns a new worker onto the system's pool. Threaded into
  * each cell so `ctx.spawn` can create children without the cell referencing
  * the system class directly.
  */
private[miniactors] trait SpawnFunction {

  /** Spawn a single worker onto whichever `ThreadedWorkerPool` this instance is
    * bound to. `ThreadedWorkerSystem` hands each cell a pool-specific instance
    * (see `spawnFnForPool`), so a child spawned via `ctx.spawn` lands on its
    * parent's pool rather than always falling back to the system's default —
    * unlike the JS side, where every worker necessarily shares the one event
    * loop and there is no pool to preserve.
    *
    * @return the new worker's [[WorkerRef]]
    */
  def apply[B](
      name: String,
      behavior: Behavior[B],
      capacity: Int,
      overflowPolicy: OverflowPolicy,
      failureHandler: Throwable => FailureDirective,
  ): WorkerRef[B]
}
