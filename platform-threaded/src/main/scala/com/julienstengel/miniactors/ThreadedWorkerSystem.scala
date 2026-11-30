// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.locks.ReentrantLock
import scala.annotation.tailrec
import scala.util.Try
import scala.util.control.Exception.catchingPromiscuously

/** Worker system for the threaded runtime: one shared scheduler thread, one
  * default batch pool (more can be created), and an atomic registry of the
  * spawned cells so shutdown can drain or stop the whole population. A
  * registration drops cells that already stopped, so a long-running system
  * that spawns short-lived workers keeps a bounded registry. A scoped system
  * keeps every cell instead, because its closing receipt lists each worker's
  * completion.
  */
private[miniactors] class ThreadedWorkerSystem[C, P <: ThreadedWorkerPool](
    defaultPoolConfig: C,
    makePool: C => P,
    private val nativeScheduler: ThreadedScheduler,
    preparedDefaultPool: Option[P] = None,
    keepsStoppedCells: Boolean = false,
) extends WorkerSystem {

  private val shutdownFlag: AtomicBoolean = new AtomicBoolean(false)
  private val lifecycleLock: ReentrantLock = new ReentrantLock()
  private val defaultPool: P = {
    try preparedDefaultPool.getOrElse(makePool(defaultPoolConfig))
    catch {
      case failure: Throwable =>
        // Scheduler ownership was transferred through the constructor before
        // makePool ran. No system escapes on failure to shut it down later.
        try {
          try {
            nativeScheduler.hasStoppedAfterAcquisition() match {
              case Left(cleanupFailure) =>
                if (cleanupFailure ne failure) failure.addSuppressed(cleanupFailure)
              case Right(_) => ()
            }
          }
          catch {
            case cleanupFailure: Throwable =>
              if (cleanupFailure ne failure) failure.addSuppressed(cleanupFailure)
          }
          throw failure
        } finally {
          // Even a failing suppression/cleanup path must preserve the original
          // constructor failure and its fatal/interruption category.
          throw failure
        }
    }
  }
  private val allPools: AtomicReference[List[P]] = new AtomicReference(defaultPool :: Nil)
  private val allCells: AtomicReference[List[ThreadedWorkerCell[?]]] = new AtomicReference(Nil)
  private val shutdownThread: AtomicReference[Option[Thread]] = new AtomicReference(None)

  def scheduler: Scheduler = nativeScheduler

  def isShutdown: Boolean = shutdownFlag.get()

  /** Start a fully retained threadless system at the cold ownership boundary.
    * Ordinary platform constructors still start directly; only prepared callers defer.
    * @return actual newly started thread count or the original startup failure
    */
  private[miniactors] def startPreparedSystem(): Try[Int] =
    catchingPromiscuously[Int](classOf[Throwable]).withTry(nativeScheduler.start() + defaultPool.start())

  /** Capture actual completions only after the caller proves the physical system fence.
    * Includes cells registered by a spawn that failed before returning its reference.
    * @return original completion values; no worker or system handles escape
    */
  private[miniactors] def readFencedCompletions: Vector[WorkerCompletion] =
    allCells.get().iterator.flatMap(_.ref.pollCompletion).toVector

  /** Count the cells the registry still holds, so a long-running system can prove it does not keep workers that stopped.
    * @return number of registered cells
    */
  private[miniactors] def measureRegistrySize: Int = allCells.get().size

  /** Hand out a prewarmed RejectNew mailbox for latency-sensitive spawns. */
  def createPrewarmedMailbox[A](capacity: Int): Mailbox[A] = {
    isNotShutdown()
    createMailbox[A](capacity, OverflowPolicy.RejectNew)
  }

  /** Close system admission and request serial worker stopping. GracefulDrain
    * processes admitted queues; Immediate discards queued work after an active
    * handler returns. Timers stop first. A coordinator closes pools only after
    * all cells finish PostStop; there is no hidden drain timeout or interruption.
    * This call initiates shutdown; use hasTerminated to await completion.
    *
    * @return 1 if this call initiated the shutdown, 0 if the system was
    *         already shutting down (the first call's mode wins)
    */
  def shutdown(mode: ShutdownMode): Int = {
    if (Locks.runLocked(lifecycleLock) { shutdownFlag.compareAndSet(false, true) }) {
      mode match {
        case ShutdownMode.GracefulDrain =>
          nativeScheduler.shutdown()
          allCells.get().foreach(_.drain())
          beginPoolShutdown()

        case ShutdownMode.Immediate =>
          allCells.get().foreach(_.stop())
          nativeScheduler.shutdown()
          beginPoolShutdown()
      }
      1
    } else {
      0
    }
  }

  /** Join every pool's threads and the scheduler's timer thread, each capped
    * against a shared `timeoutMs` deadline so pools checked later do not get
    * more time than the ones checked first. Unlike the JS side, this
    * genuinely blocks the calling thread — Native has real OS threads to
    * wait on, not just event-loop batches to poll.
    *
    * @return true if every pool and the scheduler terminated before the
    *         shared deadline passed
    */
  def hasTerminated(timeoutMs: Long): Boolean = {
    require(timeoutMs >= 0, "timeoutMs must be non-negative")
    val deadline = System.currentTimeMillis() + timeoutMs
    val coordinatorDone = shutdownThread.get().exists { thread =>
      val remaining = deadline - System.currentTimeMillis()
      if (remaining > 0) { nativeScheduler.hasThreadTerminated(thread, remaining) }
      !thread.isAlive
    }
    val poolsDone = allPools.get().forall { pool =>
      val remaining = deadline - System.currentTimeMillis()
      pool.hasTerminated(math.max(0L, remaining))
    }
    val schedulerRemaining = deadline - System.currentTimeMillis()
    val schedulerDone = nativeScheduler.hasTerminated(math.max(0L, schedulerRemaining))
    coordinatorDone && allCells.get().forall(_.isStopped) && poolsDone && schedulerDone
  }

  /** Spawn a routed group on the default pool, defaulting to round-robin
    * picking. See the `picker` overload to choose a different distribution
    * strategy, or `spawnGroupOn` to target a pool other than the default.
    */
  def spawnGroup[A](
      config: WorkerConfig,
      behavior: Behavior[A],
  ): Dispatcher[A] = {
    spawnGroupOn(defaultPool, config, behavior)
  }

  /** Spawn a routed group whose dispatcher uses the supplied picker. */
  def spawnGroup[A](
      config: WorkerConfig,
      behavior: Behavior[A],
      picker: WorkerPicker,
  ): Dispatcher[A] = {
    spawnGroupOn(defaultPool, config, behavior, picker)
  }

  /** Spawn one worker on the default pool. Picks the mailbox implementation
    * from `overflowPolicy`: the lock-free ring for `RejectNew`, the
    * CAS-vector mailbox for the drop policies (see `createMailbox`).
    *
    * @return the new worker's [[WorkerRef]]
    */
  def spawnSingle[A](
      name: String,
      capacity: Int,
      overflowPolicy: OverflowPolicy,
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = {
    val mailbox = createMailbox[A](capacity, overflowPolicy)
    spawnSingleWithMailboxOn(defaultPool, name, mailbox, behavior, failureHandler, adminBurstLimit)
  }

  /** Spawn a growable ordinary FIFO worker through the same lifecycle registration as bounded workers. */
  def spawnGrowableSingle[A](
      name: String,
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    require(name.nonEmpty, "name must not be empty")
    require(adminBurstLimit > 0, s"adminBurstLimit must be positive, got $adminBurstLimit")
    startCell(createCell(defaultPool, name, workerIndex = 0, new GrowableMailbox[A], behavior,
      failureHandler, adminBurstLimit, () => None))
  }

  /** Spawn committed state in the same registered serial cell and ordinary growable FIFO.
    * @return actual typed cell handle; ordinary replacement is intentionally unavailable
    */
  override def spawnCommittedSingle[A, S, R](
      name: String,
      initial: S,
      receive: (S, A) => CommittedTransition[S, R],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): CommittedWorkerRef[A, S, R] = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    require(name.nonEmpty, "name must not be empty")
    require(adminBurstLimit > 0, s"adminBurstLimit must be positive, got $adminBurstLimit")
    val cell = register(new ThreadedWorkerCell[CommittedRequest[A, R]](
      workerIdentity = (name, 0), initialBehavior = Behavior.same,
      mailbox = new GrowableMailbox[CommittedRequest[A, R]], pool = defaultPool,
      nativeScheduler = nativeScheduler, failureHandler = failureHandler,
      spawnFn = spawnFnForPool(defaultPool), adminBurstLimit = adminBurstLimit,
      initialCommitted = Some(CommittedProgram(initial, receive)),
    ))
    cell.start()
    cell.committedRef[A, S, R]
  }

  /** Spawn an actual bounded RejectNew worker with atomic original capture custody.
    * This initial capability supplies no reached-selection or physical-completion result.
    * @param name stable name assigned to the actual cell
    * @param capacity requested bounded ordinary capacity, rounded by the real mailbox
    * @param behavior actual serial program declaring narrow weak scope metadata
    * @param failureHandler actual supervision policy
    * @param adminBurstLimit maximum priority messages before an ordinary observation
    * @tparam A accepted command type
    * @return cell-owned reference with original custody and exact sealed cuts
    */
  def spawnCapturedSingle[A](
      name: String,
      capacity: Int,
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): CaptureWorkerRef[A] = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    require(name.nonEmpty, "name must not be empty")
    require(adminBurstLimit > 0, s"adminBurstLimit must be positive, got $adminBurstLimit")
    startCell(createCell(defaultPool, name, 0, new CapturedMailbox[A](capacity), behavior,
      failureHandler, adminBurstLimit, () => None))
  }

  /** Spawn one worker on a caller-supplied mailbox (for prewarmed mailboxes). */
  def spawnSingleWithMailbox[A](
      name: String,
      mailbox: Mailbox[A],
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = {
    spawnSingleWithMailboxOn(defaultPool, name, mailbox, behavior, failureHandler, adminBurstLimit)
  }

  /** Create an additional batch pool with its own threads and register it for shutdown. */
  def createPool(config: C): P = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    val pool = makePool(config)
    val _ = allPools.updateAndGet(pool :: _)
    pool
  }

  /** Spawn a routed group whose cells run on `pool`. */
  def spawnGroupOn[A](
      pool: P,
      config: WorkerConfig,
      behavior: Behavior[A],
      picker: WorkerPicker = WorkerPicker.roundRobin,
  ): Dispatcher[A] = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    ThreadedWorkerDebug.log(
      "system/spawn-group",
      s"name=${config.name} workers=${config.workerCount} capacity=${config.capacity} overflow=${config.overflowPolicy}"
    )

    // Mutually lazy on purpose: each cell closes over the dispatcher lookup,
    // the dispatcher is built from the cells' refs, and neither side forces
    // the other during construction — the lookup only resolves once a handler
    // actually asks for ctx.groupDispatcher.
    lazy val cells: List[ThreadedWorkerCell[A]] =
      (0 until config.workerCount).toList.map(idx => createGroupCell(pool, config, behavior, idx, () => Some(dispatcher)))
    lazy val dispatcher: ThreadedDispatcher[A] = new ThreadedDispatcher[A](cells.map(_.ref).toIndexedSeq, picker)
    cells.foreach { cell => cell.start() }
    dispatcher
  }

  /** Spawn one worker whose cell runs on `pool`. */
  def spawnSingleOn[A](
      pool: P,
      name: String,
      capacity: Int,
      overflowPolicy: OverflowPolicy,
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = {
    val mailbox = createMailbox[A](capacity, overflowPolicy)
    spawnSingleWithMailboxOn(pool, name, mailbox, behavior, failureHandler, adminBurstLimit)
  }

  /** Spawn one worker on a caller-supplied mailbox whose cell runs on `pool`. */
  def spawnSingleWithMailboxOn[A](
      pool: P,
      name: String,
      mailbox: Mailbox[A],
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = Locks.runLocked(lifecycleLock) {
    isNotShutdown()
    ThreadedWorkerDebug.log(
      "system/spawn-single",
      s"name=$name mailbox=${mailbox.getClass.getSimpleName} adminBurst=$adminBurstLimit"
    )
    startCell(createCell(pool, name, workerIndex = 0, mailbox, behavior, failureHandler, adminBurstLimit, () => None))
  }

  private def createGroupCell[A](
      pool: P,
      config: WorkerConfig,
      behavior: Behavior[A],
      idx: Int,
      dispatcherLookup: () => Option[Dispatcher[A]],
  ): ThreadedWorkerCell[A] = {
    createCell(
      pool,
      s"${config.name}-$idx",
      idx,
      createMailbox[A](config.capacity, config.overflowPolicy),
      behavior,
      config.failureHandler,
      config.adminBurstLimit,
      dispatcherLookup,
    )
  }

  private def createCell[A](
      pool: P,
      workerName: String,
      workerIndex: Int,
      mailbox: DataMailbox[A],
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective,
      adminBurstLimit: Int,
      dispatcherLookup: () => Option[Dispatcher[A]],
  ): ThreadedWorkerCell[A] = {
    register(new ThreadedWorkerCell[A](
      workerIdentity = (workerName, workerIndex),
      initialBehavior = behavior,
      mailbox = mailbox,
      pool = pool,
      nativeScheduler = nativeScheduler,
      failureHandler = failureHandler,
      spawnFn = spawnFnForPool(pool),
      dispatcherLookup = dispatcherLookup,
      adminBurstLimit = adminBurstLimit,
    ))
  }

  private def register[A](cell: ThreadedWorkerCell[A]): ThreadedWorkerCell[A] = {
    val _ = allCells.updateAndGet(cells => cell :: (if (keepsStoppedCells) cells else cells.filterNot(_.isStopped)))
    cell
  }

  private def startCell[A](cell: ThreadedWorkerCell[A]): CaptureWorkerRef[A] = {
    cell.start()
    cell.ref
  }

  /** Bind a spawn function to one pool, so a child spawned through a cell's context lands on its parent's pool.
    * @param pool pool every child spawned through the result runs on
    * @return spawn function for the cells of that pool
    */
  private def spawnFnForPool(pool: P): SpawnFunction = new SpawnFunction {
    /** Spawn a child on this system's pool, failing like any spawn once the system is shut down.
      *
      * @param name worker name used in diagnostics
      * @param behavior initial behavior of the child
      * @param capacity mailbox capacity of the child
      * @param overflowPolicy what the child's mailbox does when it is full
      * @param failureHandler decides how a failure inside the child is handled
      * @return reference to the started child
      */
    def apply[B](
        name: String,
        behavior: Behavior[B],
        capacity: Int,
        overflowPolicy: OverflowPolicy,
        failureHandler: Throwable => FailureDirective,
    ): WorkerRef[B] = {
      spawnSingleOn(pool, name, capacity, overflowPolicy, behavior, failureHandler)
    }
  }

  private def createMailbox[A](capacity: Int, policy: OverflowPolicy): Mailbox[A] = {
    policy match {
      case OverflowPolicy.RejectNew => LockFreeMailbox[A](capacity)
      case _                        => new ThreadedMailbox[A](capacity, policy)
    }
  }

  /** Guard spawns against a shut-down system. Returns true when spawning is
    * still allowed; a shut-down system fails the underlying `require`.
    */
  private def isNotShutdown(): Boolean = {
    require(!shutdownFlag.get(), "WorkerSystem is shut down")
    true
  }

  /** Coordinate pool teardown after every cell completes its serial stop.
    * A blocked handler delays completion; it is never interrupted.
    * @return thread started to finish the shutdown
    */
  private def beginPoolShutdown(): Thread = {
    // Waits for every cell's serial stop, then shuts the pools down; a blocked handler delays this thread, never interrupts.
    val thread = new Thread(
      (() => {
        val _ = hasAllCellsStopped(Long.MaxValue)
        allPools.get().foreach(_.shutdown())
      }): Runnable,
      "miniactors-shutdown"
    )
    thread.setDaemon(true)
    shutdownThread.set(Some(thread))
    thread.start()
    thread
  }

  /** Poll until every registered cell has stopped or the deadline passes.
    * Returns true when the whole population stopped in time.
    */
  @tailrec
  private def hasAllCellsStopped(deadlineMs: Long): Boolean = {
    if (allCells.get().forall(_.isStopped)) {
      true
    } else if (System.currentTimeMillis() >= deadlineMs) {
      false
    } else {
      Thread.sleep(5)
      hasAllCellsStopped(deadlineMs)
    }
  }
}
