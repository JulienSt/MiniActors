// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.annotation.tailrec
import scala.util.{Failure, Try}
import scala.util.control.Exception.catchingPromiscuously

/** Native worker system using the shared threaded runtime. Each pool serializes
  * each worker's batches, while independent workers may run concurrently.
  * @param defaultPoolConfig size and throughput of the initial worker pool
  * @param deferStart framework-only threadless acquisition, followed by retained explicit start
  * @param startThread framework start boundary for actual retained pool and scheduler threads
  */
class NativeWorkerSystem private[miniactors] (defaultPoolConfig: NativePoolConfig,
    deferStart: Boolean, startThread: Thread => Unit)
    extends ThreadedWorkerSystem[NativePoolConfig, NativeWorkerPool](
      defaultPoolConfig, config => new NativeWorkerPool(config), new NativeScheduler(false, startThread),
      Some(new NativeWorkerPool(defaultPoolConfig, false, startThread)), keepsStoppedCells = deferStart) {

  /** Construct the ordinary immediately running Native system. */
  def this(defaultPoolConfig: NativePoolConfig = NativePoolConfig()) =
    this(defaultPoolConfig, false, thread => thread.start())

  // The ordinary public constructor still starts immediately. Both cold
  // components are already retained in the complete system before any start.
  if (!deferStart) { val _ = startPreparedSystem().recoverWith { case failure => rollbackStartup(failure) }.get }

  private def rollbackStartup(failure: Throwable): Try[Int] = {
    catchingPromiscuously[Int](classOf[Throwable]).either(shutdown(ShutdownMode.Immediate)) match {
      case Left(cleanupFailure) if cleanupFailure ne failure => failure.addSuppressed(cleanupFailure)
      case _ => ()
    }
    awaitStartupRollback(failure, interrupted = false)
  }

  @tailrec
  private def awaitStartupRollback(failure: Throwable, interrupted: Boolean): Try[Int] = {
    catchingPromiscuously[Boolean](classOf[Throwable]).either(hasTerminated(1000L)) match {
      case Right(true) =>
        if (interrupted) Thread.currentThread().interrupt()
        Failure(failure)
      case Left(_: InterruptedException) => awaitStartupRollback(failure, interrupted = true)
      case Left(cleanupFailure) =>
        if (cleanupFailure ne failure) failure.addSuppressed(cleanupFailure)
        awaitStartupRollback(failure, interrupted)
      case Right(false) => awaitStartupRollback(failure, interrupted)
    }
  }

  // Concrete forwarding signatures retain the existing Native pool API even
  // though the shared implementation uses erased configuration/pool parameters.
  override def createPool(config: NativePoolConfig): NativeWorkerPool = super.createPool(config)

  /** Spawn a routed group on the selected Native pool, preserving its concrete
    * public signature while delegating admission and lifecycle to the shared runtime.
    * @param pool pool used to execute this group's serial worker batches
    * @param config names, capacities, overflow policy, and supervision
    * @param behavior initial program installed on each worker
    * @param picker concurrent routing strategy
    * @tparam A message type accepted by every worker
    * @return dispatcher routing typed messages to the new group
    */
  override def spawnGroupOn[A](
      pool: NativeWorkerPool,
      config: WorkerConfig,
      behavior: Behavior[A],
      picker: WorkerPicker = WorkerPicker.roundRobin,
  ): Dispatcher[A] = super.spawnGroupOn(pool, config, behavior, picker)

  /** Spawn one worker on the selected Native pool with a bounded data mailbox.
    * @param pool pool used to execute the worker's serial batches
    * @param name stable worker name
    * @param capacity requested data mailbox capacity
    * @param overflowPolicy admission policy when the data mailbox is full
    * @param behavior initial worker program
    * @param failureHandler supervision decision after a handler failure
    * @param adminBurstLimit admin messages processed before yielding to data
    * @tparam A message type handled by the worker
    * @return reference reporting typed admission outcomes
    */
  override def spawnSingleOn[A](
      pool: NativeWorkerPool,
      name: String,
      capacity: Int,
      overflowPolicy: OverflowPolicy,
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = super.spawnSingleOn(pool, name, capacity, overflowPolicy, behavior, failureHandler, adminBurstLimit)

  /** Spawn a Native pool worker using a caller-supplied mailbox. The mailbox
    * must support concurrent producers and this worker's single consumer.
    * @param pool pool used to execute the worker's serial batches
    * @param name stable worker name
    * @param mailbox caller-owned mailbox transferred to this worker
    * @param behavior initial worker program
    * @param failureHandler supervision decision after a handler failure
    * @param adminBurstLimit admin messages processed before yielding to data
    * @tparam A message type handled by the worker
    * @return reference reporting typed admission outcomes
    */
  override def spawnSingleWithMailboxOn[A](
      pool: NativeWorkerPool,
      name: String,
      mailbox: Mailbox[A],
      behavior: Behavior[A],
      failureHandler: Throwable => FailureDirective = _ => FailureDirective.Stop,
      adminBurstLimit: Int = 16,
  ): WorkerRef[A] = super.spawnSingleWithMailboxOn(pool, name, mailbox, behavior, failureHandler, adminBurstLimit)
}
