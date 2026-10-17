// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock
import scala.annotation.tailrec
import scala.util.{Failure, Success, Try}
import scala.util.control.Exception.catchingPromiscuously

/** Owns one cold system and every partial preparation until actual physical termination.
  * @param poolConfig sizing of this scope's single shared default pool
  * @param mailboxPlan directory-issued scalar words and exact prewarm capacities
  * @param acquire known-threadless construction boundary, before any actual thread starts
  */
private[miniactors] final class NativeScopeReservation(
    poolConfig: NativePoolConfig,
    mailboxPlan: Vector[PreparedMailbox],
    acquire: NativePoolConfig => Try[NativeWorkerSystem]
) {
  private val lock = new ReentrantLock()
  private val state = new AtomicReference(NativeScopeState())

  /** Admit one planned identity once, acquire and retain actual resources before publication.
    * A close racing an admitted factory waits for its worker cleanup without late binding.
    * @param directory framework owner of the pre-reserved route
    * @param address planned scalar worker identity
    * @param config exact single-worker configuration for its planned mailbox
    * @param factory behavior constructor invoked once, outside the lifecycle lock
    * @tparam A actual mailbox message type
    * @return actual bound address or first preparation refusal, retaining partial resources
    */
  def spawnPrepared[A](directory: WorkerDirectory[A], address: WorkerAddress[A], config: WorkerConfig,
      factory: () => Behavior[A]): Either[ScopeFailure, WorkerAddress[A]] = {
    isFirstClaim(address.word, config).flatMap { first =>
      val prepared = if (first) prepareSystem() else Right(())
      val result = prepared.flatMap(_ => prepareWorker(directory, address, config, factory))
      finishPreparation(result)
      result
    }
  }

  private def isFirstClaim(word: Long, config: WorkerConfig): Either[ScopeFailure, Boolean] = Locks.runLocked(lock) {
    val before = state.get()
    if (before.sealedAdmission) Left(ScopeFailure.ScopeSealed)
    else if (before.claimed.contains(word)) Left(ScopeFailure.WorkerAlreadyClaimed)
    else mailboxPlan.find(_.workerWord == word) match {
      case None => Left(ScopeFailure.UnplannedWorker)
      case Some(plan) if config.workerCount != 1 || config.capacity != plan.capacity ||
          config.overflowPolicy != OverflowPolicy.RejectNew => Left(ScopeFailure.ConfigurationMismatch)
      case _ if before.preparing => Left(ScopeFailure.Preparing)
      case _ =>
        val first = before.system.isEmpty
        state.set(before.copy(claimed = before.claimed + word, preparing = first, inFlight = before.inFlight + 1))
        Right(first)
    }
  }

  private def prepareSystem(): Either[ScopeFailure, Unit] = {
    catchingPromiscuously[Try[NativeWorkerSystem]](classOf[Throwable]).either(acquire(poolConfig)) match {
      case Left(cause) =>
        val _ = state.updateAndGet(_.copy(uncertain = true))
        Left(ScopeFailure.AcquisitionUncertain(cause))
      case Right(Failure(cause)) => Left(ScopeFailure.AcquisitionFailed(cause))
      case Right(Success(system)) =>
        val _ = state.updateAndGet(_.copy(system = Some(system)))
        if (state.get().sealedAdmission) Left(ScopeFailure.ScopeSealed)
        else system.startPreparedSystem().toEither.left.map(ScopeFailure.StartupFailed.apply).flatMap { _ =>
          prewarm(system).map { _ => val _ = state.updateAndGet(_.copy(preparing = false)); () }
        }
    }
  }

  private def prewarm(system: NativeWorkerSystem): Either[ScopeFailure, Unit] = {
    mailboxPlan.foldLeft[Either[ScopeFailure, Unit]](Right(())) { (result, plan) =>
      result.flatMap { _ =>
        catchingPromiscuously[Mailbox[Any]](classOf[Throwable]).either(system.createPrewarmedMailbox[Any](plan.capacity))
          .left.map(ScopeFailure.PreparationFailed.apply).map { mailbox =>
            val _ = state.updateAndGet(before => before.copy(mailboxes = before.mailboxes.updated(plan.workerWord, mailbox)))
            ()
          }
      }
    }
  }

  private def prepareWorker[A](directory: WorkerDirectory[A], address: WorkerAddress[A], config: WorkerConfig,
      factory: () => Behavior[A]): Either[ScopeFailure, WorkerAddress[A]] = {
    if (state.get().sealedAdmission) Left(ScopeFailure.ScopeSealed)
    else catchingPromiscuously[Behavior[A]](classOf[Throwable]).either(factory()).left.map(ScopeFailure.BehaviorFailed.apply)
      .flatMap { behavior =>
        val before = state.get()
        val system = before.system.get
        val mailbox = before.mailboxes(address.word).asInstanceOf[Mailbox[A]]
        catchingPromiscuously[WorkerRef[A]](classOf[Throwable]).either(system.spawnSingleWithMailbox(
          config.name, mailbox, behavior, config.failureHandler, config.adminBurstLimit))
          .left.map(ScopeFailure.SpawnFailed.apply).flatMap { worker =>
            Locks.runLocked(lock) {
              if (state.get().sealedAdmission) Left(ScopeFailure.ScopeSealed)
              else directory.bind(address, worker).left.map(ScopeFailure.BindRejected.apply)
            }
          }
      }
  }

  private def finishPreparation[A](result: Either[ScopeFailure, WorkerAddress[A]]): Int = {
    Locks.runLocked(lock) {
      val before = state.get()
      val failed = result.left.toOption
      state.set(before.copy(inFlight = before.inFlight - 1, preparing = false,
        failure = before.failure.orElse(failed), sealedAdmission = before.sealedAdmission || failed.nonEmpty))
    }
    requestShutdown()
  }

  private def requestShutdown(): Int = {
    val current = state.get()
    if (current.sealedAdmission && current.inFlight == 0) current.system.fold(0) { system =>
      catchingPromiscuously[Int](classOf[Throwable]).either(system.shutdown(ShutdownMode.GracefulDrain)) match {
        case Right(count) => count
        case Left(cause) =>
          val _ = state.updateAndGet(before => before.copy(failure = before.failure.orElse(Some(ScopeFailure.ClosingFailed(cause)))))
          0
      }
    } else 0
  }

  /** Seal admission immediately and wait only against this call's monotonic remaining budget.
    * An admitted acquisition/factory keeps close pending until its actual resources are fenced.
    * Interrupted callers keep their interrupt flag and retain every unfinished resource.
    * @param remainingMs caller's remaining milliseconds; zero still initiates graceful drain
    * @return compact terminal receipt only after real worker, pool and scheduler termination
    */
  def close(remainingMs: Long): ScopeClosure = {
    Locks.runLocked(lock) { val _ = state.updateAndGet(_.copy(sealedAdmission = true)) }
    val budget = math.max(0L, math.min(remainingMs, Long.MaxValue / 1000000L)) * 1000000L
    awaitClosure(System.nanoTime(), budget)
  }

  @tailrec
  private def awaitClosure(started: Long, budget: Long): ScopeClosure = {
    val _ = requestShutdown()
    val current = state.get()
    current.terminal match {
      case Some(receipt) => ScopeClosure.Closed(receipt)
      case None if current.inFlight != 0 =>
        val remaining = remainingBudget(started, budget)
        if (remaining <= 0L || Thread.currentThread().isInterrupted) ScopeClosure.Pending(current.failure)
        else catchingPromiscuously[Long](classOf[Throwable]).either(NativeWaits.sleep(math.min(5L, remaining))) match {
          case Right(_) => awaitClosure(started, budget)
          case Left(_: InterruptedException) => Thread.currentThread().interrupt(); ScopeClosure.Pending(state.get().failure)
          case Left(cause) => rememberClosingFailure(cause)
        }
      case None if current.uncertain => ScopeClosure.Pending(current.failure)
      case None => closeKnownSystem(current, remainingBudget(started, budget))
    }
  }

  private def remainingBudget(started: Long, budget: Long): Long =
    math.max(0L, budget - math.max(0L, System.nanoTime() - started)) / 1000000L

  private def closeKnownSystem(current: NativeScopeState, remaining: Long): ScopeClosure = current.system match {
    case None => recordTerminal(ScopeReceipt.NotAcquired(current.failure))
    case Some(system) =>
      catchingPromiscuously[Boolean](classOf[Throwable]).either(system.hasTerminated(remaining)) match {
        case Right(true) => recordTerminal(ScopeReceipt.SystemTerminated(system.readFencedCompletions, state.get().failure))
        case Right(false) => ScopeClosure.Pending(state.get().failure)
        case Left(_: InterruptedException) => Thread.currentThread().interrupt(); ScopeClosure.Pending(state.get().failure)
        case Left(cause) => rememberClosingFailure(cause)
      }
  }

  private def rememberClosingFailure(cause: Throwable): ScopeClosure = {
    val current = state.updateAndGet(before => before.copy(failure = before.failure.orElse(Some(ScopeFailure.ClosingFailed(cause)))))
    ScopeClosure.Pending(current.failure)
  }

  private def recordTerminal(receipt: ScopeReceipt): ScopeClosure = Locks.runLocked(lock) {
    val before = state.get()
    val actual = before.terminal.getOrElse(receipt)
    state.set(before.copy(system = None, mailboxes = scala.collection.immutable.LongMap.empty, terminal = Some(actual)))
    ScopeClosure.Closed(actual)
  }
}
