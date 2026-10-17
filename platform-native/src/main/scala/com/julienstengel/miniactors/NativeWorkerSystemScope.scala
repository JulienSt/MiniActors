// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.collection.immutable.LongMap
import scala.util.Try
import scala.util.control.Exception.catchingPromiscuously

/** Cold Native system ownership addressed only by scalar values.
  * Reserves without threads; real systems and all planned mailboxes remain framework owned.
  * @param acquire framework threadless construction boundary; unexpected throws remain uncertain
  * @param sequence framework word source, injectable only for exhaustion controls
  */
final class NativeWorkerSystemScope private[miniactors] (
    acquire: NativePoolConfig => Try[NativeWorkerSystem],
    sequence: WorkerAddressSequence = NativeWorkerSystemScope.sequence
) {
  private val reservations = new AtomicReference(LongMap.empty[NativeScopeReservation])
  def this() = this(NativeWorkerSystemScope.acquire, NativeWorkerSystemScope.sequence)

  /** Reserve a scalar scope before system acquisition or mailbox prewarming.
    * Each planned word is positive and unique within this system, with positive capacity.
    * No system, mailbox, pool or scheduler is acquired by reservation.
    * @param poolConfig ready immutable sizing for the one shared default pool
    * @param mailboxPlan already issued worker words and their exact prewarm capacities
    * @return fresh non-reused system identity or a typed invalid-plan/exhaustion failure
    */
  def reserve(poolConfig: NativePoolConfig, mailboxPlan: Vector[PreparedMailbox]): Either[ScopeFailure, SystemAddress] = {
    if (mailboxPlan.isEmpty || mailboxPlan.exists(item => item.workerWord <= 0L || item.capacity <= 0) ||
        mailboxPlan.map(_.workerWord).distinct.size != mailboxPlan.size) Left(ScopeFailure.InvalidPlan)
    else sequence.next().left.map(_ => ScopeFailure.Exhausted).map { word =>
      retainReservation(word, new NativeScopeReservation(poolConfig, mailboxPlan, acquire))
    }
  }

  @tailrec
  private def retainReservation(word: Long, reservation: NativeScopeReservation): SystemAddress = {
    val before = reservations.get()
    if (reservations.compareAndSet(before, before.updated(word, reservation))) SystemAddress.fromWord(word)
    else retainReservation(word, reservation)
  }

  /** Read a stable inventory snapshot of every scope this directory has reserved, in identity order.
    * Cold, preparing, acquired and uncertain reservations remain visible, as do physically closed scopes whose
    * terminal receipts are retained. Reading does not acquire, seal, close or forget a scope; only close establishes
    * its physical release. A later reservation appears in a subsequent snapshot, never by mutating this one.
    * @return This directory's actual reserved identities in ascending order, without live system handles.
    */
  def readOwnedScopes(): Vector[SystemAddress] =
    reservations.get().keysIterator.toVector.sorted.map(SystemAddress.fromWord)

  /** Prepare one planned identity once, retaining actual partial acquisition before binding.
    * Duplicate admitted identities return WorkerAlreadyClaimed, never rerun the factory.
    * A first acquisition still preparing all mailboxes returns Preparing to another identity.
    * Close races never publish a late route; admitted factories retain actual worker cleanup.
    * @param scope scalar system reservation owned by this scope directory
    * @param directory framework routing owner of the already reserved worker identity
    * @param workerAddress planned directory-issued scalar worker identity
    * @param workerConfig single worker, exact planned capacity and RejectNew policy
    * @param behaviorFactory behavior constructor invoked outside the lifecycle lock
    * @tparam A actual worker message type
    * @return actual bound address or refusal; failure never claims resources were released
    */
  def spawnPrepared[A](scope: SystemAddress, directory: WorkerDirectory[A], workerAddress: WorkerAddress[A],
      workerConfig: WorkerConfig, behaviorFactory: () => Behavior[A]): Either[ScopeFailure, WorkerAddress[A]] = {
    reservations.get().get(scope.word).toRight(ScopeFailure.UnknownScope).flatMap(
      _.spawnPrepared(directory, workerAddress, workerConfig, behaviorFactory))
  }

  /** Irreversibly seal spawn and observe actual worker, pool and scheduler termination.
    * Zero budget still initiates the real GracefulDrain once admitted preparations settle.
    * Repeated calls retain terminal value receipts; unknown or foreign identities refuse.
    * @param scope scalar system reservation owned by this scope directory
    * @param remainingMs caller's remaining close budget, clamped at zero
    * @return pending, rejected or physically fenced terminal values without live handles
    */
  def close(scope: SystemAddress, remainingMs: Long): ScopeClosure =
    reservations.get().get(scope.word).fold[ScopeClosure](ScopeClosure.Rejected(ScopeFailure.UnknownScope))(
      _.close(remainingMs))
}

/** Shared saturating scope identity source and known-threadless Native constructor. */
object NativeWorkerSystemScope {
  private val sequence = new WorkerAddressSequence(0L)
  private def acquire(config: NativePoolConfig): Try[NativeWorkerSystem] =
    catchingPromiscuously[NativeWorkerSystem](classOf[Throwable]).withTry(
      new NativeWorkerSystem(config, true, thread => thread.start()))
}
