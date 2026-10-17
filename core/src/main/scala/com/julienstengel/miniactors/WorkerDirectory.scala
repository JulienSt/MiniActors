// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec

/** Framework routing only; callers retain ownership of actual workers and systems.
  * Reads use an immutable primitive-key snapshot and never enqueue intermediary work.
  * Cold transitions atomically replace that snapshot.
  * @tparam A messages accepted by the addressed workers
  */
final class WorkerDirectory[A] {
  private val state = new AtomicReference(WorkerDirectory.State(WorkerRoutingTable.empty[A], false))

  /** Release only an unbound reservation, without claiming any worker completion.
    * Concurrent bind and release compete on the same snapshot: a bound target is never removed.
    * The scalar word stays consumed permanently, including after admission is sealed.
    * @param address unbound reservation owned by this directory
    * @return released address or UnknownAddress/AlreadyBound without changing the target
    */
  @tailrec
  def releaseReservation(address: WorkerAddress[A]): Either[AddressFailure, WorkerAddress[A]] = {
    val before = state.get()
    before.entries.get(address.word) match {
      case None => Left(AddressFailure.UnknownAddress)
      case Some(worker) if worker ne WorkerRoutingTable.unbound => Left(AddressFailure.AlreadyBound)
      case _ =>
        if (state.compareAndSet(before, before.copy(entries = before.entries.removed(address.word)))) Right(address)
        else releaseReservation(address)
    }
  }

  /** Bind a reservation to an acquired worker; callers retain resource ownership.
    * A repeated bind of the same reference is idempotent; another target never replaces it.
    * @param address reservation owned by this directory
    * @param worker actual acquired target
    * @return the original address or a transition failure, without releasing resources
    */
  @tailrec
  def bind(address: WorkerAddress[A], worker: WorkerRef[A]): Either[AddressFailure, WorkerAddress[A]] =
    {
      val before = state.get()
      before.entries.get(address.word) match {
        case None => Left(AddressFailure.UnknownAddress)
        case Some(existing) if existing eq worker => Right(address)
        case Some(existing) if existing ne WorkerRoutingTable.unbound => Left(AddressFailure.AlreadyBound)
        case _ if before.sealedAdmission => Left(AddressFailure.ReservationsSealed)
        case _ =>
          if (state.compareAndSet(before, before.copy(entries = before.entries.updated(address.word, worker)))) Right(address)
          else bind(address, worker)
      }
    }

  /** Forward directly to the actual mailbox and return its admission result. */
  def send(address: WorkerAddress[A], message: A): SendResult = lookup(address).send(message)

  /** Forward rare administrative traffic to the actual target's priority lane. */
  def sendAdmin(address: WorkerAddress[A], message: A): SendResult = lookup(address).sendAdmin(message)

  /** Forward terminal admission to the actual target; full never seals or evicts. */
  def sealWithTerminal(address: WorkerAddress[A], message: A): SendResult = lookup(address).sealWithTerminal(message)

  /** Read real worker completion, which never proves physical system termination. */
  def pollCompletion(address: WorkerAddress[A]): Either[AddressFailure, Option[WorkerCompletion]] =
    target(state.get(), address).map(_.pollCompletion)

  /** Wait on the actual worker using its interruption and bounded-budget semantics. */
  def awaitCompletion(address: WorkerAddress[A], timeoutMs: Long): Either[AddressFailure, Option[WorkerCompletion]] =
    target(state.get(), address).map(_.awaitCompletion(timeoutMs))

  /** Forget a route only after actual worker cleanup, returning its original receipt.
    * Pending and unsupported targets remain bound. Persist the polled receipt before retiring.
    * A retired word is unknown thereafter and can never be rebound or reissued.
    * This does not stop or release a worker system, scheduler or caller resources.
    * @param address completed worker route to remove
    * @return actual completion on removal, or the explicit reason for retaining the route
    */
  @tailrec
  def retire(address: WorkerAddress[A]): RetirementOutcome = {
    val before = state.get()
    target(before, address) match {
      case Left(failure) => RetirementOutcome.Rejected(failure)
      case Right(worker) => worker.pollCompletion match {
        case None => RetirementOutcome.Pending
        case Some(WorkerCompletion.Unsupported) => RetirementOutcome.CompletionUnsupported
        case Some(completion) =>
          if (state.compareAndSet(before, before.copy(entries = before.entries.removed(address.word))))
            RetirementOutcome.Retired(completion)
          else retire(address)
      }
    }
  }

  private def target(snapshot: WorkerDirectory.State[A], address: WorkerAddress[A]): Either[AddressFailure, WorkerRef[A]] =
    snapshot.entries.get(address.word) match {
      case None => Left(AddressFailure.UnknownAddress)
      case Some(worker) if worker eq WorkerRoutingTable.unbound => Left(AddressFailure.Unbound)
      case Some(worker) => Right(worker)
    }

  /** Irreversibly reject new reservations and unbound acquisitions; never stop workers.
    * Existing bound routes remain usable; the caller still owns late acquired resources.
    * @return the number of newly blocked unbound reservations, zero on repeated calls
    */
  @tailrec
  def sealReservationAdmission(): Int = {
    val before = state.get()
    if (before.sealedAdmission) 0
    else if (state.compareAndSet(before, before.copy(sealedAdmission = true)))
      before.entries.unboundCount
    else sealReservationAdmission()
  }

  private def lookup(address: WorkerAddress[A]): WorkerRef[A] =
    state.get().entries.lookup(address.word)

  /** Reserve identity before attempting real worker acquisition.
    * Words are positive, process-local and never reused, including failed acquisitions.
    * @return the reserved value, or exhaustion without wrapping
    */
  def reserve(): Either[AddressFailure, WorkerAddress[A]] = {
    if (state.get().sealedAdmission) Left(AddressFailure.ReservationsSealed)
    else WorkerDirectory.words.next().flatMap(reserveWord)
  }

  @tailrec
  private def reserveWord(word: Long): Either[AddressFailure, WorkerAddress[A]] = {
    val before = state.get()
    if (before.sealedAdmission) Left(AddressFailure.ReservationsSealed)
    else if (state.compareAndSet(before,
        before.copy(entries = before.entries.updated(word, WorkerRoutingTable.unbound))))
      Right(WorkerAddress.fromWord[A](word))
    else reserveWord(word)
  }
}

/** Process-wide word source and immutable directory state, without resource ownership. */
object WorkerDirectory {
  private final case class State[A](entries: WorkerRoutingTable[A], sealedAdmission: Boolean)
  private val words = new WorkerAddressSequence(0L)
}
