// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.TimeoutException
import scala.concurrent.Promise
import scala.util.{Failure, Success, Try}
import scala.util.control.Exception.catchingPromiscuously

/** A [[ReplyRef]] that gathers a fixed number of replies (successes and
  * failures alike) so scatter/gather call sites can await completion via
  * `isDone` or a bounded `hasCompleted` and read the outcome split by channel.
  *
  * @tparam A successful reply type collected
  */
trait Collector[A] extends ReplyRef[A] {

  /** The number of replies this collector waits for.
    *
    * @return expected reply count
    */
  def expected: Int

  /** The number of replies received so far.
    *
    * @return count of both successful and failed replies
    */
  def received: Int

  /** True once every expected reply (success or failure) has arrived.
    *
    * @return whether `received` has reached `expected`
    */
  def isDone: Boolean = { received >= expected }

  /** Await the actual expected reply count without waiting for a worker to terminate.
    * Successful and failed replies both complete this wait; a timeout or interruption
    * does not cancel the collector or prevent subsequent replies and overflow storage.
    * A completed or nonpositive-budget call only polls the current count. Pending
    * blocking waits require JVM or Native support; JavaScript returns the platform's
    * unsupported-blocking failure instead of spinning its event loop.
    * @param timeoutMillis Maximum wait budget; positive budgets are capped at the largest whole-millisecond nanosecond budget.
    * @return Success(true) when the expected count is present, Success(false) when still pending after the budget,
    *   or the actual nonfatal waiting failure. InterruptedException retains the caller's interrupt flag.
    */
  def hasCompleted(timeoutMillis: Long): Try[Boolean]

  /** All replies in arrival order, failures on the left.
    *
    * @return each successful value or failure received so far
    */
  def replies: Seq[Either[Throwable, A]]

  /** The successful replies in arrival order.
    *
    * @return collected successful values
    */
  def successes: Seq[A]

  /** The failed replies in arrival order.
    *
    * @return collected failures
    */
  def failures: Seq[Throwable]
}

object Collector {

  /** Build a collector for exactly `expected` replies.
    * A positive count is required so completion has a reply that can make progress.
    *
    * @param expected number of replies required for completion
    * @tparam A successful reply type
    * @return collector that completes after `expected` results
    * @throws IllegalArgumentException when `expected` is not positive
    */
  def apply[A](expected: Int): Collector[A] = {
    require(expected > 0, s"expected must be positive, got $expected")
    new VectorCollector[A](expected)
  }

  /** Collector over an immutable reply vector in a single atomic cell: each
    * reply appends functionally via compare-and-swap, so snapshot readers need
    * no collector lock. A separate Promise signals the actual threshold append
    * to bounded waiters; its platform synchronization does not guard the vector.
    */
  private class VectorCollector[A](val expected: Int) extends Collector[A] {
    private val buffer: AtomicReference[Vector[Either[Throwable, A]]] =
      new AtomicReference(Vector.empty)
    private val completion = Promise[Vector[Either[Throwable, A]]]()
    private val interruptions = catchingPromiscuously[Nothing](classOf[InterruptedException])

    /** Record `value` as a successful reply by appending `Right(value)` to the
      * reply vector under compare-and-swap. The append itself cannot be
      * rejected, so the returned [[SendResult.Enqueued]] only confirms the
      * write landed — it says nothing about whether anyone is still waiting
      * on `isDone`.
      *
      * @param value successful reply to retain
      * @return `Enqueued` after the reply is appended
      */
    def succeed(value: A): SendResult = {
      val appended = buffer.updateAndGet(replies => replies :+ Right(value))
      if (appended.size >= expected) {
        val _ = completion.trySuccess(appended)
      }
      SendResult.Enqueued
    }

    /** Record `error` as a failed reply, appending `Left(error)` the same way
      * `succeed` appends its value. A failed reply counts toward `expected`
      * exactly like a successful one — `isDone` and `received` never
      * distinguish the two outcomes, only `successes`/`failures` do.
      *
      * @param error failure reply to retain
      * @return `Enqueued` after the failure is appended
      */
    def fail(error: Throwable): SendResult = {
      val appended = buffer.updateAndGet(replies => replies :+ Left(error))
      if (appended.size >= expected) {
        val _ = completion.trySuccess(appended)
      }
      SendResult.Enqueued
    }

    def received: Int = buffer.get().size

    def replies: Seq[Either[Throwable, A]] = buffer.get()

    def successes: Seq[A] = buffer.get().collect { case Right(v) => v }

    def failures: Seq[Throwable] = buffer.get().collect { case Left(e) => e }

    /** Wait on the Promise signalled after an actual threshold append, leaving vector reads independent.
      * A timeout rechecks the actual count; interruption returns its failure with the flag restored and does not cancel replies.
      * @param timeoutMillis The bounded waiting budget in milliseconds; nonpositive values only poll.
      * @return The actual completion predicate after a wait or timeout, or the waiting failure.
      */
    def hasCompleted(timeoutMillis: Long): Try[Boolean] = {
      if (isDone || timeoutMillis <= 0L) Success(isDone)
      else {
        val budget = math.min(timeoutMillis, Long.MaxValue / 1000000L)
        interruptions.withTry(CollectorAwait.hasCompleted(completion.future, budget)).flatten
          .map(_ => isDone).recoverWith {
            case _: TimeoutException => Success(isDone)
            case error: InterruptedException =>
              Thread.currentThread().interrupt()
              Failure(error)
          }
      }
    }
  }
}
