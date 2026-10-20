// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.TimeoutException
import scala.annotation.tailrec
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

  /** Store one reply and say what it did to this collector. The plain [[ReplyRef]] channel can only answer with a
    * [[SendResult]], so a replier that holds the collector itself uses this to tell its reply apart: still
    * collecting, the reply that completed the collector, a reply that arrived after a bounded wait had timed out,
    * or a reply refused because `expected` replies were already stored.
    *
    * @param reply the successful value on the right or the failure on the left
    * @return the receipt for this reply
    */
  def offer(reply: Either[Throwable, A]): CollectorReceipt

  /** Store `value` as a successful reply; [[offer]] tells the caller more than this channel can.
    *
    * @param value successful reply to retain
    * @return `Enqueued` when the reply is stored, `RejectedFull` when `expected` replies were already stored
    */
  def succeed(value: A): SendResult = offer(Right(value)).sendResult

  /** Store `error` as a failed reply; it counts toward `expected` exactly like a successful one.
    *
    * @param error failure reply to retain
    * @return `Enqueued` when the reply is stored, `RejectedFull` when `expected` replies were already stored
    */
  def fail(error: Throwable): SendResult = offer(Left(error)).sendResult

  /** Await the actual expected reply count without waiting for a worker to terminate.
    * Successful and failed replies both complete this wait; a timeout or interruption
    * does not cancel the collector or prevent subsequent replies up to `expected`. After a
    * timeout every later stored reply is receipted as [[CollectorReceipt.LateAfterTimeout]].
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

  /** Collector over an immutable ledger in a single atomic cell: each reply
    * appends functionally via compare-and-swap, so snapshot readers need no
    * collector lock. The ledger also carries whether a bounded wait has timed
    * out, so a reply and a timeout are ordered by the same compare-and-swap and
    * every receipt names the state its reply actually landed in. A separate
    * Promise signals the threshold append to bounded waiters; its platform
    * synchronization does not guard the ledger.
    */
  private class VectorCollector[A](val expected: Int) extends Collector[A] {
    private val ledger: AtomicReference[Ledger[A]] = new AtomicReference(Ledger(Vector.empty, timedOut = false))
    private val completion = Promise[Vector[Either[Throwable, A]]]()
    private val interruptions = catchingPromiscuously[Nothing](classOf[InterruptedException])

    /** Append `reply` unless `expected` replies are already stored; a lost compare-and-swap retries against the
      * ledger that won, so concurrent repliers get exactly one `Completed` between them.
      * @param reply the successful value on the right or the failure on the left
      * @return the receipt naming the ledger state this reply landed in
      */
    @tailrec
    final def offer(reply: Either[Throwable, A]): CollectorReceipt = {
      val current = ledger.get()
      if (current.replies.size >= expected) CollectorReceipt.LateAfterCompletion(expected)
      else {
        val next = current.copy(replies = current.replies :+ reply)
        if (!ledger.compareAndSet(current, next)) offer(reply)
        else {
          val received = next.replies.size
          if (received == expected) {
            val _ = completion.trySuccess(next.replies)
          }
          if (next.timedOut) CollectorReceipt.LateAfterTimeout(received, expected)
          else if (received == expected) CollectorReceipt.Completed(expected)
          else CollectorReceipt.Collected(received, expected)
        }
      }
    }

    def received: Int = ledger.get().replies.size

    def replies: Seq[Either[Throwable, A]] = ledger.get().replies

    def successes: Seq[A] = ledger.get().replies.collect { case Right(v) => v }

    def failures: Seq[Throwable] = ledger.get().replies.collect { case Left(e) => e }

    /** Wait on the Promise signalled after an actual threshold append, leaving ledger reads independent.
      * A timeout rechecks the actual count and, when still short, records the timeout so later replies are receipted
      * as late; interruption returns its failure with the flag restored and does not cancel replies.
      * @param timeoutMillis The bounded waiting budget in milliseconds; nonpositive values only poll.
      * @return The actual completion predicate after a wait or timeout, or the waiting failure.
      */
    def hasCompleted(timeoutMillis: Long): Try[Boolean] = {
      if (isDone || timeoutMillis <= 0L) Success(isDone)
      else {
        val budget = math.min(timeoutMillis, Long.MaxValue / 1000000L)
        interruptions.withTry(CollectorAwait.hasCompleted(completion.future, budget)).flatten
          .map(_ => isDone).recoverWith {
            case _: TimeoutException => Success(recordTimeout())
            case error: InterruptedException =>
              Thread.currentThread().interrupt()
              Failure(error)
          }
      }
    }

    /** Settle a timed-out wait against the ledger: a reply that completed the collector before this compare-and-swap
      * makes the wait a success after all; otherwise the timeout is recorded for every later reply.
      * @return whether the collector completed before the timeout was recorded
      */
    @tailrec
    private def recordTimeout(): Boolean = {
      val current = ledger.get()
      if (current.replies.size >= expected) true
      else if (current.timedOut || ledger.compareAndSet(current, current.copy(timedOut = true))) false
      else recordTimeout()
    }
  }

  /** One immutable snapshot of a collector: the stored replies and whether a bounded wait has timed out.
    * @param replies replies stored so far in arrival order
    * @param timedOut whether a `hasCompleted` wait has returned false after its budget ran out
    * @tparam A successful reply type
    */
  private final case class Ledger[A](replies: Vector[Either[Throwable, A]], timedOut: Boolean)
}
