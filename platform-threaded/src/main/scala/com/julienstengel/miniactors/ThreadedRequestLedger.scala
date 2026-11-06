// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.locks.ReentrantLock
import scala.jdk.CollectionConverters.*

/** Replies of `ReplyRef.request` messages one threaded cell admitted and whose handler has not yet returned.
  *
  * Keyed by message identity, so application equality never merges two requests. A handler that returns normally
  * owns its reply; the cell fails the rest when the handler throws, leaves the request unhandled, or the cell stops.
  *
  * @param admissionLock the cell's admission lock, which guards this ledger
  * @tparam A the cell's message type
  */
private[miniactors] final class ThreadedRequestLedger[A](admissionLock: ReentrantLock) {
  private val pending = new java.util.IdentityHashMap[A, List[ReplyRef[Nothing]]]()

  /** Bind the reply of the request admitting `msg` on this thread; the caller holds the admission lock.
    * @param msg message just offered to the cell
    * @param admission the mailbox's answer to that offer
    * @return the unchanged admission result
    */
  def admit(msg: A, admission: SendResult): SendResult = {
    if (admission == SendResult.Enqueued) ReplyRef.admittingReply.foreach { reply =>
      val _ = pending.put(msg, reply :: Option(pending.get(msg)).getOrElse(Nil))
    }
    admission
  }

  /** Release one binding of `msg` because its handler returned or threw.
    * @param msg message the cell just handled
    * @return the reply the cell must still settle, if `msg` carried one
    */
  def release(msg: A): Option[ReplyRef[Nothing]] = Locks.runLocked(admissionLock) {
    Option(pending.get(msg)).collect { case reply :: rest =>
      val _ = if (rest.isEmpty) pending.remove(msg) else pending.put(msg, rest)
      reply
    }
  }

  /** Fail every request the stopped cell admitted but never handled, carrying the stop's cause.
    * @param workerName name of the stopped worker
    * @param outcome the cell's terminal completion
    * @return number of requests this call settled
    */
  def failOutstanding(workerName: String, outcome: WorkerCompletion): Int = {
    val replies = Locks.runLocked(admissionLock) {
      val all = pending.values().asScala.toList.flatten
      pending.clear()
      all
    }
    replies.count { reply =>
      val failure = new IllegalStateException(s"Worker $workerName stopped before handling the request: $outcome")
      outcome match {
        case WorkerCompletion.Failed(_, Some(cause)) => val _ = failure.initCause(cause)
        case _ => ()
      }
      reply.fail(failure) == SendResult.Enqueued
    }
  }
}
