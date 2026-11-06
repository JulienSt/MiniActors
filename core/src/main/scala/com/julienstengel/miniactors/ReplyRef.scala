// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.concurrent.{Future, Promise}
import scala.util.{Failure, Success, Try}
import scala.util.control.Exception.catchingPromiscuously

/** Reply-side handle of a request/response exchange.
  *
  * Both channels answer with a [[SendResult]] — a reply is a send, and the
  * caller can observe whether the receiving side actually accepted it instead
  * of firing into a void.
  *
  * @tparam A successful reply type
  */
trait ReplyRef[-A] {

  /** Deliver a successful result to the asking side.
    *
    * @param value successful reply value
    * @return whether the receiver accepted the reply
    */
  def succeed(value: A): SendResult

  /** Deliver a failure to the asking side.
    *
    * @param error failure to report to the requester
    * @return whether the receiver accepted the failure
    */
  def fail(error: Throwable): SendResult
}

object ReplyRef {

  /** Submit one request and return its first reply as an asynchronous computation.
    *
    * The supplied send must use a non-dropping mailbox and report admission as
    * a Try. Refusal or any sender failure, including a thrown fatal cause,
    * completes the returned computation; admission waits for the recipient's reply.
    * Actor failures retain their original cause, including fatal throwables.
    * A threaded worker that admits the request during `send` settles it when
    * its handler throws (with that cause), leaves it unhandled, or the worker
    * stops before handling it (with the stop's cause); a handler that returns
    * normally owns the reply.
    * Both reply channels remain explicit Try values in the completed Future.
    *
    * @param send delivers a request carrying the supplied reply address and returns admission or its exact failure
    * @tparam A successful response type
    * @return computation publishing the first reply or delivery failure as data
    */
  def request[A](send: ReplyRef[A] => Try[SendResult]): Future[Try[A]] = {
    val response = Promise[Try[A]]()
    val reply = futureReply(response)
    val outer = admitting.get()
    admitting.set(reply)
    val admission = catchingPromiscuously(classOf[Throwable]).withTry(send(reply)).flatten
    admitting.set(outer)
    admission match {
      case Success(SendResult.Enqueued) => ()
      case Success(refused) =>
        val _ = response.trySuccess(Failure(new IllegalStateException(s"Actor request was refused: $refused")))
      case Failure(cause) =>
        val _ = response.trySuccess(Failure(cause))
    }
    response.future
  }

  /** Reply of the `request` whose send runs on this thread, null outside one; workers bind it to the messages they admit. */
  private val admitting = new ThreadLocal[ReplyRef[Nothing]]

  /** @return the reply a message admitted on this thread right now carries for settlement, if any */
  private[miniactors] def admittingReply: Option[ReplyRef[Nothing]] = Option(admitting.get())

  /** Complete the request at most once; later replies observe a closed channel. */
  private def futureReply[A](response: Promise[Try[A]]): ReplyRef[A] = new ReplyRef[A] {
    override def succeed(value: A): SendResult =
      if(response.trySuccess(Success(value))) SendResult.Enqueued else SendResult.RejectedStopped

    override def fail(error: Throwable): SendResult =
      if(response.trySuccess(Failure(error))) SendResult.Enqueued else SendResult.RejectedStopped
  }
}
