// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** What one reply did to a [[Collector]], so a replier that cannot pass a value on (a `PostStop` handler that must
  * return a behavior, say) still has a decision to make: its reply may have been one of several, the one that
  * released every waiter, or one that nobody waits for any more. Every receipt names a stored reply.
  *
  * The first reply is the receipt with `received == 1`; for a single-reply collector that is `Completed`.
  */
enum CollectorReceipt {

  /** The reply is stored and the collector still waits for `expected - received` more.
    *
    * @param received replies stored, this one included
    * @param expected replies the collector waits for
    */
  case Collected(received: Int, expected: Int)

  /** The reply is stored and was the one that reached `expected`; waiters blocked in `hasCompleted` wake up.
    *
    * @param expected replies the collector waited for
    */
  case Completed(expected: Int)

  /** The reply is stored and counts toward `expected`, but a bounded `hasCompleted` wait had already timed out
    * before it landed, so the asker may have moved on. `received == expected` means this reply still completed it.
    *
    * @param received replies stored, this one included
    * @param expected replies the collector waits for
    */
  case LateAfterTimeout(received: Int, expected: Int)

  /** The collector already held `expected` replies before this one. The reply is still stored and counted, so
    * `received` exceeds `expected`, but no waiter is woken by it.
    *
    * @param received replies stored, this one included
    * @param expected replies the collector had already received
    */
  case LateAfterCompletion(received: Int, expected: Int)

  /** The delivery outcome that [[ReplyRef.succeed]] and [[ReplyRef.fail]] report for this receipt. Every receipt
    * names a stored reply, so the plain reply channel answers `Enqueued` for all of them.
    *
    * @return the admission outcome seen through the plain reply channel
    */
  def sendResult: SendResult = SendResult.Enqueued
}
