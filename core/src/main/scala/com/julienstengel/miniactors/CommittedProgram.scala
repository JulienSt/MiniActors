// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Current immutable payload and fixed serial program; never retains a predecessor or request.
  * @param current latest committed payload
  * @param receive state-independent transition program
  * @tparam A command type
  * @tparam S payload type
  * @tparam R operation result type
  */
private[miniactors] final case class CommittedProgram[A, S, R](
    current: S,
    receive: (S, A) => CommittedTransition[S, R],
) extends CommittedExecution[CommittedRequest[A, R]] {
  def read[T]: T = current.asInstanceOf[T]

  /** Evaluate on the worker, publish the full successor, then settle its actual result.
    * @param request actual admitted command and private settlement authority
    * @param publish synchronous runtime state publication
    * @return one when the actual operation settled
    */
  def transition(request: CommittedRequest[A, R], publish: CommittedExecution[CommittedRequest[A, R]] => Int): Int = {
    val successor = receive(current, request.command)
    val _ = publish(CommittedProgram(successor.state, receive))
    request.applied(successor.result)
  }
}
