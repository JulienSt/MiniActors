package com.julienstengel.miniactors

/** Internal payload boundary; only the runtime supplies the synchronous publication callback. */
private[miniactors] trait CommittedExecution[A] {
  def read[S]: S
  def transition(message: A, publish: CommittedExecution[A] => Int): Int
}
