// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

/** Send-side handle of a worker: message delivery only.
  *
  * Behavior replacement goes through `WorkerSystem.replaceBehavior`, keeping a
  * worker reference usable for sending without exposing behavior construction.
  *
  * @tparam A message type accepted by this worker
  */
trait WorkerRef[-A] {

  /** Enqueue a message to the worker's ordinary data lane, bounded or growable as selected at spawn.
    *
    * @param msg message offered to the worker
    * @return whether the mailbox accepted, dropped, or rejected the message
    */
  def send(msg: A): SendResult

  /** Enqueue a message to the admin/control lane (unbounded, priority delivery).
    *
    * Admin messages are processed before data-lane messages each batch.
    * This lane is intentionally unbounded and designed for rare control
    * traffic only. Using it as a second data lane will cause unbounded
    * memory growth.
    *
    * @param msg rare control message for the worker
    * @return whether the message was accepted by the administrative lane
    */
  def sendAdmin(msg: A): SendResult

  /** Append a final message to the ordinary FIFO data lane and atomically close
    * data, admin and behavior-replacement admission. A full mailbox returns
    * `RejectedFull` without changing admission or evicting existing messages,
    * regardless of its overflow policy. Retry from an external owner.
    *
    * `Enqueued` proves admission only; use `awaitCompletion` for the outcome.
    * The threaded backend drains and stops after processing the terminal.
    * Custom mailboxes must be accessed exclusively through this worker ref;
    * they must finish cleanup without throwing. A custom cleanup failure leaves
    * completion pending because completed cleanup cannot be proved.
    * Unsupported backends return `RejectedStopped` and report `Unsupported`.
    * @param msg final ordinary message
    * @return admission result for the final message
    */
  def sealWithTerminal(msg: A): SendResult = SendResult.RejectedStopped

  /** Read the outcome after handler, PostStop and timer/mailbox cleanup finish.
    * `None` means completion is still pending. This does not prove termination
    * of the worker system's pool or scheduler threads.
    * @return pending or completed lifecycle outcome
    */
  def pollCompletion: Option[WorkerCompletion] = Some(WorkerCompletion.Unsupported)

  /** Wait at most the supplied budget for lifecycle cleanup to finish.
    * Call only from an external owner, never from a worker handler. Zero or
    * negative budgets poll immediately; interruption preserves the thread's
    * interrupted flag and returns the outcome currently available.
    * @param timeoutMillis maximum wait in milliseconds
    * @return pending or completed lifecycle outcome
    */
  def awaitCompletion(timeoutMillis: Long): Option[WorkerCompletion] = pollCompletion

  /** The stable name assigned when this worker was created.
    * @return worker name
    */
  def name: String
}

object WorkerRef {

  /** A ref whose worker no longer exists: every send is rejected as stopped.
    * Useful as a safe placeholder where a real ref is not (yet) available.
    *
    * @param workerName name exposed by the placeholder
    * @tparam A message type accepted by the placeholder's interface
    * @return a ref that consistently reports stopped delivery
    */
  def dead[A](workerName: String): WorkerRef[A] = new WorkerRef[A] {
    def send(msg: A): SendResult = SendResult.RejectedStopped
    def sendAdmin(msg: A): SendResult = SendResult.RejectedStopped
    override def pollCompletion: Option[WorkerCompletion] = Some(WorkerCompletion.StoppedBeforeTerminal)
    def name: String = workerName
  }
}
