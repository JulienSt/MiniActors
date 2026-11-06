// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.atomic.AtomicBoolean
import scala.annotation.tailrec
import scala.util.{Failure, Success, Try}
import scala.util.control.Exception.{catching, catchingPromiscuously, nonFatalCatch}

/** Fixed-size thread pool that runs worker-cell batches. Cells submit
  * themselves as `Runnable`s; a poison-pill `StopTask` per thread ends the
  * loops on shutdown.
  */
private[miniactors] class ThreadedWorkerPool(val throughput: Int, threadCount: Int, waits: ThreadedWaits,
    startImmediately: Boolean = true, startThread: Thread => Unit = thread => thread.start()) {

  private object StopTask extends Runnable {
    def run(): Unit = ()
  }

  private val queue: LinkedBlockingQueue[Runnable] = new LinkedBlockingQueue[Runnable]()
  private val stopped: AtomicBoolean = new AtomicBoolean(false)
  private val started = new AtomicBoolean(false)
  private val taskFailures = nonFatalCatch[Nothing].or(catching[Nothing](classOf[LinkageError]))

  private val threads: Array[Thread] =
    Array.tabulate(threadCount) { idx =>
      val thread = new Thread {
        /** Run queued worker batches until a stop task arrives; a task that fails non-fatally is contained, so the thread keeps
          * serving.
          */
        override def run(): Unit = {
          ThreadedWorkerDebug.log("pool/thread", s"name=miniactors-pool-$idx phase=start")
          val ranTasks = poolLoop()
          ThreadedWorkerDebug.log("pool/thread", s"name=miniactors-pool-$idx phase=stop tasks=$ranTasks")
        }
      }
      thread.setName(s"miniactors-pool-$idx")
      thread.setDaemon(true)
      thread
    }

  // Retain the complete array before starting any real thread. Constructor
  // failure can now stop and join even a partially started population.
  if (startImmediately) { val _ = startAfterConstruction().get }

  /** Start the already retained pool threads once. Deferred callers must retain
    * this pool before invoking this method and fence it if startup fails.
    * @return number of newly started threads, zero when already started or closed
    */
  private[miniactors] def start(): Int = {
    if (!stopped.get() && started.compareAndSet(false, true)) {
      threads.foreach(startThread)
      threads.length
    } else 0
  }

  private def startAfterConstruction(): Try[Int] = {
    catchingPromiscuously[Int](classOf[Throwable]).either(start()) match {
      case Right(count) => Success(count)
      case Left(failure) =>
        val _ = shutdown()
        rollbackAfterFailure(failure, interrupted = false)
    }
  }

  @tailrec
  private def rollbackAfterFailure(failure: Throwable, interrupted: Boolean): Try[Int] = {
    if (threads.forall(!_.isAlive)) {
      if (interrupted) Thread.currentThread().interrupt()
      Failure(failure)
    } else catchingPromiscuously[Boolean](classOf[Throwable]).either(hasTerminated(1000L)) match {
      case Left(_: InterruptedException) => rollbackAfterFailure(failure, interrupted = true)
      case Left(cleanupFailure) =>
        if (cleanupFailure ne failure) failure.addSuppressed(cleanupFailure)
        rollbackAfterFailure(failure, interrupted)
      case _ => rollbackAfterFailure(failure, interrupted)
    }
  }

  /** Offer a batch to the pool. Returns 1 if it was accepted, 0 when
    * the pool is already shut down. The unbounded queue admission preserves
    * the submitting caller's interrupt flag; genuine enqueue failures propagate.
    */
  def submit(task: Runnable): Int = {
    if (!stopped.get()) {
      val _ = queue.add(task)
      1
    } else {
      0
    }
  }

  /** Stop the pool: one poison pill per thread ends every loop. Returns 1
    * if this call initiated the shutdown, 0 if it was already stopped.
    * Unbounded poison admission preserves the closing caller's interrupt flag.
    */
  def shutdown(): Int = {
    if (stopped.compareAndSet(false, true)) {
      threads.foreach { _ => val _ = queue.add(StopTask) }
      1
    } else {
      0
    }
  }

  /** Join every pool thread within the shared deadline. Returns true when all
    * threads terminated in time.
    */
  def hasTerminated(timeoutMs: Long): Boolean = {
    val deadline = System.currentTimeMillis() + timeoutMs
    threads.foreach { thread =>
      val remaining = deadline - System.currentTimeMillis()
      if (remaining > 0) { hasThreadTerminated(thread, remaining) }
    }
    threads.forall { t => !t.isAlive }
  }

  /** One thread's take-run loop. Returns the number of tasks it ran before
    * the poison pill arrived.
    */
  private def poolLoop(): Int = {
    @tailrec
    def loop(ranTasks: Int): Int = {
      takeTask() match {
        case StopTask =>
          ThreadedWorkerDebug.log("pool/task", s"thread=${Thread.currentThread().getName()} phase=stop-task")
          ranTasks
        case task =>
          runTask(task)
          if (!stopped.get()) { loop(ranTasks + 1) } else { ranTasks + 1 }
      }
    }
    loop(0)
  }

  private def takeTask(): Runnable = {
    waits.take(queue)
  }

  /** Join one thread, isolated so the `@blocking` annotation scopes the wait.
    * Returns true when the thread is dead after the join.
    */
  private def hasThreadTerminated(thread: Thread, timeoutMs: Long): Boolean = {
    waits.hasThreadTerminated(thread, timeoutMs)
  }

  /** Run one batch, swallowing its failures so a crashing cell cannot kill the
    * pool thread. Returns 1 when the task completed without throwing, 0 when
    * it threw a nonfatal or linkage failure. VM errors, thread death,
    * interruption and control exceptions retain their propagation semantics.
    */
  private def runTask(task: Runnable): Int = {
    if (taskFailures.withTry(task.run()).isSuccess) 1 else 0
  }
}
