// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import scala.util.{Failure, Success}

abstract class ThreadedWorkerSystemContract[C, P <: ThreadedWorkerPool] extends AnyFlatSpec with Matchers {

  protected def poolConfig(threadCount: Int = 1, throughput: Int = Int.MaxValue): C
  protected def blockingConfig(workerCount: Int): C = poolConfig(workerCount, 1)
  protected def newSystem(config: C): ThreadedWorkerSystem[C, P]
  protected def threadCount(config: C): Int
  protected def throughput(config: C): Int

  private def withSystem(
      config: C = poolConfig(threadCount = 2),
  )(f: ThreadedWorkerSystem[C, P] => Unit): Unit = {
    val system = newSystem(config)
    try {
      f(system)
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  "The worker registry" should "forget workers that stopped once the next worker spawns" in withSystem() { system =>
    val shortLived = (1 to 50).map { index =>
      system.spawnSingle(s"short-$index", 4, OverflowPolicy.RejectNew, Behavior.receiveMessage[String](_ => Behavior.stopped))
    }
    shortLived.foreach(_.sealWithTerminal("done") shouldBe SendResult.Enqueued)
    shortLived.foreach(_.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed))
    system.spawnSingle("next", 4, OverflowPolicy.RejectNew, Behavior.receiveMessage[String](_ => Behavior.same))
    system.measureRegistrySize shouldBe 1
  }

  "Terminal sealing" should "deliver accepted FIFO messages and close every admission lane" in withSystem() { system =>
    val received = new java.util.concurrent.ConcurrentLinkedQueue[String]()
    val ref = system.spawnSingle("sealed", 64, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        received.add(msg)
        if (msg == "terminal") Behavior.stopped else Behavior.same
      })
    ref.send("first") shouldBe SendResult.Enqueued
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.send("late") shouldBe SendResult.RejectedStopped
    ref.sendAdmin("late-admin") shouldBe SendResult.RejectedStopped
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed)
    received.toArray.toSeq shouldBe Seq("first", "terminal")
  }

  it should "preserve an explicit terminal failure instead of reporting terminal success" in withSystem() { system =>
    val ref = system.spawnSingle("failed-terminal", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.failed("report write refused") })
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("report write refused"))
  }

  it should "preserve PostStop failures after physical cleanup" in withSystem() { system =>
    val failure = new IllegalStateException("cleanup failed")
    val behavior = Behavior.receiveMessage[String] { _ => Behavior.stopped }.receiveSignal {
      case (_, Signal.PostStop) => throw failure
    }
    val ref = system.spawnSingle("cleanup-failure", 4, OverflowPolicy.RejectNew, behavior)
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("cleanup failed", Some(failure)))
  }

  it should "preserve terminal handler failure causes" in withSystem() { system =>
    val failure = new IllegalArgumentException("terminal handler failed")
    val ref = system.spawnSingle("handler-failure", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => throw failure })
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("terminal handler failed", Some(failure)))
  }

  it should "preserve initialization failure causes before a sealed terminal" in withSystem() { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val failure = new IllegalStateException("initialization failed")
    val behavior = Behavior.initialize[String] { _ =>
      entered.countDown()
      release.await()
      throw failure
    }
    val ref = system.spawnSingle("setup-failure", 4, OverflowPolicy.RejectNew, behavior)
    entered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    try ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    finally release.countDown()
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("initialization failed", Some(failure)))
  }

  it should "leave full mailboxes and admission unchanged for every overflow policy" in withSystem() { system =>
    Seq(OverflowPolicy.RejectNew, OverflowPolicy.DropOldest, OverflowPolicy.DropNewest).foreach { policy =>
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val handled = new CountDownLatch(4)
      val received = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      val behavior = Behavior.initialize[Int] { _ =>
        entered.countDown()
        release.await()
        Behavior.receiveMessage[Int] { msg =>
          received.add(msg)
          handled.countDown()
          if (msg == -1) Behavior.stopped else Behavior.same
        }
      }
      val ref = system.spawnSingle(s"full-$policy", 4, policy, behavior)
      entered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      try {
        (0 until 4).foreach(msg => ref.send(msg) shouldBe SendResult.Enqueued)
        ref.sealWithTerminal(-1) shouldBe SendResult.RejectedFull
        ref.pollCompletion shouldBe None
        ref.sendAdmin(99) shouldBe SendResult.Enqueued
      } finally release.countDown()
      handled.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      ref.send(4) shouldBe SendResult.Enqueued
      ref.sealWithTerminal(-1) shouldBe SendResult.Enqueued
      ref.sealWithTerminal(-1) shouldBe SendResult.RejectedStopped
      system.replaceBehavior(ref, Behavior.stopped[Int]) shouldBe 0
      ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed)
      received.toArray.toSeq shouldBe Seq(99, 0, 1, 2, 3, 4, -1)
    }
  }

  it should "wait for handler PostStop and timer cleanup with a bounded zero poll" in withSystem() { system =>
    val handlerEntered = new CountDownLatch(1)
    val handlerRelease = new CountDownLatch(1)
    val postEntered = new CountDownLatch(1)
    val postRelease = new CountDownLatch(1)
    val timerHandle = new AtomicReference[Cancellable](Cancellable.noop)
    val behavior = Behavior.withTimerScheduler[String] { timers =>
      timerHandle.set(timers.startSingleTimer(TimerKey("pending"), "timer", 60000))
      Behavior.receiveMessage[String] { _ =>
        handlerEntered.countDown()
        handlerRelease.await()
        Behavior.stopped
      }.receiveSignal {
        case (_, Signal.PostStop) =>
          postEntered.countDown()
          postRelease.await()
          Behavior.same
      }
    }
    val ref = system.spawnSingle("completion-boundary", 4, OverflowPolicy.RejectNew, behavior)
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    try {
      handlerEntered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      ref.awaitCompletion(0) shouldBe None
      ref.awaitCompletion(5) shouldBe None
      handlerRelease.countDown()
      postEntered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      ref.pollCompletion shouldBe None
      ref.awaitCompletion(5) shouldBe None
    } finally {
      handlerRelease.countDown()
      postRelease.countDown()
    }
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed)
    timerHandle.get().cancel() shouldBe 0
  }

  it should "linearize concurrent sends against a single FIFO terminal" in withSystem() { system =>
    (0 until 12).foreach { iteration =>
      val accepted = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      val received = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
      val raceStart = new CountDownLatch(1)
      val ref = system.spawnSingle(s"race-$iteration", 512, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[Int] { msg =>
          received.add(msg)
          if (msg == -1) Behavior.stopped else Behavior.same
        })
      ref.send(999) shouldBe SendResult.Enqueued
      accepted.add(999)
      val senders = (0 until 4).map { sender =>
        val thread = new Thread {
          override def run(): Unit = {
            raceStart.await()
            (0 until 50).foreach { index =>
              val msg = sender * 50 + index
              if (ref.send(msg) == SendResult.Enqueued) accepted.add(msg)
            }
          }
        }
        thread.start()
        thread
      }
      raceStart.countDown()
      ref.sealWithTerminal(-1) shouldBe SendResult.Enqueued
      senders.foreach(_.join(5000))
      senders.foreach(_.isAlive shouldBe false)
      ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed)
      val actual = received.toArray.toSeq.map(_.asInstanceOf[Int])
      actual.last shouldBe -1
      actual.dropRight(1).toSet shouldBe accepted.toArray.toSeq.map(_.asInstanceOf[Int]).toSet
      actual.size shouldBe accepted.size() + 1
      ref.send(1000) shouldBe SendResult.RejectedStopped
      ref.sendAdmin(1000) shouldBe SendResult.RejectedStopped
      ref.sealWithTerminal(-1) shouldBe SendResult.RejectedStopped
    }
  }

  it should "reject terminal success when the worker stops ahead of its FIFO terminal" in withSystem() { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val behavior = Behavior.initialize[String] { _ =>
      entered.countDown()
      release.await()
      Behavior.receiveMessage[String] { _ => Behavior.stopped }
    }
    val ref = system.spawnSingle("early-stop", 4, OverflowPolicy.RejectNew, behavior)
    entered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    try {
      ref.sendAdmin("stop-first") shouldBe SendResult.Enqueued
      ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    } finally release.countDown()
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
  }

  it should "preserve a terminal handler crash even with restart supervision" in withSystem() { system =>
    val failure = new IllegalStateException("terminal restart failed")
    val ref = system.spawnSingle("terminal-restart", 4, OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => throw failure },
      failureHandler = _ => FailureDirective.Restart)
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("terminal restart failed", Some(failure)))
  }

  it should "report a dead worker as stopped without a terminal" in {
    val ref = WorkerRef.dead[String]("dead")
    ref.sealWithTerminal("terminal") shouldBe SendResult.RejectedStopped
    ref.awaitCompletion(0) shouldBe Some(WorkerCompletion.StoppedBeforeTerminal)
  }

  it should "finish cleanup after a terminal handler returns same" in withSystem() { system =>
    val cleanup = new AtomicBoolean(false)
    val behavior = Behavior.receiveMessage[String] { _ => Behavior.same }.receiveSignal {
      case (_, Signal.PostStop) =>
        cleanup.set(true)
        Behavior.same
    }
    val ref = system.spawnSingle("terminal-same", 4, OverflowPolicy.RejectNew, behavior)
    ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.TerminalProcessed)
    cleanup.get() shouldBe true
  }

  it should "preserve a replacement factory failure before the terminal" in withSystem() { system =>
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    val failure = new IllegalStateException("replacement failed")
    val behavior = Behavior.initialize[String] { _ =>
      entered.countDown()
      release.await()
      Behavior.receiveMessage[String] { _ => Behavior.same }
    }
    val ref = system.spawnSingle("replacement-failure", 4, OverflowPolicy.RejectNew, behavior)
    entered.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    try {
      system.replaceBehavior(ref, Behavior.initialize[String] { _ => throw failure }) shouldBe 1
      ref.sealWithTerminal("terminal") shouldBe SendResult.Enqueued
    } finally release.countDown()
    ref.awaitCompletion(5000) shouldBe Some(WorkerCompletion.Failed("replacement failed", Some(failure)))
  }

  "ReplyRef.request" should "publish an admitted actor's actual state transition" in withSystem() { system =>
      def behavior(total: Int): Behavior[(Int, ReplyRef[Int])] = Behavior.receiveMessage {
        case (increment, reply) =>
          val next = total + increment
          reply.succeed(next) shouldBe SendResult.Enqueued
          behavior(next)
      }
      val owner = system.spawnSingle("request-state", 8, OverflowPolicy.RejectNew, behavior(0))
      val first = ReplyRef.request[Int](reply => Success(owner.send(2 -> reply)))
      val second = ReplyRef.request[Int](reply => Success(owner.send(3 -> reply)))
      scala.concurrent.Await.result(first, scala.concurrent.duration.Duration(5, java.util.concurrent.TimeUnit.SECONDS)) shouldBe Success(2)
      scala.concurrent.Await.result(second, scala.concurrent.duration.Duration(5, java.util.concurrent.TimeUnit.SECONDS)) shouldBe Success(5)
  }

  it should "drain an admitted actor request through graceful shutdown with exact fatal reply data" in withSystem() { system =>
      val entered = new java.util.concurrent.CountDownLatch(1)
      val release = new java.util.concurrent.CountDownLatch(1)
      val cause = new LinkageError("actual actor failure")
      val owner = system.spawnSingle("request-drain", 8, OverflowPolicy.RejectNew,
        Behavior.receiveMessage[ReplyRef[Int]] { reply =>
          entered.countDown()
          release.await()
          val _ = reply.fail(cause)
          Behavior.same
        })
      val response = ReplyRef.request[Int](reply => Success(owner.send(reply)))
      try {
        entered.await(5L, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        val _ = system.shutdown(ShutdownMode.GracefulDrain)
        response.value shouldBe None
        release.countDown()
        scala.concurrent.Await.result(response, scala.concurrent.duration.Duration(5, java.util.concurrent.TimeUnit.SECONDS)) shouldBe Failure(cause)
        system.hasTerminated(5000L) shouldBe true
        ReplyRef.request[Int](reply => Success(owner.send(reply))).value match {
          case Some(Success(Failure(refusal))) => refusal shouldBe a[IllegalStateException]
          case other => fail(s"Expected post-shutdown refusal data, observed $other")
        }
      } finally release.countDown()
  }
  // --- Basic send/receive ---

  "ThreadedWorkerSystem" should "spawn a single worker and process messages" in withSystem() {
    system =>
      val count = new AtomicInteger(0)
      val ref = system.spawnSingle(
        "counter",
        64,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[String] { msg =>
          count.incrementAndGet()
          Behavior.same
        },
      )

      ref.send("a") shouldBe SendResult.Enqueued
      ref.send("b") shouldBe SendResult.Enqueued
      ref.send("c") shouldBe SendResult.Enqueued
      Thread.sleep(100)
      count.get() shouldBe 3
  }

  it should "schedule admitted batches and stop owned pools without consuming caller interruption" in withSystem() {
    system =>
      val pool = system.createPool(poolConfig(threadCount = 1, throughput = 1))
      val executed = new CountDownLatch(1)
      Thread.currentThread().interrupt()
      try {
        pool.submit(new Runnable {
          override def run(): Unit = executed.countDown()
        }) shouldBe 1
        Thread.currentThread().isInterrupted shouldBe true
        pool.shutdown() shouldBe 1
        Thread.currentThread().isInterrupted shouldBe true
      } finally {
        val _ = Thread.interrupted()
      }
      executed.await(2L, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
      pool.hasTerminated(2_000L) shouldBe true
  }

  it should "spawn a single worker from a prewarmed reject-new mailbox" in withSystem() {
    system =>
      val count = new AtomicInteger(0)
      val mailbox = system.createPrewarmedMailbox[String](64)
      val ref = system.spawnSingleWithMailbox(
        "prewarmed-counter",
        mailbox,
        Behavior.receiveMessage[String] { _ =>
          count.incrementAndGet()
          Behavior.same
        },
      )

      ref.send("a") shouldBe SendResult.Enqueued
      ref.send("b") shouldBe SendResult.Enqueued
      Thread.sleep(100)
      count.get() shouldBe 2
  }

  it should "report worker name" in withSystem() { system =>
    val ref = system.spawnSingle(
      "my-worker",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.same },
    )
    ref.name shouldBe "my-worker"
  }

  it should "recreate a native worker system after clean shutdown" in {
    val finished = new CountDownLatch(1)
    val failure = new AtomicReference[Throwable](null)

    val runner = new Thread {
      override def run(): Unit = {
        try {
          def createAndShutdown(): Unit = {
            val system = newSystem(blockingConfig(workerCount = 2))
            val processed = new AtomicInteger(0)
            try {
              val refA = system.spawnSingle(
                "idle-a",
                64,
                OverflowPolicy.RejectNew,
                Behavior.receiveMessage[String] { _ =>
                  processed.incrementAndGet()
                  Behavior.same
                },
              )
              val refB = system.spawnSingle(
                "idle-b",
                64,
                OverflowPolicy.RejectNew,
                Behavior.receiveMessage[String] { _ =>
                  processed.incrementAndGet()
                  Behavior.same
                },
              )
              (0 until 50).foreach { idx =>
                refA.send(s"a-$idx")
                refB.send(s"b-$idx")
              }
              eventually(processed, expected = 100)
            } finally {
              system.shutdown(ShutdownMode.GracefulDrain)
              system.hasTerminated(2000)
            }
          }

          createAndShutdown()
          createAndShutdown()
        } catch {
          case t: Throwable => failure.set(t)
        } finally {
          finished.countDown()
        }
      }
    }

    runner.setName("native-worker-system-recreate")
    runner.setDaemon(true)
    runner.start()

    finished.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    Option(failure.get()).foreach(throw _)
  }

  it should "recreate a native worker system after an admin timer fires on an otherwise idle worker" in {
    val finished = new CountDownLatch(1)
    val failure = new AtomicReference[Throwable](null)

    val runner = new Thread {
      override def run(): Unit = {
        try {
          def createRunAndShutdown(): Unit = {
            val system = newSystem(blockingConfig(workerCount = 2))
            val fired = new CountDownLatch(1)
            val processed = new AtomicInteger(0)
            try {
              val refA = system.spawnSingle(
                "timer-idle-a",
                64,
                OverflowPolicy.RejectNew,
                Behavior.receiveMessage[String] { _ =>
                  processed.incrementAndGet()
                  Behavior.same
                },
              )
              val refB = system.spawnSingle(
                "timer-idle-b",
                64,
                OverflowPolicy.RejectNew,
                Behavior.withTimerScheduler[String] { timers =>
                  timers.startSingleAdminTimer(TimerKey("tick"), "tick", 50L)
                  Behavior.receiveMessage[String] { msg =>
                    if (msg == "tick") { fired.countDown() }
                    else { processed.incrementAndGet() }
                    Behavior.same
                  }
                },
              )
              (0 until 50).foreach { idx =>
                refA.send(s"a-$idx")
                refB.send(s"b-$idx")
              }
              eventually(processed, expected = 100)
              fired.await(2, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
            } finally {
              system.shutdown(ShutdownMode.GracefulDrain)
              system.hasTerminated(2000)
            }
          }

          createRunAndShutdown()
          createRunAndShutdown()
        } catch {
          case t: Throwable => failure.set(t)
        } finally {
          finished.countDown()
        }
      }
    }

    runner.setName("native-worker-system-timer-recreate")
    runner.setDaemon(true)
    runner.start()

    finished.await(5, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
    Option(failure.get()).foreach(throw _)
  }

  private def eventually(counter: AtomicInteger, expected: Int): Unit = {
    val deadline = System.currentTimeMillis() + 2000L
    while (counter.get() < expected && System.currentTimeMillis() < deadline) {
      Thread.sleep(10L)
    }
    counter.get() shouldBe expected
  }

  // --- Behavior transitions ---

  it should "support behavior transitions via recursive calls" in withSystem() { system =>
    sealed trait Cmd
    case object Increment extends Cmd
    case class GetCount(replyTo: ReplyRef[Int]) extends Cmd

    def counter(n: Int): Behavior[Cmd] = {
      Behavior.receiveMessage[Cmd] { msg =>
        msg match {
          case Increment     => counter(n + 1)
          case GetCount(ref) => ref.succeed(n); Behavior.same
        }
      }
    }

    val ref = system.spawnSingle("counter", 64, OverflowPolicy.RejectNew, counter(0))

    ref.send(Increment)
    ref.send(Increment)
    ref.send(Increment)
    Thread.sleep(100)

    val result = new AtomicInteger(-1)
    val replyRef = new ReplyRef[Int] {
      def succeed(value: Int): SendResult = { result.set(value); SendResult.Enqueued }
      def fail(error: Throwable): SendResult = SendResult.Enqueued
    }
    ref.send(GetCount(replyRef))
    Thread.sleep(100)
    result.get() shouldBe 3
  }

  // --- Behavior.stopped ---

  it should "stop worker when behavior returns stopped" in withSystem() { system =>
    val processed = new AtomicInteger(0)
    val ref = system.spawnSingle(
      "stopper",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        processed.incrementAndGet()
        Behavior.stopped
      },
    )

    ref.send("die")
    Thread.sleep(100)
    processed.get() shouldBe 1
    ref.send("after") shouldBe SendResult.RejectedStopped
  }

  // --- Behavior.initialize ---

  it should "invoke Setup factory with correct context" in withSystem() { system =>
    val capturedName = new AtomicReference[String]("")
    val capturedIndex = new AtomicInteger(-1)

    val ref = system.spawnSingle(
      "setup-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.initialize[String] { ctx =>
        capturedName.set(ctx.workerName)
        capturedIndex.set(ctx.workerIndex)
        Behavior.receiveMessage { _ => Behavior.same }
      },
    )

    // Setup runs during start, but we need to give it time on the pool
    ref.send("trigger")
    Thread.sleep(100)
    capturedName.get() shouldBe "setup-test"
    capturedIndex.get() shouldBe 0
  }

  // --- Behavior.receive (with context) ---

  it should "provide context in Behavior.receive" in withSystem() { system =>
    val capturedName = new AtomicReference[String]("")

    val ref = system.spawnSingle(
      "ctx-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receive[String] { (ctx, msg) =>
        capturedName.set(ctx.workerName)
        Behavior.same
      },
    )

    ref.send("hello")
    Thread.sleep(100)
    capturedName.get() shouldBe "ctx-test"
  }

  // --- receiveSignal / PostStop ---

  it should "fire PostStop signal when worker stops" in withSystem() { system =>
    val postStopFired = new AtomicBoolean(false)

    val ref = system.spawnSingle(
      "signal-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ =>
        Behavior.stopped
      }.receiveSignal {
        case (_, Signal.PostStop) =>
          postStopFired.set(true)
          Behavior.stopped
      },
    )

    ref.send("die")
    Thread.sleep(200)
    postStopFired.get() shouldBe true
  }

  // --- FailureDirective.Stop ---

  it should "stop worker on exception when failureHandler returns Stop" in withSystem() {
    system =>
      val ref = system.spawnSingle(
        "fail-stop",
        64,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[String] { _ =>
          throw new RuntimeException("boom")
        },
        failureHandler = _ => FailureDirective.Stop,
      )

      ref.send("crash")
      Thread.sleep(200)
      ref.send("after") shouldBe SendResult.RejectedStopped
  }

  // --- FailureDirective.Restart ---

  it should "restart behavior on exception when failureHandler returns Restart" in withSystem() {
    system =>
      val count = new AtomicInteger(0)

      def restartable(): Behavior[String] = {
        Behavior.receiveMessage[String] { msg =>
          if (msg == "crash") { throw new RuntimeException("boom") }
          count.incrementAndGet()
          Behavior.same
        }
      }

      val ref = system.spawnSingle(
        "fail-restart",
        64,
        OverflowPolicy.RejectNew,
        restartable(),
        failureHandler = _ => FailureDirective.Restart,
      )

      ref.send("crash")
      Thread.sleep(100)
      // After restart, should accept messages with fresh behavior
      ref.send("ok")
      Thread.sleep(100)
      count.get() shouldBe 1
  }

  // --- Worker groups + Dispatcher ---

  it should "spawn a worker group with round-robin routing" in withSystem() { system =>
    val workerHits = new AtomicReference[Map[String, Int]](Map.empty)

    val dispatcher = system.spawnGroup(
      WorkerConfig(name = "pool", workerCount = 3, capacity = 64),
      Behavior.receive[String] { (ctx, msg) =>
        workerHits.updateAndGet { m =>
          val key = ctx.workerName
          m.updated(key, m.getOrElse(key, 0) + 1)
        }
        Behavior.same
      },
    )

    dispatcher.workerCount shouldBe 3

    // Send 6 messages — should round-robin across 3 workers
    (0 until 6).foreach { i => dispatcher.route(s"msg-$i") }
    Thread.sleep(200)

    val hits = workerHits.get()
    hits.size shouldBe 3
    hits.values.foreach { count => count shouldBe 2 }
  }

  // --- Broadcast ---

  it should "broadcast to all workers" in withSystem() { system =>
    val total = new AtomicInteger(0)

    val dispatcher = system.spawnGroup(
      WorkerConfig(name = "bcast", workerCount = 3, capacity = 64),
      Behavior.receiveMessage[String] { _ =>
        total.incrementAndGet()
        Behavior.same
      },
    )

    val result = dispatcher.broadcast("ping")
    result shouldBe a[BroadcastResult.Accepted]
    Thread.sleep(200)
    total.get() shouldBe 3
  }

  // --- Collector drain pattern ---

  it should "support drain/collect pattern with Collector" in withSystem() { system =>
    sealed trait Cmd
    case class Store(value: Int) extends Cmd
    case class Drain(replyTo: ReplyRef[List[Int]]) extends Cmd

    def buffer(items: List[Int]): Behavior[Cmd] = {
      Behavior.receiveMessage[Cmd] { msg =>
        msg match {
          case Store(v)     => buffer(v :: items)
          case Drain(reply) => reply.succeed(items.reverse); Behavior.same
        }
      }
    }

    val dispatcher = system.spawnGroup(
      WorkerConfig(name = "drain", workerCount = 3, capacity = 64),
      buffer(Nil),
    )

    // Store some values across workers
    (1 to 9).foreach { i => dispatcher.route(Store(i)) }
    Thread.sleep(200)

    // Drain all workers
    val collector = Collector[List[Int]](3)
    dispatcher.broadcast(Drain(collector))
    Thread.sleep(200)

    collector.isDone shouldBe true
    collector.successes.flatten.sorted shouldBe (1 to 9).toList
  }

  // --- WithTimers ---

  it should "support WithTimers behavior" in withSystem() { system =>
    val received = new AtomicInteger(0)

    system.spawnSingle(
      "timer-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        timers.startSingleTimer(TimerKey("ping"), "tick", 50)
        Behavior.receiveMessage { msg =>
          received.incrementAndGet()
          Behavior.same
        }
      },
    )

    Thread.sleep(300)
    received.get() should be >= 1
  }

  // --- Graceful drain shutdown ---

  it should "process remaining messages on graceful drain" in {
    val system = newSystem(poolConfig(threadCount = 2))
    val processed = new AtomicInteger(0)

    val ref = system.spawnSingle(
      "drain-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        Thread.sleep(10) // slow processing
        processed.incrementAndGet()
        Behavior.same
      },
    )

    // Enqueue several messages
    (1 to 5).foreach { i => ref.send(s"msg-$i") }
    Thread.sleep(20) // let first message start processing

    system.shutdown(ShutdownMode.GracefulDrain)
    system.hasTerminated(5000) shouldBe true
    processed.get() shouldBe 5
  }

  // --- Immediate shutdown ---

  it should "discard messages on immediate shutdown" in {
    val system = newSystem(poolConfig(threadCount = 1))
    val processed = new AtomicInteger(0)

    val ref = system.spawnSingle(
      "immediate-test",
      256,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { msg =>
        Thread.sleep(50) // slow processing
        processed.incrementAndGet()
        Behavior.same
      },
    )

    // Flood with messages
    (1 to 100).foreach { i => ref.send(s"msg-$i") }
    Thread.sleep(10)

    system.shutdown(ShutdownMode.Immediate)
    system.hasTerminated(5000) shouldBe true
    // Should have processed far fewer than 100
    processed.get() should be < 100
  }

  // --- hasTerminated ---

  it should "return true from hasTerminated when all workers stop" in {
    val system = newSystem(poolConfig(threadCount = 1))
    system.spawnSingle(
      "await-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ => Behavior.same },
    )

    system.shutdown(ShutdownMode.Immediate)
    system.hasTerminated(5000) shouldBe true
    system.isShutdown shouldBe true
  }

  // --- Per-group pool isolation ---

  it should "support separate pools for different worker groups" in {
    val system = newSystem(poolConfig(threadCount = 1))
    try {
      val pool1 = system.createPool(poolConfig(threadCount = 1))
      val pool2 = system.createPool(poolConfig(threadCount = 1))

      val count1 = new AtomicInteger(0)
      val count2 = new AtomicInteger(0)

      val d1 = system.spawnGroupOn(
        pool1,
        WorkerConfig(name = "group1", workerCount = 2, capacity = 64),
        Behavior.receiveMessage[String] { _ =>
          count1.incrementAndGet()
          Behavior.same
        },
      )

      val d2 = system.spawnGroupOn(
        pool2,
        WorkerConfig(name = "group2", workerCount = 2, capacity = 64),
        Behavior.receiveMessage[String] { _ =>
          count2.incrementAndGet()
          Behavior.same
        },
      )

      d1.broadcast("ping")
      d2.broadcast("pong")
      Thread.sleep(200)

      count1.get() shouldBe 2
      count2.get() shouldBe 2
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Throughput limiting ---

  it should "respect throughput limit" in {
    // With throughput=1 and 1 thread, multiple workers should get fair scheduling
    val system = newSystem(poolConfig(threadCount = 1, throughput = 1))
    try {
      val hits = new AtomicReference[Map[String, Int]](Map.empty)

      val dispatcher = system.spawnGroup(
        WorkerConfig(name = "fair", workerCount = 2, capacity = 64),
        Behavior.receive[String] { (ctx, msg) =>
          hits.updateAndGet { m =>
            val key = ctx.workerName
            m.updated(key, m.getOrElse(key, 0) + 1)
          }
          Behavior.same
        },
      )

      // Send 10 to each worker directly
      (0 until 10).foreach { _ => dispatcher.worker(0).send("a") }
      (0 until 10).foreach { _ => dispatcher.worker(1).send("b") }
      Thread.sleep(500)

      val h = hits.get()
      h.getOrElse("fair-0", 0) shouldBe 10
      h.getOrElse("fair-1", 0) shouldBe 10
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Worker group context ---

  it should "provide correct workerIndex in group context" in withSystem() { system =>
    val indices = new AtomicReference[Set[Int]](Set.empty)

    val dispatcher = system.spawnGroup(
      WorkerConfig(name = "idx", workerCount = 3, capacity = 64),
      Behavior.initialize[String] { ctx =>
        indices.updateAndGet { s => s + ctx.workerIndex }
        Behavior.receiveMessage { _ => Behavior.same }
      },
    )

    // Setup runs on start, send a message to trigger pool processing
    dispatcher.broadcast("trigger")
    Thread.sleep(200)
    indices.get() shouldBe Set(0, 1, 2)
  }

  // --- scheduleRepeatedly / startTimerAtFixedRate ---

  it should "support repeating timers via scheduleRepeatedly" in withSystem() { system =>
    val count = new AtomicInteger(0)

    val ref = system.spawnSingle(
      "repeat-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ =>
        count.incrementAndGet()
        Behavior.same
      },
    )

    system.scheduler.scheduleRepeatedly(10, 30, ref, "tick")
    Thread.sleep(200)
    // Should have fired multiple times
    count.get() should be >= 3
  }

  it should "support startTimerAtFixedRate in WithTimers" in withSystem() { system =>
    val count = new AtomicInteger(0)

    system.spawnSingle(
      "fixedrate-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        timers.startTimerAtFixedRate(TimerKey("heartbeat"), "beat", 30)
        Behavior.receiveMessage { _ =>
          count.incrementAndGet()
          Behavior.same
        }
      },
    )

    Thread.sleep(200)
    count.get() should be >= 3
  }

  it should "support cancelling a repeating timer" in withSystem() { system =>
    val count = new AtomicInteger(0)

    system.spawnSingle(
      "cancel-timer-test",
      64,
      OverflowPolicy.RejectNew,
      Behavior.withTimerScheduler[String] { timers =>
        timers.startTimerAtFixedRate(TimerKey("tick"), "t", 20)
        Behavior.receiveMessage { msg =>
          val n = count.incrementAndGet()
          if (n >= 3) {
            timers.cancel(TimerKey("tick"))
          }
          Behavior.same
        }
      },
    )

    Thread.sleep(300)
    val final_count = count.get()
    // Should have stopped around 3
    final_count should be >= 3
    // Wait more and verify it stopped
    Thread.sleep(100)
    count.get() shouldBe final_count
  }

  // --- Mailbox overflow in native ---

  it should "return RejectedFull when mailbox is full" in withSystem() { system =>
    val ref = system.spawnSingle(
      "full-test",
      2,
      OverflowPolicy.RejectNew,
      Behavior.receiveMessage[String] { _ =>
        Thread.sleep(500) // hold the thread so mailbox stays full
        Behavior.same
      },
    )

    // First message gets enqueued and starts processing (holds thread)
    ref.send("a") shouldBe SendResult.Enqueued
    Thread.sleep(50) // let it start processing
    // Fill the mailbox
    ref.send("b") shouldBe SendResult.Enqueued
    ref.send("c") shouldBe SendResult.Enqueued
    // Now should be full
    ref.send("d") shouldBe SendResult.RejectedFull
  }

  // --- Blocking pool boundary ---

  it should "support blocking pool for I/O-bound workers" in {
    val system = newSystem(poolConfig(threadCount = 1))
    try {
      val blockingPool = system.createPool(blockingConfig(workerCount = 2))

      val worker1Done = new AtomicBoolean(false)
      val worker2Done = new AtomicBoolean(false)

      val dispatcher = system.spawnGroupOn(
        blockingPool,
        WorkerConfig(name = "io", workerCount = 2, capacity = 64),
        Behavior.receive[String] { (ctx, msg) =>
          // Simulate blocking I/O
          Thread.sleep(100)
          if (ctx.workerIndex == 0) { worker1Done.set(true) }
          else { worker2Done.set(true) }
          Behavior.same
        },
      )

      // Send to both workers — they should run concurrently on separate threads
      dispatcher.worker(0).send("block")
      dispatcher.worker(1).send("block")
      Thread.sleep(300)

      // Both should complete even though each blocks for 100ms
      // because blocking pool gives enough threads for simultaneous blocked workers
      worker1Done.get() shouldBe true
      worker2Done.get() shouldBe true
    } finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  it should "create blocking pool with correct config" in {
    val config = blockingConfig(workerCount = 4)
    threadCount(config) shouldBe 4
    throughput(config) shouldBe 1
  }

  // --- context.spawn ---

  it should "allow spawning child actors from within a behavior" in withSystem() { system =>
    val childProcessed = new AtomicInteger(0)

    val parent = system.spawnSingle(
      "parent",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receive[String] { (ctx, msg) =>
        val child = ctx.spawn(
          "child",
          Behavior.receiveMessage[String] { _ =>
            childProcessed.incrementAndGet()
            Behavior.same
          },
        )
        child.send("from-parent")
        Behavior.same
      },
    )

    parent.send("trigger")
    Thread.sleep(200)
    childProcessed.get() shouldBe 1
  }

  it should "spawn multiple children that process independently" in withSystem() { system =>
    val results = new java.util.concurrent.ConcurrentLinkedQueue[String]()

    val parent = system.spawnSingle(
      "multi-parent",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receive[Int] { (ctx, n) =>
        (0 until n).foreach { i =>
          val child = ctx.spawn(
            s"child-$i",
            Behavior.receiveMessage[String] { msg =>
              results.add(msg)
              Behavior.same
            },
          )
          child.send(s"hello-$i")
        }
        Behavior.same
      },
    )

    parent.send(3)
    Thread.sleep(300)
    results.size() shouldBe 3
  }

  // --- Reject after shutdown ---

  it should "reject spawning after shutdown" in {
    val system = newSystem(poolConfig())
    system.shutdown(ShutdownMode.Immediate)
    system.hasTerminated(1000)

    an[IllegalArgumentException] should be thrownBy {
      system.spawnSingle(
        "fail",
        64,
        OverflowPolicy.RejectNew,
        Behavior.receiveMessage[String] { _ => Behavior.same },
      )
    }
  }
}
