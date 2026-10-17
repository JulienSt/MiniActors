// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Integration tests for context.spawn with complex message flows,
  * real computation, and ask-pattern result verification.
  */
class SpawnIntegrationSpec extends AnyFlatSpec with Matchers {

  private def withSystem(
      poolConfig: NativePoolConfig = NativePoolConfig(threadCount = 4),
  )(f: NativeWorkerSystem => Unit): Unit = {
    val system = new NativeWorkerSystem(poolConfig)
    try { f(system) }
    finally {
      system.shutdown(ShutdownMode.Immediate)
      system.hasTerminated(5000)
    }
  }

  // --- Manager spawns workers, delegates work, collects results via ask ---

  "spawn + ask pattern" should "delegate computation to children and collect results" in withSystem() {
    system =>
      // Worker protocol: compute factorial
      sealed trait WorkerCmd
      case class ComputeFactorial(n: Int, replyTo: ReplyRef[Long]) extends WorkerCmd

      val workerBehavior: Behavior[WorkerCmd] = Behavior.receiveMessage[WorkerCmd] {
        case ComputeFactorial(n, replyTo) =>
          var result = 1L
          (2 to n).foreach { i => result *= i }
          replyTo.succeed(result)
          Behavior.same
      }

      // Manager protocol: spawn a worker, ask it to compute, reply with result
      sealed trait ManagerCmd
      case class Compute(n: Int, replyTo: ReplyRef[Long]) extends ManagerCmd

      val managerBehavior: Behavior[ManagerCmd] = {
        var workerCounter = 0
        Behavior.receive[ManagerCmd] { (ctx, msg) =>
          msg match {
            case Compute(n, replyTo) =>
              workerCounter += 1
              val worker = ctx.spawn(s"factorial-$workerCounter", workerBehavior)
              worker.send(ComputeFactorial(n, replyTo))
              Behavior.same
          }
        }
      }

      val manager = system.spawnSingle("manager", 64, OverflowPolicy.RejectNew, managerBehavior)

      // Ask for factorial(10) = 3628800
      val result1 = new AtomicReference[Long](-1L)
      manager.send(Compute(10, new ReplyRef[Long] {
        def succeed(value: Long): SendResult = { result1.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }))

      // Ask for factorial(5) = 120
      val result2 = new AtomicReference[Long](-1L)
      manager.send(Compute(5, new ReplyRef[Long] {
        def succeed(value: Long): SendResult = { result2.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }))

      val deadline = System.currentTimeMillis() + 5000
      while ((result1.get() == -1L || result2.get() == -1L) && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      result1.get() shouldBe 3628800L
      result2.get() shouldBe 120L
  }

  // --- Manager maintains a registry of named workers ---

  "named worker registry" should "route messages to specific workers by name" in withSystem() {
    system =>
      sealed trait WorkerMsg
      case class Append(text: String) extends WorkerMsg
      case class GetBuffer(replyTo: ReplyRef[String]) extends WorkerMsg

      def bufferWorker(buf: StringBuilder): Behavior[WorkerMsg] = {
        Behavior.receiveMessage[WorkerMsg] {
          case Append(text) =>
            buf.append(text)
            bufferWorker(buf)
          case GetBuffer(replyTo) =>
            replyTo.succeed(buf.toString())
            Behavior.same
        }
      }

      sealed trait ManagerMsg
      case class CreateWorker(name: String) extends ManagerMsg
      case class SendToWorker(name: String, text: String) extends ManagerMsg
      case class AskWorker(name: String, replyTo: ReplyRef[String]) extends ManagerMsg

      def manager(registry: Map[String, WorkerRef[WorkerMsg]]): Behavior[ManagerMsg] = {
        Behavior.receive[ManagerMsg] { (ctx, msg) =>
          msg match {
            case CreateWorker(name) =>
              val ref = ctx.spawn(name, bufferWorker(new StringBuilder))
              manager(registry + (name -> ref))
            case SendToWorker(name, text) =>
              registry.get(name).foreach { ref => ref.send(Append(text)) }
              Behavior.same
            case AskWorker(name, replyTo) =>
              registry.get(name).foreach { ref => ref.send(GetBuffer(replyTo)) }
              Behavior.same
          }
        }
      }

      val mgr = system.spawnSingle("registry", 64, OverflowPolicy.RejectNew, manager(Map.empty))

      // Create two workers
      mgr.send(CreateWorker("alice"))
      mgr.send(CreateWorker("bob"))
      Thread.sleep(100)

      // Send distinct messages to each
      mgr.send(SendToWorker("alice", "hello "))
      mgr.send(SendToWorker("alice", "world"))
      mgr.send(SendToWorker("bob", "foo"))
      mgr.send(SendToWorker("bob", "bar"))
      Thread.sleep(200)

      // Ask each for their buffer
      val aliceResult = new AtomicReference[String](null)
      val bobResult = new AtomicReference[String](null)

      mgr.send(AskWorker("alice", new ReplyRef[String] {
        def succeed(value: String): SendResult = { aliceResult.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }))
      mgr.send(AskWorker("bob", new ReplyRef[String] {
        def succeed(value: String): SendResult = { bobResult.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }))

      val deadline = System.currentTimeMillis() + 5000
      while ((aliceResult.get() == null || bobResult.get() == null) && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      aliceResult.get() shouldBe "hello world"
      bobResult.get() shouldBe "foobar"
  }

  // --- Map-reduce: fan out to workers, collect via Collector ---

  "map-reduce via spawn" should "fan out work and collect results" in withSystem() { system =>
    sealed trait WorkerCmd
    case class CountWords(text: String, replyTo: ReplyRef[Map[String, Int]]) extends WorkerCmd

    val wordCounter: Behavior[WorkerCmd] = Behavior.receiveMessage[WorkerCmd] {
      case CountWords(text, replyTo) =>
        val counts = text.split("\\s+").groupBy(identity).map { case (w, arr) => (w, arr.length) }
        replyTo.succeed(counts)
        Behavior.stopped
    }

    sealed trait CoordinatorCmd
    case class RunJob(texts: List[String], replyTo: ReplyRef[Map[String, Int]]) extends CoordinatorCmd

    val coordinator: Behavior[CoordinatorCmd] = Behavior.receive[CoordinatorCmd] { (ctx, msg) =>
      msg match {
        case RunJob(texts, replyTo) =>
          val collector = Collector[Map[String, Int]](texts.size)
          texts.zipWithIndex.foreach { case (text, i) =>
            val worker = ctx.spawn(s"word-counter-$i", wordCounter)
            worker.send(CountWords(text, collector))
          }
          // Poll for completion in a timer
          ctx.scheduler.scheduleRepeatedly(50, 50, ctx.self,
            RunJob(Nil, null).asInstanceOf[CoordinatorCmd]) // hacky reuse, see below
          // Actually, let's use a simpler approach: a dedicated check message
          Behavior.receiveMessage[CoordinatorCmd] { _ =>
            if (collector.isDone) {
              val merged = collector.successes.foldLeft(Map.empty[String, Int]) { (acc, m) =>
                m.foldLeft(acc) { case (a, (k, v)) => a.updated(k, a.getOrElse(k, 0) + v) }
              }
              replyTo.succeed(merged)
              Behavior.stopped
            } else {
              Behavior.same
            }
          }
      }
    }

    val coord = system.spawnSingle("coordinator", 64, OverflowPolicy.RejectNew, coordinator)

    val texts = List(
      "the quick brown fox",
      "the lazy brown dog",
      "the quick fox jumps",
    )

    val result = new AtomicReference[Map[String, Int]](null)
    coord.send(RunJob(texts, new ReplyRef[Map[String, Int]] {
      def succeed(value: Map[String, Int]): SendResult = { result.set(value); SendResult.Enqueued }
      def fail(error: Throwable): SendResult = SendResult.Enqueued
    }))

    val deadline = System.currentTimeMillis() + 5000
    while (result.get() == null && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }

    val counts = result.get()
    counts should not be null
    counts("the") shouldBe 3
    counts("quick") shouldBe 2
    counts("brown") shouldBe 2
    counts("fox") shouldBe 2
    counts("lazy") shouldBe 1
    counts("dog") shouldBe 1
    counts("jumps") shouldBe 1
  }

  // --- Pipeline: chain of workers, each transforms and forwards ---

  "pipeline of spawned workers" should "process through a chain and return final result" in withSystem() {
    system =>
      // Each stage: receive (value, replyTo), transform, either forward or reply
      case class Payload(value: Int, replyTo: ReplyRef[Int])

      def multiplier(factor: Int, next: Option[WorkerRef[Payload]]): Behavior[Payload] = {
        Behavior.receiveMessage[Payload] { msg =>
          val result = msg.value * factor
          next match {
            case Some(ref) => ref.send(Payload(result, msg.replyTo))
            case None      => msg.replyTo.succeed(result)
          }
          Behavior.same
        }
      }

      // Build a 3-stage pipeline: *2 -> *3 -> *5 = *30
      val pipelineBuilder: Behavior[Payload] = Behavior.initialize[Payload] { ctx =>
        val stage3 = ctx.spawn("stage3", multiplier(5, None))
        val stage2 = ctx.spawn("stage2", multiplier(3, Some(stage3)))
        multiplier(2, Some(stage2))
      }

      val pipeline = system.spawnSingle("pipeline", 64, OverflowPolicy.RejectNew, pipelineBuilder)

      // Send 7 through the pipeline: 7 * 2 * 3 * 5 = 210
      val result = new AtomicReference[Int](-1)
      pipeline.send(Payload(7, new ReplyRef[Int] {
        def succeed(value: Int): SendResult = { result.set(value); SendResult.Enqueued }
        def fail(error: Throwable): SendResult = SendResult.Enqueued
      }))

      val deadline = System.currentTimeMillis() + 5000
      while (result.get() == -1 && System.currentTimeMillis() < deadline) {
        Thread.sleep(10)
      }

      result.get() shouldBe 210
  }

  // --- Stopped children return RejectedStopped ---

  "stopped child" should "reject sends with RejectedStopped" in withSystem() { system =>
    sealed trait Cmd
    case class SpawnAndStop(replyTo: ReplyRef[WorkerRef[String]]) extends Cmd

    val parent = system.spawnSingle(
      "stopper-parent",
      64,
      OverflowPolicy.RejectNew,
      Behavior.receive[Cmd] { (ctx, msg) =>
        msg match {
          case SpawnAndStop(replyTo) =>
            val child = ctx.spawn(
              "ephemeral",
              Behavior.receiveMessage[String] { _ => Behavior.stopped },
            )
            replyTo.succeed(child)
            Behavior.same
        }
      },
    )

    val childRef = new AtomicReference[WorkerRef[String]](null)
    parent.send(SpawnAndStop(new ReplyRef[WorkerRef[String]] {
      def succeed(value: WorkerRef[String]): SendResult = { childRef.set(value); SendResult.Enqueued }
      def fail(error: Throwable): SendResult = SendResult.Enqueued
    }))

    val deadline = System.currentTimeMillis() + 5000
    while (childRef.get() == null && System.currentTimeMillis() < deadline) {
      Thread.sleep(10)
    }

    val child = childRef.get()
    child should not be null

    // Send one message to make it stop
    child.send("die")
    Thread.sleep(200)

    // Now it should be stopped
    child.send("after") shouldBe SendResult.RejectedStopped
  }
}
