// SPDX-License-Identifier: GPL-3.0-only WITH Classpath-exception-2.0

package com.julienstengel.miniactors

import scala.collection.mutable
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

class BehaviorSpec extends AnyFlatSpec with Matchers {

  private val stubScheduler: Scheduler = new Scheduler {
    def schedule[A](delayMs: Long, target: WorkerRef[A], msg: A): Cancellable = {
      Cancellable.noop
    }
    def scheduleRepeatedly[A](
        initialDelayMs: Long,
        intervalMs: Long,
        target: WorkerRef[A],
        msg: A,
    ): Cancellable = {
      Cancellable.noop
    }
  }

  private def receiveHandler[A](b: Behavior[A]): (WorkerContext[A], A) => Behavior[A] = {
    b.asInstanceOf[Behavior.Receive[A, WorkerContext[A]]].handler
  }

  private def setupFactory[A](b: Behavior[A]): WorkerContext[A] => Behavior[A] = {
    b.asInstanceOf[Behavior.Setup[A, WorkerContext[A]]].factory
  }

  private def signalHandler[A](b: Behavior[A]): PartialFunction[(WorkerContext[A], Signal), Behavior[A]] = {
    b.asInstanceOf[Behavior.WithSignalHandler[A, WorkerContext[A]]].handler
  }

  private def signalInner[A](b: Behavior[A]): Behavior[A] = {
    b.asInstanceOf[Behavior.WithSignalHandler[A, WorkerContext[A]]].behavior
  }

  private def stubContext[A](
      workerRef: WorkerRef[A],
      disp: Option[Dispatcher[A]] = None,
  ): WorkerContext[A] = {
    new WorkerContext[A] {
      def self: WorkerRef[A] = workerRef
      def scheduler: Scheduler = stubScheduler
      def workerName: String = workerRef.name
      def workerIndex: Int = 0
      def groupDispatcher: Option[Dispatcher[A]] = disp
      def spawn[B](
          name: String,
          behavior: Behavior[B],
          capacity: Int,
          overflowPolicy: OverflowPolicy,
          failureHandler: Throwable => FailureDirective,
      ): WorkerRef[B] = WorkerRef.dead[B](name)
    }
  }

  private val stubSystem: WorkerSystem = new WorkerSystem {
    def spawnCommittedSingle[A, S, R](name: String, initial: S, receive: (S, A) => CommittedTransition[S, R],
        failureHandler: Throwable => FailureDirective, adminBurstLimit: Int): CommittedWorkerRef[A, S, R] =
      throw new UnsupportedOperationException("test stub has no committed runtime")

    def scheduler: Scheduler = stubScheduler
    def shutdown(mode: ShutdownMode): Int = 0
    def hasTerminated(timeoutMs: Long): Boolean = true
    def isShutdown: Boolean = false
    def spawnGroup[A](config: WorkerConfig, behavior: Behavior[A]): Dispatcher[A] =
      throw new UnsupportedOperationException("stub system cannot spawn")
    def spawnSingle[A](
        name: String,
        capacity: Int,
        overflowPolicy: OverflowPolicy,
        behavior: Behavior[A],
        failureHandler: Throwable => FailureDirective,
        adminBurstLimit: Int,
    ): WorkerRef[A] = WorkerRef.dead[A](name)
    def spawnGrowableSingle[A](
        name: String,
        behavior: Behavior[A],
        failureHandler: Throwable => FailureDirective,
        adminBurstLimit: Int,
    ): WorkerRef[A] = WorkerRef.dead[A](name)
  }

  // --- WorkerRef.dead ---

  "WorkerRef.dead" should "always return RejectedStopped for send" in {
    val ref = WorkerRef.dead[String]("gone")
    ref.send("hello") shouldBe SendResult.RejectedStopped
    ref.send("world") shouldBe SendResult.RejectedStopped
  }

  it should "return RejectedStopped for sendAdmin" in {
    val ref = WorkerRef.dead[String]("gone")
    ref.sendAdmin("control") shouldBe SendResult.RejectedStopped
  }

  it should "reject a behavior replacement through the system" in {
    val ref = WorkerRef.dead[String]("gone")
    stubSystem.replaceBehavior(ref, Behavior.receiveMessage[String](_ => Behavior.same)) shouldBe 0
  }

  it should "report its name" in {
    WorkerRef.dead[Int]("my-worker").name shouldBe "my-worker"
  }

  // --- Cancellable.noop ---

  "Cancellable.noop" should "return 0 on cancel" in {
    Cancellable.noop.cancel() shouldBe 0
  }

  it should "be safe to call repeatedly" in {
    Cancellable.noop.cancel() shouldBe 0
    Cancellable.noop.cancel() shouldBe 0
  }

  // --- Behavior factories ---

  "Behavior.receive" should "wrap a handler" in {
    val b = Behavior.receive[String] { (ctx, msg) =>
      Behavior.same
    }
    b shouldBe a[Behavior.Receive[?, ?]]
  }

  "Behavior.receiveMessage" should "wrap a handler" in {
    val b = Behavior.receiveMessage[String] { msg =>
      Behavior.same
    }
    b shouldBe a[Behavior.ReceiveMessage[?]]
  }

  "Behavior.initialize" should "wrap a factory" in {
    val b = Behavior.initialize[String] { ctx =>
      Behavior.receiveMessage(msg => Behavior.same)
    }
    b shouldBe a[Behavior.Setup[?, ?]]
  }

  it should "invoke the factory with the provided context" in {
    var capturedName: Option[String] = None
    val b = Behavior.initialize[String] { ctx =>
      capturedName = Some(ctx.workerName)
      Behavior.receiveMessage(msg => Behavior.same)
    }

    val factory = setupFactory(b)
    val ref = WorkerRef.dead[String]("setup-test")
    factory(stubContext(ref))
    capturedName shouldBe Some("setup-test")
  }

  "Behavior.withTimerScheduler" should "wrap a timer factory" in {
    val b = Behavior.withTimerScheduler[String] { timers =>
      Behavior.receiveMessage(msg => Behavior.same)
    }
    b shouldBe a[Behavior.WithTimers[?]]
  }

  it should "invoke the factory with a TimerScheduler" in {
    var received = false
    val b = Behavior.withTimerScheduler[String] { timers =>
      received = true
      Behavior.receiveMessage(msg => Behavior.same)
    }

    val Behavior.WithTimers(factory) = b: @unchecked
    val stubTimers = new TimerScheduler[String] {
      def startSingleTimer(key: TimerKey, msg: String, delayMs: Long): Cancellable = Cancellable.noop
      def startTimerAtFixedRate(key: TimerKey, msg: String, intervalMs: Long): Cancellable = Cancellable.noop
      def startSingleAdminTimer(key: TimerKey, msg: String, delayMs: Long): Cancellable = Cancellable.noop
      def startAdminTimerAtFixedRate(key: TimerKey, msg: String, intervalMs: Long): Cancellable = Cancellable.noop
      def cancel(key: TimerKey): Int = 0
      def cancelActive(): Int = 0
      def isTimerActive(key: TimerKey): Boolean = false
    }

    val inner = factory(stubTimers)
    received shouldBe true
    inner shouldBe a[Behavior.ReceiveMessage[?]]
  }

  // --- Singletons ---

  "Behavior.same" should "return the SameMarker singleton" in {
    Behavior.same[String] shouldBe Behavior.SameMarker
    Behavior.same[Int] shouldBe Behavior.SameMarker
    Behavior.same[String] should be theSameInstanceAs Behavior.same[Int]
  }

  "Behavior.stopped" should "return the StoppedMarker singleton" in {
    Behavior.stopped[String] shouldBe Behavior.StoppedMarker
    Behavior.stopped[Int] shouldBe Behavior.StoppedMarker
    Behavior.stopped[String] should be theSameInstanceAs Behavior.stopped[Int]
  }

  "Behavior.unhandled" should "return the UnhandledMarker singleton" in {
    Behavior.unhandled[String] shouldBe Behavior.UnhandledMarker
    Behavior.unhandled[Int] shouldBe Behavior.UnhandledMarker
    Behavior.unhandled[String] should be theSameInstanceAs Behavior.unhandled[Int]
  }

  it should "be distinct from same and stopped" in {
    Behavior.unhandled[String] should not be Behavior.SameMarker
    Behavior.unhandled[String] should not be Behavior.StoppedMarker
  }

  // --- receiveSignal ---

  "receiveSignal" should "wrap a behavior with a signal handler" in {
    val inner = Behavior.receiveMessage[String](msg => Behavior.same)
    val b = inner.receiveSignal {
      case (ctx, Signal.PostStop) => Behavior.stopped
    }
    b shouldBe a[Behavior.WithSignalHandler[?, ?]]
    val wrapped = signalInner(b)
    wrapped shouldBe theSameInstanceAs(inner)
  }

  it should "invoke the handler for matching signals" in {
    val inner = Behavior.receiveMessage[String](msg => Behavior.same)
    val b = inner.receiveSignal {
      case (ctx, Signal.PostStop) => Behavior.stopped
    }

    val handler = signalHandler(b)
    val ref = WorkerRef.dead[String]("sig-test")
    val ctx = stubContext(ref)

    handler.isDefinedAt((ctx, Signal.PostStop)) shouldBe true
    handler((ctx, Signal.PostStop)) shouldBe Behavior.StoppedMarker
  }

  it should "support chaining with outermost handler checked first" in {
    var firstCalled = false
    var secondCalled = false

    val inner = Behavior.receiveMessage[String](msg => Behavior.same)
    val chained = inner
      .receiveSignal {
        case (ctx, Signal.PostStop) =>
          firstCalled = true
          Behavior.stopped
      }
      .receiveSignal {
        case (ctx, Signal.PostStop) =>
          secondCalled = true
          Behavior.same
      }

    // Structure: outer WithSignalHandler wraps inner WithSignalHandler
    val mid = signalInner(chained)
    val outerHandler = signalHandler(chained)
    mid shouldBe a[Behavior.WithSignalHandler[?, ?]]

    val ref = WorkerRef.dead[String]("chain-test")
    val ctx = stubContext(ref)

    // Outer handler is the one the runtime sees first
    outerHandler.isDefinedAt((ctx, Signal.PostStop)) shouldBe true
    outerHandler((ctx, Signal.PostStop)) shouldBe Behavior.SameMarker
    secondCalled shouldBe true
    firstCalled shouldBe false
  }

  // --- ReplyRef with fail ---

  "ReplyRef" should "support both succeed and fail" in {
    var replied: Option[Int] = None
    var failed: Option[Throwable] = None

    val ref = new ReplyRef[Int] {
      def succeed(value: Int): SendResult = { replied = Some(value); SendResult.Enqueued }
      def fail(error: Throwable): SendResult = { failed = Some(error); SendResult.Enqueued }
    }

    ref.succeed(42)
    replied shouldBe Some(42)
    failed shouldBe None

    val err = new RuntimeException("boom")
    ref.fail(err)
    failed shouldBe Some(err)
  }

  // --- Counter behavior end-to-end ---

  "a counter behavior" should "transition through increment and query" in {
    sealed trait Command
    case object Increment extends Command
    case class GetCount(replyTo: ReplyRef[Int]) extends Command

    def counter(count: Int): Behavior[Command] = {
      Behavior.receive { (ctx, msg) =>
        msg match {
          case Increment =>
            counter(count + 1)
          case GetCount(replyTo) =>
            replyTo.succeed(count)
            Behavior.same
        }
      }
    }

    val ref = WorkerRef.dead[Command]("test")
    val ctx = stubContext(ref)

    val b0 = counter(0)
    val handler = receiveHandler(b0)

    // Increment twice
    val b1 = handler(ctx, Increment)
    b1 shouldBe a[Behavior.Receive[?, ?]]
    val handler1 = receiveHandler(b1)

    val b2 = handler1(ctx, Increment)
    b2 shouldBe a[Behavior.Receive[?, ?]]
    val handler2 = receiveHandler(b2)

    // Query — should be 2
    var replied: Option[Int] = None
    val replyRef = new ReplyRef[Int] {
      def succeed(value: Int): SendResult = { replied = Some(value); SendResult.Enqueued }
      def fail(error: Throwable): SendResult = SendResult.Enqueued
    }

    val b3 = handler2(ctx, GetCount(replyRef))
    b3 shouldBe Behavior.SameMarker
    replied shouldBe Some(2)
  }

  // --- Setup + receive lifecycle ---

  "a setup behavior" should "provide context then delegate to inner behavior" in {
    var setupWorkerName: Option[String] = None

    val b = Behavior.initialize[String] { ctx =>
      setupWorkerName = Some(ctx.workerName)
      Behavior.receiveMessage { msg =>
        Behavior.stopped
      }
    }

    val factory = setupFactory(b)
    val ref = WorkerRef.dead[String]("lifecycle-test")
    val inner = factory(stubContext(ref))
    setupWorkerName shouldBe Some("lifecycle-test")

    val Behavior.ReceiveMessage(handler) = inner: @unchecked
    handler("bye") shouldBe Behavior.StoppedMarker
  }

  // --- receiveMessage handler invocation ---

  "Behavior.receiveMessage handler" should "be invocable without context" in {
    val messages = mutable.Buffer.empty[String]
    val b = Behavior.receiveMessage[String] { msg =>
      messages += msg
      Behavior.same
    }

    val Behavior.ReceiveMessage(handler) = b: @unchecked
    handler("one") shouldBe Behavior.SameMarker
    handler("two") shouldBe Behavior.SameMarker
    messages shouldBe Seq("one", "two")
  }

  // --- unhandled in a behavior ---

  "a behavior returning unhandled" should "produce the Unhandled sentinel" in {
    val b = Behavior.receiveMessage[String] { msg =>
      msg match {
        case "known" => Behavior.same
        case _       => Behavior.unhandled
      }
    }

    val Behavior.ReceiveMessage(handler) = b: @unchecked
    handler("known") shouldBe Behavior.SameMarker
    handler("surprise") shouldBe Behavior.UnhandledMarker
  }

  // --- WorkerConfig validation ---

  "WorkerConfig" should "accept valid defaults" in {
    val cfg = WorkerConfig()
    cfg.name shouldBe "worker"
    cfg.workerCount shouldBe 1
    cfg.capacity shouldBe 64
    cfg.overflowPolicy shouldBe OverflowPolicy.RejectNew
  }

  it should "reject workerCount <= 0" in {
    an[IllegalArgumentException] should be thrownBy {
      WorkerConfig(workerCount = 0)
    }
    an[IllegalArgumentException] should be thrownBy {
      WorkerConfig(workerCount = -1)
    }
  }

  it should "reject capacity <= 0" in {
    an[IllegalArgumentException] should be thrownBy {
      WorkerConfig(capacity = 0)
    }
    an[IllegalArgumentException] should be thrownBy {
      WorkerConfig(capacity = -1)
    }
  }

  it should "reject empty name" in {
    an[IllegalArgumentException] should be thrownBy {
      WorkerConfig(name = "")
    }
  }

  it should "default failureHandler to Stop" in {
    val cfg = WorkerConfig()
    cfg.failureHandler(new RuntimeException("boom")) shouldBe FailureDirective.Stop
  }

  it should "accept a custom failureHandler" in {
    val cfg = WorkerConfig(failureHandler = _ => FailureDirective.Restart)
    cfg.failureHandler(new RuntimeException("boom")) shouldBe FailureDirective.Restart
  }

  it should "allow failureHandler to inspect the throwable" in {
    val cfg = WorkerConfig(failureHandler = {
      case _: IllegalArgumentException => FailureDirective.Restart
      case _                           => FailureDirective.Stop
    })
    cfg.failureHandler(new IllegalArgumentException("bad arg")) shouldBe FailureDirective.Restart
    cfg.failureHandler(new RuntimeException("other")) shouldBe FailureDirective.Stop
  }

  it should "preserve failureHandler through copy" in {
    val handler: Throwable => FailureDirective = _ => FailureDirective.Restart
    val cfg = WorkerConfig(failureHandler = handler)
    val copied = cfg.copy(name = "other")
    copied.failureHandler shouldBe theSameInstanceAs(handler)
    copied.failureHandler(new RuntimeException("test")) shouldBe FailureDirective.Restart
  }

  // --- FailureDirective ---

  "FailureDirective" should "have Stop and Restart cases" in {
    FailureDirective.Stop should not be FailureDirective.Restart
  }

  it should "have exactly two members" in {
    FailureDirective.values should have size 2
  }

  it should "be usable in pattern matching" in {
    val directive: FailureDirective = FailureDirective.Restart
    val result = directive match {
      case FailureDirective.Stop    => "stop"
      case FailureDirective.Restart => "restart"
    }
    result shouldBe "restart"
  }
}
