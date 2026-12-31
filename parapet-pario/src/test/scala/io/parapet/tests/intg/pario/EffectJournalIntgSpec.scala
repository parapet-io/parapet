package io.parapet.tests.intg.pario

import io.parapet.dsl.Dsl.DslF
import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.exceptions.RecoveryContractViolation
import io.parapet.journal.effect.{EffectEntry, EffectKey, EffectLog, EffectOutcome, PathSegment}
import io.parapet.journal.log.Log
import io.parapet.journal.{EffectReplayPolicy, FileUtils, JournalConfig, JournalEntry, JournalStoreLocal, Recorder}
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.tests.intg.RecoveryContractSpec.relatedErrors
import io.parapet.tests.intg.pario.EffectJournalIntgSpec.given
import io.parapet.testutils.EventStore
import io.parapet.{Codec, CodecAvailability, Event, ParConfig, Process, ProcessRef, Replayable}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.Try

/** The effect journal in a running application: what a replayable process's `suspend` records live. */
class EffectJournalIntgSpec extends AnyFunSuite with BasicParIOSpec:

  import EffectJournalIntgSpec.*
  import dsl.*

  /** A replayable process whose handlers run `suspend`. */
  final class Recorded(override val ref: ProcessRef[Event], events: EventStore[ParIO, Event], callEnds: Boolean = true)
      extends Process[ParIO, Command]
      with Replayable:

    // Reports that it runs. Unless `callEnds`, it then runs until it is cancelled.
    private def started(ref: ProcessRef[Event]): ParIO[Unit] =
      ct.delay(events.add(ref, Running)) >> (if callEnds then ct.pure(()) else ParIO.sleep(1.hour))

    def handle: Receive =
      case Twice(n) =>
        for
          first  <- suspend(ct.delay(n))
          second <- suspend(ct.delay(first * 2))
          _      <- eval(events.add(ref, Result(second)))
        yield ()
      case Fail(message) =>
        suspend(ct.raiseError[Int](new IOException(message)))
          .map(_ => ())
          .handleError((error: Throwable) => eval(events.add(ref, Caught(error.toString))))
      case Unencodable =>
        suspend(ct.delay(new Object)).map(_ => ())
      case Touch =>
        suspend(ct.delay(())) ++ eval(events.add(ref, Touched))
      case ForkValue =>
        for
          fiber  <- fork(suspend(ct.delay(7)))
          first  <- fiber.join
          _      <- fiber.cancel
          second <- fiber.join
          _      <- eval(events.add(ref, Joined(s"$first $second")))
        yield ()
      case ForkFailure =>
        for
          fiber   <- fork(suspend(ct.raiseError[Int](new IOException("disk full"))))
          outcome <- fiber.join
          _       <- eval(events.add(ref, Joined(outcome.toString)))
        yield ()
      case ForkThrow =>
        for
          fiber   <- fork(eval[Int](throw new IOException("disk full")))
          outcome <- fiber.join
          _       <- eval(events.add(ref, Joined(outcome.toString)))
        yield ()
      case ForkCancelNow(n) =>
        for
          fiber   <- fork(eval(n))
          _       <- fiber.cancel
          outcome <- fiber.join
          _       <- eval(events.add(ref, Joined(outcome.toString)))
        yield ()
      case UnencodableFork =>
        fork(eval(new Object)).map(_ => ())
      case FailUncaught =>
        suspend(ct.delay[Int](throw new IOException(s"call ${failedCalls.incrementAndGet()}"))).void
      case Undecodable =>
        suspend(ct.delay("text"))(using CodecAvailability.Available(BrokenCodec)).void
          .handleError((error: Throwable) => eval(events.add(ref, Caught(error.toString))))
      case RaceTimeout =>
        for
          winner <- race(suspend(ParIO.sleep(50.millis)) ++ suspend(raceCall), delay(5.seconds))
          after  <- suspend(raceCall)
          _      <- eval(events.add(ref, Raced(s"$winner $after")))
        yield ()
      case StopInSuspend =>
        suspend(started(ref)) ++ eval(events.add(ref, Touched))
      case StopInFork =>
        fork(suspend(started(ref))).void
      case StopInJoinedFork =>
        // The second fork sees the first one cancelled when the application stops.
        for
          first  <- fork(suspend(started(ref)))
          second <- fork(first.join.map(_ => 1))
          _      <- second.join
          _      <- eval(events.add(ref, Touched))
        yield ()
      case StopInRace =>
        race(suspend(started(ref)), delay(1.hour)).void ++ eval(events.add(ref, Touched))
      case CancelSelf =>
        suspend(ct.canceled) ++ eval(events.add(ref, Caught("not reached")))
      case RaceUnencodable =>
        race(suspend(ct.delay(new Object)).map(_ => 1), suspend(ParIO.sleep(1.hour)).map(_ => 2)).void
          .handleError((error: Throwable) => eval(events.add(ref, Caught(error.toString))))
      case ForkCancel =>
        for
          fiber   <- fork(suspend(ParIO.sleep(1.hour)) ++ suspend(ct.delay(1)))
          _       <- fiber.cancel
          outcome <- fiber.join
          _       <- eval(events.add(ref, Joined(outcome.toString)))
        yield ()
      case SlowFork =>
        fork(suspend(ParIO.sleep(200.millis)) ++ suspend(ct.delay(1))).void
      case BackgroundSuspend =>
        background(suspend(ct.delay(1)).void ++ eval(events.add(ref, Touched))).void

  private val failedCalls = new AtomicInteger(0)
  private val raceCalls   = new AtomicInteger(0)

  private def raceCall: ParIO[Int] = ct.delay(raceCalls.incrementAndGet())

  test("a race returns its recorded outcome at replay, without running its sides, and records nothing") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-race")
    val live   = new EventStore[ParIO, Event]
    val driver = onStart(RaceTimeout ~> ref ++ RaceTimeout ~> ref)
    raceCalls.set(0)

    unsafeRun(live.await(2, createApp(ct.pure(Seq(new Recorded(ref, live), driver)), config0 = journalOn(dir)).run))
    live.get(ref) shouldBe Seq(Raced("Left(1) 2"), Raced("Left(3) 4"))
    val recorded = readEffects(dir, ref).map(_.key)

    val replay = new EventStore[ParIO, Event]
    unsafeRun(
      replay.await(2, createApp(ct.pure(Seq(new Recorded(ref, replay), onStart(unit))), config0 = journalOn(dir)).run)
    )

    replay.get(ref) shouldBe live.get(ref)
    raceCalls.get() shouldBe 4
    readEffects(dir, ref).map(_.key) shouldBe recorded
  }

  test("a failure the handler does not catch is logged at replay, and recovery goes on with the next delivery") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fail-uncaught")
    val live   = new EventStore[ParIO, Event]
    val driver = onStart(FailUncaught ~> ref ++ Touch ~> ref)
    failedCalls.set(0)

    unsafeRun(live.await(1, createApp(ct.pure(Seq(new Recorded(ref, live), driver)), config0 = journalOn(dir)).run))
    val recorded = readEffects(dir, ref).map(_.key)

    val replay = new EventStore[ParIO, Event]
    unsafeRun(
      replay.await(1, createApp(ct.pure(Seq(new Recorded(ref, replay), onStart(unit))), config0 = journalOn(dir)).run)
    )

    replay.get(ref) shouldBe Seq(Touched)
    failedCalls.get() shouldBe 1
    readEffects(dir, ref).map(_.key) shouldBe recorded
  }

  test("a recorded value that does not decode fails recovery, and the handler cannot catch it") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-undecodable")
    val live   = new EventStore[ParIO, Event]
    val driver = onStart(Undecodable ~> ref ++ Touch ~> ref)

    unsafeRun(live.await(1, createApp(ct.pure(Seq(new Recorded(ref, live), driver)), config0 = journalOn(dir)).run))

    val replay = new EventStore[ParIO, Event]
    val error  = intercept[Throwable] {
      unsafeRun(
        replay.await(1, createApp(ct.pure(Seq(new Recorded(ref, replay), onStart(unit))), config0 = journalOn(dir)).run)
      )
    }

    withClue(s"expected a RecoveryContractViolation somewhere in: $error\n") {
      relatedErrors(error).exists(_.isInstanceOf[RecoveryContractViolation]) shouldBe true
    }
    replay.get(ref) shouldBe empty
  }

  test("a violation inside a race fails the application, and is not recorded as the race's outcome") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-race-unencodable")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(RaceUnencodable ~> ref)

    val error = intercept[Throwable] {
      unsafeRun(
        events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run)
      )
    }

    withClue(s"expected a RecoveryContractViolation somewhere in: $error\n") {
      relatedErrors(error).exists(_.isInstanceOf[RecoveryContractViolation]) shouldBe true
    }
    events.get(ref) shouldBe empty
    if Files.exists(logDirectory(dir, ref)) then readEffects(dir, ref).filter(_.key.path.size == 1) shouldBe empty
  }

  List(
    StopInSuspend    -> Seq(Running, Touched),
    StopInFork       -> Seq(Running),
    StopInJoinedFork -> Seq(Running, Touched),
    StopInRace       -> Seq(Running, Touched)
  ).foreach { (command, rerun) =>
    test(s"$command: an application stopped while it runs records no outcome, and the policy decides at replay") {
      val dir  = Files.createTempDirectory("effect-journal-intg")
      val ref  = ProcessRef[Event]("effects-stop")
      val live = new EventStore[ParIO, Event]
      // `await` cancels the application once the call runs.
      val app = createApp(
        ct.pure(Seq(new Recorded(ref, live, callEnds = false), onStart(command ~> ref))),
        config0 = journalOn(dir)
      )
      unsafeRun(live.await(1, app.run))

      live.get(ref) shouldBe Seq(Running)
      readDeliveries(dir) should have size 1
      readEffects(dir, ref) shouldBe empty

      def restart(events: EventStore[ParIO, Event], policy: EffectReplayPolicy): Unit =
        val on     = journalOn(dir)
        val config = on.copy(journal = on.journal.copy(effectReplayPolicy = policy))
        unsafeRun(
          events.await(
            rerun.size,
            createApp(ct.pure(Seq(new Recorded(ref, events), onStart(unit))), config0 = config).run
          )
        )

      val failed = new EventStore[ParIO, Event]
      val error  = intercept[Throwable](restart(failed, EffectReplayPolicy.FailFast))
      withClue(s"expected a missing outcome somewhere in: $error\n") {
        relatedErrors(error).exists(_.getMessage.contains("missing outcome")) shouldBe true
      }
      failed.get(ref) shouldBe empty

      val executed = new EventStore[ParIO, Event]
      restart(executed, EffectReplayPolicy.Execute)
      executed.get(ref) shouldBe rerun
    }
  }

  private val ledger = ProcessRef[Event]("effects-ledger")

  /** Stores the events it receives. It is not replayable, so after a restart it has only what is sent again. */
  private def storing(events: EventStore[ParIO, Event]): Process[ParIO, Event] =
    Process
      .builder[ParIO](ref => { case event @ (Result(_) | Touched) => eval(events.add(ref, event)) })
      .ref(ledger)
      .build

  /** A replayable process that runs `body` for every `Touch`. */
  private def onTouch(processRef: ProcessRef[Event])(body: => DslF[ParIO, Unit]): Process[ParIO, Command] =
    new Process[ParIO, Command] with Replayable:
      override val ref: ProcessRef[Event] = processRef
      def handle: Receive                 = { case Touch => body }

  /** Runs an application on `dir` until `events` holds `count` events, then stops it. */
  private def runUntil(count: Int, events: EventStore[ParIO, Event], dir: Path, policy: EffectReplayPolicy)(
      processes: Process[ParIO, ?]*
  ): Unit =
    val on     = journalOn(dir)
    val config = on.copy(journal = on.journal.copy(effectReplayPolicy = policy))
    unsafeRun(events.await(count, createApp(ct.pure(processes), config0 = config).run))

  // The application stops while `call` runs, so the outcome of the step that runs it is missing at the next start.
  // Each handler comes with what the ledger receives live, and what it receives when replay runs the step again.
  List[(String, ParIO[Unit] => DslF[ParIO, Unit], Seq[Event], Seq[Event])](
    (
      "a suspend",
      call => Result(1) ~> ledger ++ suspend(call) ++ Result(2) ~> ledger ++ forward(Result(3), ledger),
      Seq(Result(1)),
      Seq(Result(2), Result(3))
    ),
    (
      "a suspend inside handleError",
      call => Result(1) ~> ledger ++ suspend(call).handleError((_: Throwable) => unit) ++ Result(2) ~> ledger,
      Seq(Result(1)),
      Seq(Result(2))
    ),
    (
      "a suspend before a fork that sends",
      call => suspend(call) ++ fork(Result(1) ~> ledger).void,
      Seq.empty,
      Seq(Result(1))
    ),
    (
      "a suspend inside a fork",
      call => fork(Result(1) ~> ledger ++ suspend(call) ++ Result(2) ~> ledger).void,
      Seq(Result(1)),
      Seq(Result(2))
    ),
    (
      "a fork the handler joins",
      call =>
        for
          fiber <- fork(suspend(call))
          _     <- Result(1) ~> ledger
          _     <- fiber.join
          _     <- Result(2) ~> ledger
        yield (),
      Seq(Result(1)),
      Seq(Result(2))
    ),
    (
      "a race",
      call =>
        race(Result(1) ~> ledger ++ suspend(call) ++ Result(2) ~> ledger, delay(1.hour)).void ++ Result(3) ~> ledger,
      Seq(Result(1)),
      Seq(Result(2), Result(3))
    )
  ).foreach { (step, handler, sentLive, sentAtReplay) =>
    test(s"$step whose outcome is missing: replay makes the sends after it, not those before it, and only once") {
      val dir = Files.createTempDirectory("effect-journal-intg")
      val ref = ProcessRef[Event]("effects-sends")

      def call(events: EventStore[ParIO, Event], ends: Boolean): ParIO[Unit] =
        ct.delay(events.add(ref, Running)) >> (if ends then ct.unit else ParIO.sleep(1.hour))

      val live = new EventStore[ParIO, Event]
      runUntil(sentLive.size + 1, live, dir, EffectReplayPolicy.FailFast)(
        onTouch(ref)(handler(call(live, ends = false))),
        storing(live),
        onStart(Touch ~> ref)
      )
      live.get(ref) shouldBe Seq(Running)
      live.get(ledger) shouldBe sentLive

      // Touched is sent once the application is live, so it comes after every send of the replay.
      val replay = new EventStore[ParIO, Event]
      runUntil(sentAtReplay.size + 2, replay, dir, EffectReplayPolicy.Execute)(
        onTouch(ref)(handler(call(replay, ends = true))),
        storing(replay),
        onStart(Touched ~> ledger)
      )
      replay.get(ref) shouldBe Seq(Running)
      replay.get(ledger) shouldBe sentAtReplay :+ Touched

      // The outcome is recorded now, so nothing is missing.
      val again = new EventStore[ParIO, Event]
      runUntil(1, again, dir, EffectReplayPolicy.FailFast)(
        onTouch(ref)(handler(call(again, ends = true))),
        storing(again),
        onStart(Touched ~> ledger)
      )
      again.get(ref) shouldBe empty
      again.get(ledger) shouldBe Seq(Touched)
    }
  }

  test("under Execute a step added to the handler runs in the last recorded delivery, and stops recovery before it") {
    val ref = ProcessRef[Event]("effects-later-deliveries")

    // Records `deliveries` deliveries of one step each.
    def recorded(deliveries: Int): Path =
      val dir    = Files.createTempDirectory("effect-journal-intg")
      val events = new EventStore[ParIO, Event]
      runUntil(deliveries, events, dir, EffectReplayPolicy.FailFast)(
        onTouch(ref)(suspend(ct.unit) ++ eval(events.add(ref, Touched))),
        onStart((1 to deliveries).map(_ => Touch ~> ref).reduce(_ ++ _))
      )
      readEffects(dir, ref) should have size deliveries
      dir

    // Starts again with a second step in the handler, whose outcome no delivery has.
    def restart(events: EventStore[ParIO, Event], dir: Path): Unit =
      runUntil(2, events, dir, EffectReplayPolicy.Execute)(
        onTouch(ref)(suspend(ct.unit) ++ suspend(ct.delay(events.add(ref, Running))) ++ eval(events.add(ref, Touched))),
        onStart(unit)
      )

    val one    = recorded(1)
    val events = new EventStore[ParIO, Event]
    restart(events, one)
    events.get(ref) shouldBe Seq(Running, Touched)
    val seq = readDeliveries(one).head.seq
    readEffects(one, ref).map(_.key) shouldBe Vector(suspendKey(seq, 1), suspendKey(seq, 2))

    val two        = recorded(2)
    val before     = readEffects(two, ref).map(_.key)
    val refused    = new EventStore[ParIO, Event]
    val error      = intercept[Throwable](restart(refused, two))
    val violations = relatedErrors(error).collect { case violation: RecoveryContractViolation => violation.getMessage }
    withClue(s"expected a RecoveryContractViolation about later deliveries somewhere in: $error\n") {
      violations.exists(_.contains("later deliveries are recorded")) shouldBe true
    }
    refused.get(ref) shouldBe empty
    readEffects(two, ref).map(_.key) shouldBe before
  }

  test("a suspend that cancels itself is recorded, and ends the handler at replay too") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-cancel-self")
    val live   = new EventStore[ParIO, Event]
    val driver = onStart(CancelSelf ~> ref ++ Touch ~> ref)

    unsafeRun(live.await(1, createApp(ct.pure(Seq(new Recorded(ref, live), driver)), config0 = journalOn(dir)).run))
    live.get(ref) shouldBe Seq(Touched)
    readEffects(dir, ref).head.outcome shouldBe EffectOutcome.Cancelled()

    val replay = new EventStore[ParIO, Event]
    unsafeRun(
      replay.await(1, createApp(ct.pure(Seq(new Recorded(ref, replay), onStart(unit))), config0 = journalOn(dir)).run)
    )
    replay.get(ref) shouldBe Seq(Touched)
  }

  test("a suspend of Unit is recorded, with no bytes for its value") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-unit")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(Touch ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Touched)
    val records = readEffects(dir, ref)
    val seq     = deliverySeqOf(records)
    records match
      case Vector(EffectEntry(key, EffectOutcome.Success(bytes))) =>
        key shouldBe suspendKey(seq, 1)
        bytes shouldBe empty
      case other => fail(s"expected one recorded success, got $other")
  }

  test("a fork records its value at its own key once, and a cancel after it ended records nothing") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fork-value")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(ForkValue ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Joined("Succeeded(7) Succeeded(7)"))
    val records = readEffects(dir, ref)
    val seq     = deliverySeqOf(records)
    records.map(_.key) shouldBe Vector(forkLeafKey(seq, 1, 1), forkKey(seq, 1))
    records.map(valueOf) shouldBe Vector(7, 7)
  }

  test("a failed fork records its failure at its own key, and join returns the recorded exception") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fork-failure")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(ForkFailure ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Joined("Failed(RecordedEffectException(java.io.IOException: disk full))"))
    val records = readEffects(dir, ref)
    val seq     = deliverySeqOf(records)
    records match
      case Vector(
            EffectEntry(leaf, EffectOutcome.Failure(leafData)),
            EffectEntry(fork, EffectOutcome.Failure(forkData))
          ) =>
        leaf shouldBe forkLeafKey(seq, 1, 1)
        fork shouldBe forkKey(seq, 1)
        leafData.exceptionType shouldBe "java.io.IOException"
        forkData.exceptionType shouldBe "java.io.IOException"
        forkData.message shouldBe Some("disk full")
      case other => fail(s"expected the failed leaf and the failed fork, got $other")
  }

  test("a fork that fails outside a suspend is recorded, and join returns the recorded exception") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fork-throw")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(ForkThrow ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Joined("Failed(RecordedEffectException(java.io.IOException: disk full))"))
    val records = readEffects(dir, ref)
    records.map(_.key) shouldBe Vector(forkKey(deliverySeqOf(records), 1))
  }

  test("a fork cancelled at once has one record, the outcome join returned, wherever the cancel landed") {
    val count  = 100
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fork-cancel-now")
    val events = new EventStore[ParIO, Event]
    val driver = onStart((1 to count).map(n => ForkCancelNow(n) ~> ref).reduce(_ ++ _))

    unsafeRun(
      events.await(count, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run)
    )

    // The cancel lands before the body starts, while it runs, or after it ended.
    val records = readEffects(dir, ref)
    records.map(_.key) shouldBe readDeliveries(dir).map(delivery => forkKey(delivery.seq, 1))
    val recorded = records.map { record =>
      record.outcome match
        case EffectOutcome.Cancelled() => Joined("Canceled()")
        case _                         => Joined(s"Succeeded(${valueOf(record)})")
    }
    events.get(ref) shouldBe recorded
  }

  test("a fork whose value has no codec fails the application with a recovery contract violation") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-unencodable-fork")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(UnencodableFork ~> ref)

    val error = intercept[Throwable] {
      unsafeRun(
        events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run)
      )
    }

    withClue(s"expected a RecoveryContractViolation somewhere in: $error\n") {
      relatedErrors(error).exists(_.isInstanceOf[RecoveryContractViolation]) shouldBe true
    }
    Files.exists(logDirectory(dir, ref)) shouldBe false
  }

  test("a cancelled fork records Cancelled at its own key, wherever the cancel landed") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fork-cancel")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(ForkCancel ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Joined("Canceled()"))
    val records = readEffects(dir, ref)
    val seq     = deliverySeqOf(records)
    records.last shouldBe EffectEntry(forkKey(seq, 1), EffectOutcome.Cancelled())
    // The cancel lands either before the body starts, or in its first leaf, which then records it too.
    records.init.foreach(_ shouldBe EffectEntry(forkLeafKey(seq, 1, 1), EffectOutcome.Cancelled()))
  }

  test("a fork the handler does not join records its end, and its records come before the next delivery's") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-slow-fork")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(SlowFork ~> ref ++ Touch ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Touched)
    readEffects(dir, ref) match
      case Vector(EffectEntry(first, _), EffectEntry(second, _), end, EffectEntry(touch, _)) =>
        first shouldBe forkLeafKey(first.deliverySeq, 1, 1)
        second shouldBe forkLeafKey(first.deliverySeq, 1, 2)
        end.key shouldBe forkKey(first.deliverySeq, 1)
        valueOf(end) shouldBe 1
        touch shouldBe suspendKey(touch.deliverySeq, 1)
        touch.deliverySeq should be > first.deliverySeq
      case other => fail(s"expected the fork's two leaves and its end, then the next delivery's suspend, got $other")
  }

  test("a background job records nothing") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-background")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(BackgroundSuspend ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Touched)
    Files.exists(logDirectory(dir, ref)) shouldBe false
  }

  test("the outcomes of suspend are recorded under the seq of their delivery, numbered in the order they ran") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-twice")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(Twice(1) ~> ref ++ Twice(2) ~> ref)

    unsafeRun(events.await(2, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Result(2), Result(4))
    val seqs    = readDeliveries(dir).map(_.seq)
    val records = readEffects(dir, ref)
    seqs.size shouldBe 2
    records.map(_.key) shouldBe seqs.flatMap(seq => Vector(suspendKey(seq, 1), suspendKey(seq, 2)))
    records.map(valueOf) shouldBe Vector(1, 2, 2, 4)
  }

  test("a failed suspend is recorded as its failure, and the handler sees the recorded exception") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-fail")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(Fail("disk full") ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Caught("RecordedEffectException(java.io.IOException: disk full)"))
    val seq = readDeliveries(dir).map(_.seq).head
    readEffects(dir, ref) match
      case Vector(EffectEntry(key, EffectOutcome.Failure(data))) =>
        key shouldBe suspendKey(seq, 1)
        data.exceptionType shouldBe "java.io.IOException"
        data.message shouldBe Some("disk full")
        data.stackTrace should not be empty
      case other => fail(s"expected one recorded failure, got $other")
  }

  test("a suspend whose value has no codec fails the application with a recovery contract violation") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-unencodable")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(Unencodable ~> ref)

    val error = intercept[Throwable] {
      unsafeRun(
        events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run)
      )
    }

    withClue(s"expected a RecoveryContractViolation somewhere in: $error\n") {
      relatedErrors(error).exists(_.isInstanceOf[RecoveryContractViolation]) shouldBe true
    }
    Files.exists(logDirectory(dir, ref)) shouldBe false
  }

object EffectJournalIntgSpec:

  sealed trait Command                   extends Event
  final case class Twice(n: Int)         extends Command
  final case class Fail(message: String) extends Command
  case object Unencodable                extends Command
  case object Touch                      extends Command
  case object ForkValue                  extends Command
  case object ForkFailure                extends Command
  case object ForkCancel                 extends Command
  case object ForkThrow                  extends Command
  final case class ForkCancelNow(n: Int) extends Command
  case object FailUncaught               extends Command
  case object Undecodable                extends Command
  case object RaceUnencodable            extends Command
  case object RaceTimeout                extends Command
  case object StopInSuspend              extends Command
  case object StopInFork                 extends Command
  case object StopInJoinedFork           extends Command
  case object StopInRace                 extends Command
  case object CancelSelf                 extends Command
  case object UnencodableFork            extends Command
  case object SlowFork                   extends Command
  case object BackgroundSuspend          extends Command

  final case class Result(n: Int)          extends Event
  final case class Caught(error: String)   extends Event
  case object Touched                      extends Event
  case object Running                      extends Event
  final case class Joined(outcome: String) extends Event
  final case class Raced(outcome: String)  extends Event

  given Codec[Command] with
    def encode(command: Command): Try[Array[Byte]] = Try {
      command match
        case Twice(n)          => ByteBuffer.allocate(5).put(1.toByte).putInt(n).array()
        case Fail(message)     => Array(2.toByte) ++ message.getBytes(UTF_8)
        case Unencodable       => Array(3.toByte)
        case Touch             => Array(4.toByte)
        case ForkValue         => Array(5.toByte)
        case ForkFailure       => Array(6.toByte)
        case ForkCancel        => Array(7.toByte)
        case UnencodableFork   => Array(8.toByte)
        case SlowFork          => Array(9.toByte)
        case BackgroundSuspend => Array(10.toByte)
        case ForkThrow         => Array(11.toByte)
        case ForkCancelNow(n)  => ByteBuffer.allocate(5).put(12.toByte).putInt(n).array()
        case FailUncaught      => Array(13.toByte)
        case Undecodable       => Array(14.toByte)
        case RaceUnencodable   => Array(15.toByte)
        case RaceTimeout       => Array(16.toByte)
        case StopInSuspend     => Array(17.toByte)
        case StopInFork        => Array(18.toByte)
        case StopInJoinedFork  => Array(19.toByte)
        case StopInRace        => Array(20.toByte)
        case CancelSelf        => Array(21.toByte)
    }
    def decode(buffer: ByteBuffer): Try[Command] = Try {
      buffer.get() match
        case 1 => Twice(buffer.getInt())
        case 2 =>
          val bytes = new Array[Byte](buffer.remaining())
          buffer.get(bytes)
          Fail(new String(bytes, UTF_8))
        case 3     => Unencodable
        case 4     => Touch
        case 5     => ForkValue
        case 6     => ForkFailure
        case 7     => ForkCancel
        case 8     => UnencodableFork
        case 9     => SlowFork
        case 10    => BackgroundSuspend
        case 11    => ForkThrow
        case 12    => ForkCancelNow(buffer.getInt())
        case 13    => FailUncaught
        case 14    => Undecodable
        case 15    => RaceUnencodable
        case 16    => RaceTimeout
        case 17    => StopInSuspend
        case 18    => StopInFork
        case 19    => StopInJoinedFork
        case 20    => StopInRace
        case 21    => CancelSelf
        case other => throw new IllegalArgumentException(s"unknown command tag $other")
    }

  // Writes a value that it cannot read back.
  private val BrokenCodec: Codec[String] = new Codec[String]:
    def encode(value: String): Try[Array[Byte]] = Try(value.getBytes(UTF_8))
    def decode(buffer: ByteBuffer): Try[String] = Try(throw new IOException("cannot decode"))

  private def journalOn(dir: Path): ParConfig =
    ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        writeMode = Recorder.WriteMode.WriteAhead
      )
    )

  private def suspendKey(seq: Long, id: Int): EffectKey =
    EffectKey(seq, List(PathSegment(id, PathSegment.Kind.Suspend)))

  /** The delivery `seq` of records that all belong to one delivery, taken from the records themselves. */
  private def deliverySeqOf(records: Vector[EffectEntry]): Long =
    val seqs = records.map(_.key.deliverySeq).distinct
    assert(seqs.size == 1, s"expected the records of one delivery, got $records")
    seqs.head

  private def forkKey(seq: Long, fork: Int): EffectKey =
    EffectKey(seq, List(PathSegment(fork, PathSegment.Kind.Fork)))

  private def forkLeafKey(seq: Long, fork: Int, leaf: Int): EffectKey =
    EffectKey(seq, List(PathSegment(fork, PathSegment.Kind.Fork), PathSegment(leaf, PathSegment.Kind.Suspend)))

  private def valueOf(record: EffectEntry): Int =
    record.outcome match
      case EffectOutcome.Success(bytes) => summon[Codec[Int]].decode(bytes).get
      case other                        => throw new AssertionError(s"expected a success, got $other")

  private def logDirectory(dir: Path, process: ProcessRef.Unknown): Path =
    dir.resolve("effects").resolve(FileUtils.processId(process.value))

  /** The stored events, read once the application has stopped. */
  private def readDeliveries(dir: Path): Vector[JournalEntry.Stored] =
    val store = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))
    store.open().unsafeRunSync()
    try store.read(0L).unsafeRunSync().collect { case stored: JournalEntry.Stored => stored }
    finally store.close().unsafeRunSync()

  /** The records in the effect log of `process`, read once the application has stopped. */
  private def readEffects(dir: Path, process: ProcessRef.Unknown): Vector[EffectEntry] =
    val log = new EffectLog(
      process.value,
      Log.Config(logDirectory(dir, process), JournalStoreLocal.DefaultMaxSegmentBytes, sealOnStart = false)
    )
    log.init()
    try
      val sealedEntries = log.readFooters().flatMap((path, _) => log.readSegment(path).get.entries)
      (sealedEntries ++ log.readActive()).toVector
    finally log.close()
