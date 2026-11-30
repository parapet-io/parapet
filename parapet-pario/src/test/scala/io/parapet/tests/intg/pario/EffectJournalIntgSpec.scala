package io.parapet.tests.intg.pario

import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.exceptions.RecoveryContractViolation
import io.parapet.journal.effect.{EffectEntry, EffectKey, EffectLog, EffectOutcome, PathSegment}
import io.parapet.journal.log.Log
import io.parapet.journal.{FileUtils, JournalConfig, JournalEntry, JournalStoreLocal, Recorder}
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.tests.intg.RecoveryContractSpec.relatedErrors
import io.parapet.tests.intg.pario.EffectJournalIntgSpec.given
import io.parapet.testutils.EventStore
import io.parapet.{Codec, Event, ParConfig, Process, ProcessRef, Replayable}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.io.IOException
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import scala.concurrent.duration.*
import scala.util.Try

/** The effect journal in a running application: what a replayable process's `suspend` records live. */
class EffectJournalIntgSpec extends AnyFunSuite with BasicParIOSpec:

  import EffectJournalIntgSpec.*
  import dsl.*

  /** A replayable process whose handlers run `suspend`. */
  final class Recorded(override val ref: ProcessRef[Event], events: EventStore[ParIO, Event])
      extends Process[ParIO, Command]
      with Replayable:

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
      case UnencodableFork =>
        fork(eval(new Object)).map(_ => ())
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

  test("a fork the handler does not join holds the next delivery, so its records come before that delivery's") {
    val dir    = Files.createTempDirectory("effect-journal-intg")
    val ref    = ProcessRef[Event]("effects-slow-fork")
    val events = new EventStore[ParIO, Event]
    val driver = onStart(SlowFork ~> ref ++ Touch ~> ref)

    unsafeRun(events.await(1, createApp(ct.pure(Seq(new Recorded(ref, events), driver)), config0 = journalOn(dir)).run))

    events.get(ref) shouldBe Seq(Touched)
    readEffects(dir, ref) match
      case Vector(EffectEntry(first, _), EffectEntry(second, _), EffectEntry(touch, _)) =>
        first shouldBe forkLeafKey(first.deliverySeq, 1, 1)
        second shouldBe forkLeafKey(first.deliverySeq, 1, 2)
        touch shouldBe suspendKey(touch.deliverySeq, 1)
        touch.deliverySeq should be > first.deliverySeq
      case other => fail(s"expected the fork's two leaves, then the next delivery's suspend, got $other")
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
  case object UnencodableFork            extends Command
  case object SlowFork                   extends Command
  case object BackgroundSuspend          extends Command

  final case class Result(n: Int)          extends Event
  final case class Caught(error: String)   extends Event
  case object Touched                      extends Event
  final case class Joined(outcome: String) extends Event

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
        case other => throw new IllegalArgumentException(s"unknown command tag $other")
    }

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

  /** The recorded deliveries, read once the application has stopped. */
  private def readDeliveries(dir: Path): Vector[JournalEntry] =
    val store = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))
    store.open().unsafeRunSync()
    try store.read(0L).unsafeRunSync()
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
