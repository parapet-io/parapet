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

  final case class Result(n: Int)        extends Event
  final case class Caught(error: String) extends Event

  given Codec[Command] with
    def encode(command: Command): Try[Array[Byte]] = Try {
      command match
        case Twice(n)      => ByteBuffer.allocate(5).put(1.toByte).putInt(n).array()
        case Fail(message) => Array(2.toByte) ++ message.getBytes(UTF_8)
        case Unencodable   => Array(3.toByte)
    }
    def decode(buffer: ByteBuffer): Try[Command] = Try {
      buffer.get() match
        case 1 => Twice(buffer.getInt())
        case 2 =>
          val bytes = new Array[Byte](buffer.remaining())
          buffer.get(bytes)
          Fail(new String(bytes, UTF_8))
        case 3     => Unencodable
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
