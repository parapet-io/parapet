package io.parapet.tests.intg.pario

import io.parapet.Event.Start
import io.parapet.{Codec, ParConfig, ParIOApp, Process, Replayable}
import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.journal.{JournalConfig, JournalEntry, JournalStore, JournalStoreLocal, Recorder}
import io.parapet.snapshot.{Snapshot, Snapshotable}
import io.parapet.testutils.EventStore
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit, TimeoutException}
import scala.util.Try
import io.parapet.tests.intg.pario.JournalRecordingIntgSpec.given

class JournalRecordingIntgSpec extends AnyFunSuite with BasicParIOSpec:

  import JournalRecordingIntgSpec.*
  import dsl.*

  test("business deliveries to a recoverable process are recorded to the journal, in seq order") {
    val dir        = Files.createTempDirectory("journal-intg")
    val counterRef = ProcessRef[Event]("jrnl-counter")
    val store      = new EventStore[ParIO, Event]

    val config = ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        writeMode = Recorder.WriteMode.WriteAhead
      )
    )
    val counter = new Counter(counterRef, store)
    val driver  = onStart(((1 to 3).map(i => Add(i) ~> counterRef) :+ (Probe ~> counterRef)).reduce(_ ++ _))

    unsafeRun(store.await(4, createApp(ct.pure(Seq(counter, driver)), config0 = config).run))
    counter.count shouldBe 6L

    val entries = readJournal(dir)

    val stored = storedIn(entries)
    stored.map(e => CounterCodec.decode(e.event).get) shouldBe
      Vector(Add(1), Add(2), Add(3), Probe)
    stored.map(_.receiver).distinct shouldBe Vector(counterRef) // driver is not recoverable; Start is not journalled
    entries.map(_.seq) shouldBe entries.map(_.seq).sorted       // ascending
  }

  test("write-ahead mode makes the delivery durable before invoking its handler") {
    val dir          = Files.createTempDirectory("journal-write-ahead")
    val counterRef   = ProcessRef[Event]("write-ahead-counter")
    val events       = new EventStore[ParIO, Event]
    val durableStore = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))
    val gatedStore   = new GatedJournalStore(durableStore)
    val counter      = new Counter(counterRef, events)
    val driver       = onStart(Add(1) ~> counterRef)
    val appConfig    = ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 64,
        writeMode = Recorder.WriteMode.WriteAhead
      )
    )
    val app = new ParIOApp:
      override val config: ParConfig                                             = appConfig
      override def processes(args: Array[String]): ParIO[Seq[Process[ParIO, ?]]] =
        ParIO.pure(Seq(counter, driver))
      override def journalStorage: JournalStore[ParIO] = gatedStore

    val outcome = new AtomicReference[Try[Unit]]()
    val thread  = new Thread(
      () => outcome.set(Try(app.unsafeRun(events.await(1, app.run)))),
      "write-ahead-runtime"
    )

    try
      thread.start()
      gatedStore.awaitAppend()

      counter.count shouldBe 0L
      durableStore.read(0L).unsafeRunSync() shouldBe empty

      gatedStore.release()
      thread.join(TimeUnit.SECONDS.toMillis(10L))
      thread.isAlive shouldBe false
      Option(outcome.get()).getOrElse(fail("runtime terminated without reporting an outcome")).get

      counter.count shouldBe 1L
      // The runtime closed the store when it stopped.
      storedIn(readJournal(dir)).map(_.seq) shouldBe Vector(1L)
    finally
      gatedStore.release()
      if thread.isAlive then thread.interrupt()
      thread.join(1000L)
  }

  test("a restart continues the delivery seq past the journal instead of overwriting recorded history") {
    val dir        = Files.createTempDirectory("journal-restart")
    val counterRef = ProcessRef[Event]("jrnl-counter")
    // Journal only, no snapshots: nothing but the journal seed can stop the seq from restarting at 1 on the second boot.
    val config = ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        writeMode = Recorder.WriteMode.WriteAhead
      )
    )

    def runOnce(): Unit =
      val store   = new EventStore[ParIO, Event]
      val counter = new Counter(counterRef, store)
      val driver  = onStart(((1 to 3).map(i => Add(i) ~> counterRef) :+ (Probe ~> counterRef)).reduce(_ ++ _))
      unsafeRun(store.await(4, createApp(ct.pure(Seq(counter, driver)), config0 = config).run))

    runOnce() // stores four events
    runOnce() // must continue after the entries of the first run, not reuse their seqs and overwrite the segments

    val entries = readJournal(dir)
    entries.map(_.seq) shouldBe (1L to entries.size.toLong).toVector
    val stored = storedIn(entries)
    stored.size shouldBe 8
    stored.map(_.id).distinct.size shouldBe 8 // envelope ids continue across the restart, so none collide
  }

object JournalRecordingIntgSpec:

  final private class GatedJournalStore(delegate: JournalStore[ParIO]) extends JournalStore[ParIO]:
    private val appendEntered = new CountDownLatch(1)
    private val allowAppend   = new CountDownLatch(1)

    def awaitAppend(): Unit =
      if !appendEntered.await(10L, TimeUnit.SECONDS) then throw new TimeoutException("journal append did not start")

    def release(): Unit = allowAppend.countDown()

    override def open(): ParIO[Unit] = delegate.open()

    override def append(entries: Vector[JournalEntry]): ParIO[Unit] =
      ParIO
        .blocking {
          appendEntered.countDown()
          if !allowAppend.await(10L, TimeUnit.SECONDS) then
            throw new TimeoutException("journal append was not released")
        }
        .flatMap(_ => delegate.append(entries))

    override def read(afterSeq: Long): ParIO[Vector[JournalEntry]] = delegate.read(afterSeq)

    override def maxSeq: ParIO[Option[Long]] = delegate.maxSeq

    override def maxEnvelopeId: ParIO[Option[Long]] = delegate.maxEnvelopeId

    override def truncate(upToSeq: Long): ParIO[Unit] = delegate.truncate(upToSeq)

    override def close(): ParIO[Unit] = delegate.close()

  /** Reads the whole journal in `dir` with a store of its own, which no running app may share the directory with. */
  private def readJournal(dir: Path): Vector[JournalEntry] =
    val store = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))
    store.open().unsafeRunSync()
    try store.read(0L).unsafeRunSync()
    finally store.close().unsafeRunSync()

  /** The events in `entries`, without the other records. */
  private def storedIn(entries: Vector[JournalEntry]): Vector[JournalEntry.Stored] =
    entries.collect { case stored: JournalEntry.Stored => stored }

  sealed trait CounterCommand         extends Event
  final case class Add(n: Int)        extends CounterCommand
  case object Probe                   extends CounterCommand
  final case class Acked(count: Long) extends Event

  given CounterCodec: Codec[CounterCommand] with
    def encode(event: CounterCommand): Try[Array[Byte]] = Try {
      event match
        case Add(n) => ByteBuffer.allocate(5).put(1.toByte).putInt(n).array()
        case Probe  => Array(2.toByte)
    }

    def decode(buffer: ByteBuffer): Try[CounterCommand] = Try {
      buffer.get() match
        case 1     => Add(buffer.getInt())
        case 2     => Probe
        case other => throw new IllegalArgumentException(s"unknown counter command tag $other")
    }

  private def encodeCount(count: Long): Array[Byte] = ByteBuffer.allocate(8).putLong(count).array()
  private def decodeCount(bytes: Array[Byte]): Long = ByteBuffer.wrap(bytes).getLong

  /** A recoverable counter: snapshots its running count. */
  final class Counter(override val ref: ProcessRef[Event], store: EventStore[ParIO, Event])
      extends Process[ParIO, CounterCommand]
      with Replayable
      with Snapshotable:

    import dsl.*

    @volatile var count: Long = 0

    def serialize(): Array[Byte]          = encodeCount(count)
    def restore(snapshot: Snapshot): Unit = count = decodeCount(snapshot.data)

    def handle: Receive =
      case Start  => unit
      case Add(n) => eval { count += n; store.add(ref, Acked(count)) }
      case Probe  => eval(store.add(ref, Acked(count)))
