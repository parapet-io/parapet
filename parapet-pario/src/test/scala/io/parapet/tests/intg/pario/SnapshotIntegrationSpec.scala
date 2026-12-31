package io.parapet.tests.intg.pario

import io.parapet.Event.{Restored, Start}
import io.parapet.{ParConfig, Process}
import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.snapshot.{Snapshot, SnapshotConfig, SnapshotStorageLocal, Snapshotable}
import io.parapet.testutils.EventStore
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
import scala.concurrent.duration.DurationInt

/** End-to-end: with snapshotting enabled, the scheduler snapshots a [[Snapshotable]] process to disk as it consumes
  * deliveries. Runs on the real ParIO runtime (the background snapshot writer needs a real fiber).
  */
class SnapshotIntegrationSpec extends AnyFunSuite with BasicParIOSpec:

  import SnapshotIntegrationSpec.*
  import dsl.*

  test("a Snapshotable process is snapshotted to disk while it runs") {
    val dir        = Files.createTempDirectory("snapshot-intg")
    val counterRef = ProcessRef[Event]("snap-counter")
    val store      = new EventStore[ParIO, Event]

    val config = ParConfig.default.copy(
      // snapshot after every delivery so the final snapshot deterministically reflects the last event
      snapshot = SnapshotConfig(enabled = true, dataDir = dir.toString, maxEventsPerSnapshot = 1)
    )

    val counter = new Counter(counterRef, store)
    val driver  = onStart(((1 to 5).map(i => Add(i) ~> counterRef) :+ (Probe ~> counterRef)).reduce(_ ++ _))

    // await 6 acks (5 Adds + Probe); store.await cancels + joins the app fiber, which flushes the snapshot writer
    // in the scheduler's shutdown finalizer
    unsafeRun(store.await(6, createApp(ct.pure(Seq(counter, driver)), config0 = config).run))

    counter.count shouldBe 15L

    // the state was snapshotted to disk: the latest snapshot holds the final count
    val storage = new SnapshotStorageLocal[ParIO](SnapshotStorageLocal.Config(dir))
    val latest  = storage.latest(counterRef).unsafeRunSync().getOrElse(fail("no snapshot was written"))
    decodeCount(latest.data) shouldBe 15L
    latest.metadata.processRef shouldBe counterRef
  }

  test("a restarted app restores the process, delivers Restored then Start, and continues the snapshot ids") {
    val dir        = Files.createTempDirectory("snapshot-restart")
    val counterRef = ProcessRef[Event]("snap-restart-counter")
    val config     = ParConfig.default.copy(
      snapshot = SnapshotConfig(enabled = true, dataDir = dir.toString, maxEventsPerSnapshot = 1)
    )
    val storage = new SnapshotStorageLocal[ParIO](SnapshotStorageLocal.Config(dir))

    // --- run 1: build state and snapshot it ---
    val store1  = new EventStore[ParIO, Event]
    val driver1 = onStart(((1 to 5).map(i => Add(i) ~> counterRef) :+ (Probe ~> counterRef)).reduce(_ ++ _))
    unsafeRun(store1.await(6, createApp(ct.pure(Seq(new Counter(counterRef, store1), driver1)), config0 = config).run))
    val run1Id = storage.latest(counterRef).unsafeRunSync().getOrElse(fail("no snapshot")).metadata.id

    // --- run 2: restart over the same data dir ---
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new Counter(counterRef, store2, recordStart = true) // fresh instance, count starts at 0
    val driver2  = onStart(Probe ~> counterRef)
    unsafeRun(store2.await(3, createApp(ct.pure(Seq(counter2, driver2)), config0 = config).run))

    counter2.count shouldBe 15L // state came back from disk
    store2.get(counterRef) shouldBe Seq(RestoredWith(15L), StartedWith(15L), Acked(15L))

    // Without a journal a snapshot covers no journal entries, so its seq stays 0; the ids order the snapshots.
    val run2Id = storage.latest(counterRef).unsafeRunSync().getOrElse(fail("no snapshot")).metadata.id
    run2Id should be > run1Id // ids continued past the previous run
  }

  test("a process that gets events slowly is snapshotted once per interval, and not after each event") {
    val dir        = Files.createTempDirectory("snapshot-interval")
    val counterRef = ProcessRef[Event]("snap-interval-counter")
    val store      = new EventStore[ParIO, Event]
    val config     = ParConfig.default.copy(
      snapshot = SnapshotConfig(enabled = true, dataDir = dir.toString, maxSnapshotIntervalMillis = 500)
    )

    // The counter gets no event after the last Add, so only the timer can take the snapshot.
    val driver = onStart(
      (1 to 5).map(i => Add(i) ~> counterRef ++ delay(20.millis)).reduce(_ ++ _) ++
        delay(1.second) ++ eval(store.add(counterRef, Probe))
    )
    unsafeRun(store.await(6, createApp(ct.pure(Seq(new Counter(counterRef, store), driver)), config0 = config).run))

    snapshots(dir, counterRef) shouldBe Seq(15L)
  }

  test("maxEventsPerSnapshot counts for a process whose handlers fork") {
    val dir        = Files.createTempDirectory("snapshot-forks")
    val counterRef = ProcessRef[Event]("snap-fork-counter")
    val store      = new EventStore[ParIO, Event]
    val config     = ParConfig.default.copy(
      snapshot =
        SnapshotConfig(enabled = true, dataDir = dir.toString, maxEventsPerSnapshot = 10, maxSnapshotIntervalMillis = 0)
    )

    val counter = new Counter(counterRef, store, forks = true)
    val driver  = onStart((1 to 100).map(_ => Add(1) ~> counterRef).reduce(_ ++ _))
    unsafeRun(store.await(100, createApp(ct.pure(Seq(counter, driver)), config0 = config).run))

    // Start is the first of the 101 events.
    snapshots(dir, counterRef) shouldBe (9L to 99L by 10L)
  }

  /** The counts in all snapshots of `ref`, the oldest first. */
  private def snapshots(dir: Path, ref: ProcessRef[Event]): Seq[Long] =
    val storage = new SnapshotStorageLocal[ParIO](SnapshotStorageLocal.Config(dir))
    val latest  = storage.latest(ref).unsafeRunSync().fold(0L)(_.metadata.id)
    (1L to latest).map(id =>
      decodeCount(storage.read(ref, id).unsafeRunSync().getOrElse(fail(s"no snapshot $id")).data)
    )

object SnapshotIntegrationSpec:

  final case class Add(n: Int)               extends Event
  case object Probe                          extends Event
  final case class Acked(count: Long)        extends Event
  final case class RestoredWith(count: Long) extends Event
  final case class StartedWith(count: Long)  extends Event

  private def encodeCount(count: Long): Array[Byte] = ByteBuffer.allocate(8).putLong(count).array()
  private def decodeCount(bytes: Array[Byte]): Long = ByteBuffer.wrap(bytes).getLong

  /** A counting process that opts into snapshotting; its serialized state is just the running count. */
  final class Counter(
      override val ref: ProcessRef[Event],
      store: EventStore[ParIO, Event],
      recordStart: Boolean = false,
      forks: Boolean = false
  ) extends Process[ParIO, Event]
      with Snapshotable:

    import dsl.*

    @volatile var count: Long = 0

    def serialize(): Array[Byte]          = encodeCount(count)
    def restore(snapshot: Snapshot): Unit = count = decodeCount(snapshot.data)

    def handle: Receive =
      case Start    => if recordStart then eval(store.add(ref, StartedWith(count))) else unit
      case Restored => eval(store.add(ref, RestoredWith(count)))
      case Add(n)   =>
        eval { count += n; store.add(ref, Acked(count)) } ++ (if forks then fork(delay(1.millis)).void else unit)
      case Probe => eval(store.add(ref, Acked(count)))
