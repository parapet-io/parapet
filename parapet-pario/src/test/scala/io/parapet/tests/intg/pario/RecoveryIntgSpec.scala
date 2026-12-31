package io.parapet.tests.intg.pario

import io.parapet.Event.{Initialize, Restored, Start}
import io.parapet.{Codec, CodecAvailability, ParConfig, Process, Replayable}
import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.journal.{EffectReplayPolicy, JournalConfig, JournalEntry, JournalStoreLocal, Recorder}
import io.parapet.exceptions.RecoveryContractViolation
import io.parapet.snapshot.{Snapshot, SnapshotConfig, SnapshotManager, SnapshotStorageLocal, Snapshotable}
import io.parapet.testutils.EventStore
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

class RecoveryIntgSpec extends AnyFunSuite with BasicParIOSpec:

  import RecoveryIntgSpec.*
  import RecoveryIntgSpec.given
  import dsl.*

  test("a restart re-folds the recorded journal to reconstruct process state (no snapshot)") {
    val dir    = Files.createTempDirectory("recovery-intg")
    val ref    = ProcessRef[Event]("rec-counter")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    // Run 1: three Add deliveries are recorded to the journal.
    val store1   = new EventStore[ParIO, Event]
    val counter1 = new Counter(ref, store1)
    val driver1  = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(store1.await(3, createApp(ct.pure(Seq(counter1, driver1)), config0 = config).run))
    counter1.count shouldBe 6L

    // Run 2 (same data dir, fresh instance, no snapshot): boot re-folds the journal onto the counter before it goes
    // live, so its state is reconstructed from the record alone - the driver sends nothing.
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new Counter(ref, store2, recordInitialize = true, recordStart = true)
    val driver2  = onStart(unit)
    unsafeRun(store2.await(5, createApp(ct.pure(Seq(counter2, driver2)), config0 = config).run))
    counter2.count shouldBe 6L
    store2.get(ref) shouldBe Seq(InitializedWith(0L), Acked(1L), Acked(3L), Acked(6L), StartedWith(6L))
  }

  test("a registration marker recovers a child created by a replayed parent event") {
    val dir       = Files.createTempDirectory("recovery-child-intg")
    val parentRef = ProcessRef[Event]("rec-parent")
    val childRef  = ProcessRef[Event]("rec-child")
    val config    = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1)
    )

    val store1  = new EventStore[ParIO, Event]
    val parent1 = new Parent(parentRef, childRef, store1)
    val driver1 = onStart(Spawn ~> parentRef)
    unsafeRun(
      store1.await(
        1,
        createApp(ct.pure(Seq(parent1, driver1)), config0 = config).run
      )
    )

    val Vector(spawn: JournalEntry.Stored, registered: JournalEntry.ChildRegistered, add: JournalEntry.Stored) =
      readJournal(dir).filterNot(_.isInstanceOf[JournalEntry.Processed]): @unchecked
    spawn.receiver shouldBe parentRef
    registered shouldBe JournalEntry.ChildRegistered(registered.seq, parentRef, childRef, eventSeq = spawn.seq)
    add.receiver shouldBe childRef

    val store2  = new EventStore[ParIO, Event]
    val parent2 = new Parent(parentRef, childRef, store2, recordChildStart = true)
    val driver2 = onStart(unit)
    unsafeRun(
      store2.await(
        2,
        createApp(ct.pure(Seq(parent2, driver2)), config0 = config).run
      )
    )

    store2.get(childRef) shouldBe Seq(Acked(7L), StartedWith(7L))
  }

  test("recovery rejects a child delivery that appears before its registration marker") {
    val dir       = Files.createTempDirectory("recovery-missing-marker")
    val parentRef = ProcessRef[Event]("missing-marker-parent")
    val childRef  = ProcessRef[Event]("missing-marker-child")
    val config    = ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        maxSegmentBytes = RotateAfterEveryEntryBytes
      )
    )

    val store1 = new EventStore[ParIO, Event]
    unsafeRun(
      store1.await(
        1,
        createApp(
          ct.pure(Seq(new Parent(parentRef, childRef, store1), onStart(Spawn ~> parentRef))),
          config0 = config
        ).run
      )
    )

    val entries = readJournal(dir)
    val marker  = entries
      .find(_.isInstanceOf[JournalEntry.ChildRegistered])
      .getOrElse(fail("registration marker not recorded"))
    deleteSingleEntrySegment(dir, marker.seq)

    val error = intercept[IllegalStateException] {
      unsafeRun(
        createApp(
          ct.pure(Seq(new Parent(parentRef, childRef, new EventStore[ParIO, Event]), onStart(unit))),
          config0 = config
        ).run
      )
    }

    error.getMessage should include(s"process $childRef received entry")
    error.getMessage should include("before recovery")
  }

  test("recovery prepares a child whose registration marker was lost from the journal tail") {
    val dir       = Files.createTempDirectory("recovery-lost-marker-tail")
    val parentRef = ProcessRef[Event]("tail-parent")
    val childRef  = ProcessRef[Event]("tail-child")
    val config    = ParConfig.default.copy(
      journal = JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        maxSegmentBytes = RotateAfterEveryEntryBytes
      )
    )

    val store1 = new EventStore[ParIO, Event]
    unsafeRun(
      store1.await(
        1,
        createApp(
          ct.pure(Seq(new Parent(parentRef, childRef, store1), onStart(Spawn ~> parentRef))),
          config0 = config
        ).run
      )
    )

    val entries = readJournal(dir)
    val marker  = entries
      .find(_.isInstanceOf[JournalEntry.ChildRegistered])
      .getOrElse(fail("registration marker not recorded"))
    val childEntry = storedIn(entries).find(_.receiver == childRef).getOrElse(fail("child delivery not recorded"))
    deleteSingleEntrySegment(dir, marker.seq)
    deleteSingleEntrySegment(dir, childEntry.seq)

    val store2 = new EventStore[ParIO, Event]
    unsafeRun(
      store2.await(
        2,
        createApp(
          ct.pure(
            Seq(
              new Parent(
                parentRef,
                childRef,
                store2,
                recordChildStart = true,
                recordChildInitialize = true
              ),
              onStart(unit)
            )
          ),
          config0 = config
        ).run,
        timeout = 5.seconds
      )
    )

    store2.get(childRef) shouldBe Seq(InitializedWith(0L), StartedWith(0L))
  }

  test("an ordinary IO process is not replayed while its replayable child is recovered") {
    val dir         = Files.createTempDirectory("recovery-boundary")
    val boundaryRef = ProcessRef.root[Event]("storage")
    val childRef    = boundaryRef.child[Event]("state")
    val ioCalls     = new AtomicInteger(0)
    val config      = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1)
    )

    val store1 = new EventStore[ParIO, Event]
    unsafeRun(
      store1.await(
        1,
        createApp(
          ct.pure(
            Seq(
              new StorageBoundary(boundaryRef, childRef, store1, ioCalls, recreateChild = false),
              onStart(Store(9) ~> boundaryRef)
            )
          ),
          config0 = config
        ).run
      )
    )
    ioCalls.get() shouldBe 1

    val store2 = new EventStore[ParIO, Event]
    unsafeRun(
      store2.await(
        3,
        createApp(
          ct.pure(
            Seq(
              new StorageBoundary(boundaryRef, childRef, store2, ioCalls, recreateChild = true),
              onStart(unit)
            )
          ),
          config0 = config
        ).run
      )
    )

    ioCalls.get() shouldBe 1
    store2.get(childRef) shouldBe Seq(InitializedWith(0L), Acked(9L), StartedWith(9L))
  }

  test("a snapshot restores state and the journal tail is not re-folded on top of it") {
    val dir        = Files.createTempDirectory("recovery-snap-journal")
    val journalDir = dir.resolve("journal").toString
    val snapDir    = dir.resolve("snapshots").toString
    val ref        = ProcessRef[Event]("snap-journal-counter")
    val config     = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = journalDir, batchSize = 1),
      snapshot = SnapshotConfig(enabled = true, dataDir = snapDir, maxEventsPerSnapshot = 1)
    )

    // Run 1: three Adds are both journaled and (every delivery) snapshotted.
    val store1   = new EventStore[ParIO, Event]
    val counter1 = new SnapCounter(ref, store1)
    val driver1  = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(store1.await(3, createApp(ct.pure(Seq(counter1, driver1)), config0 = config).run))
    counter1.count shouldBe 6L

    // A snapshot covering at least the first delivery must exist, so recovery restores a non-empty prefix.
    val snapSeq = new SnapshotStorageLocal[ParIO](SnapshotStorageLocal.Config(Path.of(snapDir)))
      .latest(ref)
      .unsafeRunSync()
      .map(_.metadata.seq)
      .getOrElse(0L)
    snapSeq should be > 0L

    // Run 2: state comes back from the snapshot; entries at or below the snapshot boundary must NOT be re-folded.
    // `recordAcked = false` silences replay-time acks so the awaited event count is deterministic regardless of
    // exactly where the snapshot boundary landed.
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new SnapCounter(ref, store2, recordAcked = false, recordStart = true)
    unsafeRun(
      store2.await(1, createApp(ct.pure(Seq(counter2, onStart(unit))), config0 = config).run)
    )

    counter2.count shouldBe 6L                    // restored once - NOT re-folded to more than 6
    store2.get(ref) shouldBe Seq(StartedWith(6L)) // went live with the full, correct state
  }

  test("a snapshot taken after a restart covers the restored snapshot's entries") {
    val dir    = Files.createTempDirectory("recovery-restored-boundary")
    val ref    = ProcessRef[Event]("restored-boundary-counter")
    val config = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = dir.resolve("journal").toString, batchSize = 1),
      snapshot = SnapshotConfig(enabled = true, dataDir = dir.resolve("snapshots").toString, maxEventsPerSnapshot = 1)
    )

    // Run 1: three Adds, each snapshotted.
    val store1 = new EventStore[ParIO, Event]
    val driver = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(store1.await(3, createApp(ct.pure(Seq(new SnapCounter(ref, store1), driver)), config0 = config).run))

    // Runs 2 and 3 restore, and Start, which is not journaled, is snapshotted. That snapshot must still cover the
    // three Adds, or run 3 folds them again on top of the state that holds them.
    restartTwice(ref, config) shouldBe (6L, 6L)
  }

  test("a snapshot taken after a restart covers the entries replayed on top of the restored state") {
    val dir     = Files.createTempDirectory("recovery-replayed-boundary")
    val ref     = ProcessRef[Event]("replayed-boundary-counter")
    val journal = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = dir.resolve("journal").toString, batchSize = 1)
    )

    // Run 1: three Adds, journaled but not snapshotted.
    val store1 = new EventStore[ParIO, Event]
    val driver = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(store1.await(3, createApp(ct.pure(Seq(new SnapCounter(ref, store1), driver)), config0 = journal).run))

    // Runs 2 and 3 turn snapshots on. Run 2 has nothing to restore and replays the three Adds; its snapshot must
    // cover them, or run 3 folds them again on top of the state that holds them.
    val snapshots =
      SnapshotConfig(enabled = true, dataDir = dir.resolve("snapshots").toString, maxEventsPerSnapshot = 1)
    restartTwice(ref, journal.copy(snapshot = snapshots)) shouldBe (6L, 6L)
  }

  /** Restarts a counter twice over the data of an earlier run, and returns the count each restart went live with. */
  private def restartTwice(ref: ProcessRef[Event], config: ParConfig): (Long, Long) =
    def restart(): Long =
      val store   = new EventStore[ParIO, Event]
      val counter = new SnapCounter(ref, store, recordAcked = false, recordStart = true)
      unsafeRun(store.await(1, createApp(ct.pure(Seq(counter, onStart(unit))), config0 = config).run))
      counter.count
    (restart(), restart())

  test("replay does not append new entries to the journal") {
    val dir    = Files.createTempDirectory("recovery-no-append")
    val ref    = ProcessRef[Event]("no-append-counter")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    val store1  = new EventStore[ParIO, Event]
    val driver1 = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(
      store1.await(
        3,
        createApp(ct.pure(Seq(new Counter(ref, store1), driver1)), config0 = config).run
      )
    )
    val before = readJournal(dir).map(_.seq)

    // Run 2 recovers (replay re-folds the three Adds) then goes live; the driver sends nothing.
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new Counter(ref, store2, recordStart = true)
    unsafeRun(
      store2.await(4, createApp(ct.pure(Seq(counter2, onStart(unit))), config0 = config).run)
    )
    val after = readJournal(dir).map(_.seq)

    counter2.count shouldBe 6L
    after shouldBe before // replay recorded nothing new
  }

  test("a replayed delivery does not start its background job, and the job's handle does nothing") {
    val dir    = Files.createTempDirectory("recovery-background")
    val ref    = ProcessRef[Event]("rec-background")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    // Starts a job on each Add and cancels it at once; the job counts its runs.
    def starter(store: EventStore[ParIO, Event], runs: AtomicInteger): Process[ParIO, Add] =
      new Process[ParIO, Add] with Replayable:
        override val ref: ProcessRef[Event] = ProcessRef[Event]("rec-background")
        def handle: Receive                 =
          case Start  => eval(store.add(ref, StartedWith(0L)))
          case Add(n) =>
            for
              job <- background(eval(runs.incrementAndGet()).void)
              _   <- job.cancel
              _   <- eval(store.add(ref, Acked(n.toLong)))
            yield ()

    // Run 1: one Add delivery is recorded.
    val store1 = new EventStore[ParIO, Event]
    unsafeRun(
      store1.await(
        2,
        createApp(ct.pure(Seq(starter(store1, AtomicInteger()), onStart(Add(1) ~> ref))), config0 = config).run
      )
    )

    // Run 2: the Add is replayed; its handler runs again, but the job does not, and cancelling it is a no-op.
    val store2 = new EventStore[ParIO, Event]
    val runs2  = AtomicInteger()
    unsafeRun(store2.await(2, createApp(ct.pure(Seq(starter(store2, runs2), onStart(unit))), config0 = config).run))

    store2.get(ref) shouldBe Seq(Acked(1L), StartedWith(0L))
    runs2.get shouldBe 0
  }

  test("a replayed sender does not re-emit its downstream sends") {
    val dir      = Files.createTempDirectory("recovery-suppress")
    val relayRef = ProcessRef[Event]("relay")
    val childRef = ProcessRef[Event]("relay-child")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    // Run 1: driver -> relay: Emit(5); relay -> child: Add(5). Both deliveries are journaled.
    val store1  = new EventStore[ParIO, Event]
    val relay1  = new Relay(relayRef, childRef)
    val child1  = new Counter(childRef, store1)
    val driver1 = onStart(Emit(5) ~> relayRef)
    unsafeRun(
      store1.await(
        1,
        createApp(ct.pure(Seq(relay1, child1, driver1)), config0 = config).run
      )
    )

    // Run 2: replay drives Emit -> relay (which re-sends Add -> child, and that send must be suppressed) and the
    // recorded Add -> child. If the send were not suppressed the child would fold Add(5) twice.
    val store2 = new EventStore[ParIO, Event]
    val child2 = new Counter(childRef, store2, recordStart = true)
    unsafeRun(
      store2.await(
        2,
        createApp(
          ct.pure(Seq(new Relay(relayRef, childRef), child2, onStart(unit))),
          config0 = config
        ).run
      )
    )

    child2.count shouldBe 5L // folded once, not 10
    store2.get(childRef) shouldBe Seq(Acked(5L), StartedWith(5L))
  }

  test("recovery decodes journal entries written by an earlier codec version") {
    val dir    = Files.createTempDirectory("recovery-versioned")
    val ref    = ProcessRef[Event]("versioned-counter")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    // Run 1: recorded with the v1 codec.
    val store1  = new EventStore[ParIO, Event]
    val driver1 = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(
      store1.await(
        3,
        createApp(ct.pure(Seq(new Counter(ref, store1), driver1)), config0 = config).run
      )
    )
    val versions = storedIn(readJournal(dir))
      .filter(_.receiver == ref)
      .map(e => ByteBuffer.wrap(e.event).getInt())
      .distinct
    versions shouldBe Vector(1)

    // Run 2: the receiver now owns a v2 codec for the same event; its decode must read the v1 bytes.
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new Counter(ref, store2, recordStart = true)(using
      CodecAvailability.Available(AddCodecV2)
    )
    unsafeRun(
      store2.await(4, createApp(ct.pure(Seq(counter2, onStart(unit))), config0 = config).run)
    )

    counter2.count shouldBe 6L
  }

  test("each stored event holds the version of its receiver") {
    val dir       = Files.createTempDirectory("recovery-entry-version")
    val parentRef = ProcessRef[Event]("entry-version-parent")
    val childRef  = ProcessRef[Event]("entry-version-child")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    val store  = new EventStore[ParIO, Event]
    val parent = new Parent(parentRef, childRef, store, version = 3L)
    unsafeRun(store.await(1, createApp(ct.pure(Seq(parent, onStart(Spawn ~> parentRef))), config0 = config).run))

    // The parent's Spawn and the child's Add.
    storedIn(readJournal(dir)).map(entry => (entry.receiver, entry.processVersion)) shouldBe
      Vector((parentRef, 3L), (childRef, 1L))
  }

  test("recovery fails before the handler runs when a delivery was recorded at another version") {
    val dir    = Files.createTempDirectory("recovery-version-mismatch")
    val ref    = ProcessRef[Event]("version-mismatch-counter")
    val config = ParConfig.default.copy(journal = JournalConfig(enabled = true, dataDir = dir.toString, batchSize = 1))

    val store1 = new EventStore[ParIO, Event]
    val old    = new Counter(ref, store1, version = 2L)
    unsafeRun(store1.await(1, createApp(ct.pure(Seq(old, onStart(Add(1) ~> ref))), config0 = config).run))
    val Vector(recorded) = storedIn(readJournal(dir)): @unchecked

    // An upgrade and a rollback are both a mismatch.
    for version <- List(3L, 1L) do
      val store   = new EventStore[ParIO, Event]
      val counter = new Counter(ref, store, version = version)
      val error   = intercept[RecoveryContractViolation] {
        unsafeRun(store.await(1, createApp(ct.pure(Seq(counter, onStart(unit))), config0 = config).run))
      }
      error.process shouldBe ref
      error.reason shouldBe
        s"delivery ${recorded.seq} was recorded at version 2, but the process is at version $version"
      counter.count shouldBe 0L

    // The failed restarts left the journal as it was, so the version that recorded it still recovers.
    val store2  = new EventStore[ParIO, Event]
    val counter = new Counter(ref, store2, version = 2L)
    unsafeRun(store2.await(1, createApp(ct.pure(Seq(counter, onStart(unit))), config0 = config).run))
    counter.count shouldBe 1L
  }

  test("a process at a new version recovers from a snapshot that covers the deliveries of the old one") {
    val dir     = Files.createTempDirectory("recovery-version-snapshot")
    val ref     = ProcessRef[Event]("version-snapshot-counter")
    val journal = ParConfig.default.copy(
      journal = JournalConfig(enabled = true, dataDir = dir.resolve("journal").toString, batchSize = 1)
    )
    val snapshots = journal.copy(
      snapshot = SnapshotConfig(enabled = true, dataDir = dir.resolve("snapshots").toString, maxEventsPerSnapshot = 1)
    )

    // Run 1: three Adds at version 1, and then a snapshot that covers all of them.
    val store1   = new EventStore[ParIO, Event]
    val counter1 = new SnapCounter(ref, store1)
    val driver1  = onStart((1 to 3).map(i => Add(i) ~> ref).reduce(_ ++ _))
    unsafeRun(store1.await(3, createApp(ct.pure(Seq(counter1, driver1)), config0 = journal).run))
    val lastSeq = readJournal(dir.resolve("journal")).map(_.seq).max
    val manager = SnapshotManager[ParIO](
      new SnapshotStorageLocal[ParIO](SnapshotStorageLocal.Config(dir.resolve("snapshots")))
    ).unsafeRunSync()
    manager.create(ref, counter1.version, counter1, lastSeq).unsafeRunSync()
    manager.close.unsafeRunSync()

    // Run 2: version 2 restores the snapshot of version 1, and replays nothing.
    val store2   = new EventStore[ParIO, Event]
    val counter2 = new SnapCounter(ref, store2, recordStart = true, version = 2L)
    unsafeRun(store2.await(1, createApp(ct.pure(Seq(counter2, onStart(unit))), config0 = snapshots).run))
    store2.get(ref) shouldBe Seq(StartedWith(6L))
    counter2.restoredVersion shouldBe Some(1L)
  }

  private val callerRef = ProcessRef[Event]("rec-caller")
  private val ledgerRef = ProcessRef[Event]("rec-ledger")
  private val sentAll   = ProcessRef[Event]("rec-sent-all")

  private def writeAhead(dir: Path, policy: EffectReplayPolicy = EffectReplayPolicy.FailFast): ParConfig =
    ParConfig.default.copy(journal =
      JournalConfig(
        enabled = true,
        dataDir = dir.toString,
        batchSize = 1,
        writeMode = Recorder.WriteMode.WriteAhead,
        effectReplayPolicy = policy
      )
    )

  /** The seqs of the stored events, and the seqs of the events recorded as processed. */
  private def storedAndProcessed(dir: Path): (Vector[Long], Vector[Long]) =
    val entries = readJournal(dir)
    (storedIn(entries).map(_.seq), entries.collect { case processed: JournalEntry.Processed => processed.eventSeq })

  test("events that were still in the mailbox when the application stopped are handled after the restart, once") {
    val dir = Files.createTempDirectory("recovery-waiting")

    def run(count: Int, config: ParConfig, store: EventStore[ParIO, Event], call: Int => ParIO[Unit])(
        driver: Process[ParIO, ?]
    ): Unit =
      val processes = Seq(new Caller(callerRef, ledgerRef, call), new Ledger(ledgerRef, store), driver)
      unsafeRun(store.await(count, createApp(ct.pure(processes), config0 = config).run))

    // Run 1: the call for Add(1) does not return, so Add(2) and Add(3) stay in the mailbox.
    val store1 = new EventStore[ParIO, Event]
    val sends  = (1 to 3).map(i => Add(i) ~> callerRef).reduce(_ ++ _)
    run(2, writeAhead(dir), store1, n => ParIO.delay(store1.add(callerRef, Add(n))) >> ParIO.sleep(1.hour))(
      onStart(sends ++ eval(store1.add(sentAll, Add(0))))
    )
    store1.get(callerRef) shouldBe Seq(Add(1))
    val (stored, processed) = storedAndProcessed(dir)
    stored should have size 3
    processed shouldBe empty

    // Run 2: replay runs the interrupted call again, and the other two run live. All three results are sent.
    val store2 = new EventStore[ParIO, Event]
    run(6, writeAhead(dir, EffectReplayPolicy.Execute), store2, n => ParIO.delay(store2.add(callerRef, Add(n))))(
      onStart(unit)
    )
    store2.get(callerRef) shouldBe Seq(Add(1), Add(2), Add(3))
    store2.get(ledgerRef) shouldBe Seq(Acked(1L), Acked(2L), Acked(3L))
    storedAndProcessed(dir) shouldBe (stored, stored) // nothing is stored twice

    // Run 3: everything is recorded now, so nothing is called or sent again.
    val store3 = new EventStore[ParIO, Event]
    run(1, writeAhead(dir), store3, n => ParIO.delay(store3.add(callerRef, Add(n))))(
      onStart(Acked(0L) ~> ledgerRef)
    )
    store3.get(callerRef) shouldBe empty
    store3.get(ledgerRef) shouldBe Seq(Acked(0L))
  }

  test("an event the process does not handle is recorded as processed, and replay skips it") {
    val dir = Files.createTempDirectory("recovery-unmatched")

    def run(driver: Process[ParIO, ?]): Seq[Event] =
      val store     = new EventStore[ParIO, Event]
      val processes = Seq(new Caller(callerRef, ledgerRef, _ => ParIO.unit), new Ledger(ledgerRef, store), driver)
      unsafeRun(store.await(1, createApp(ct.pure(processes), config0 = writeAhead(dir)).run))
      store.get(ledgerRef)

    run(onStart(Add(0) ~> callerRef ++ Add(5) ~> callerRef)) shouldBe Seq(Acked(5L))
    val (stored, processed) = storedAndProcessed(dir)
    stored should have size 2
    processed.headOption shouldBe stored.headOption

    run(onStart(Add(6) ~> callerRef)) shouldBe Seq(Acked(6L))
  }

  test("a process whose events are stored accepts more events than its mailbox size") {
    val dir       = Files.createTempDirectory("recovery-full-mailbox")
    val count     = 50
    val store     = new EventStore[ParIO, Event]
    val processes = Seq(
      new Caller(callerRef, ledgerRef, _ => ParIO.sleep(1.milli), bufferSize = 1),
      new Ledger(ledgerRef, store),
      onStart((1 to count).map(i => Add(i) ~> callerRef).reduce(_ ++ _))
    )
    unsafeRun(store.await(count, createApp(ct.pure(processes), config0 = writeAhead(dir)).run))
    store.get(ledgerRef) shouldBe (1 to count).map(i => Acked(i.toLong))
  }

object RecoveryIntgSpec:

  /** With this limit every entry seals the one before it, so each sealed segment holds one entry. */
  private val RotateAfterEveryEntryBytes = 1L

  /** Reads the whole journal in `dir` with a store of its own, which no running app may share the directory with.
    * Opening it seals the segment the last run was writing.
    */
  private def readJournal(dir: Path): Vector[JournalEntry] =
    val store = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))
    store.open().unsafeRunSync()
    try store.read(0L).unsafeRunSync()
    finally store.close().unsafeRunSync()

  /** The events in `entries`, without the other records. */
  private def storedIn(entries: Vector[JournalEntry]): Vector[JournalEntry.Stored] =
    entries.collect { case stored: JournalEntry.Stored => stored }

  final case class Add(n: Int)                  extends Event
  final case class Acked(count: Long)           extends Event
  final case class InitializedWith(count: Long) extends Event
  final case class StartedWith(count: Long)     extends Event
  case object Spawn                             extends Event
  final case class Store(n: Int)                extends Event
  final case class RestoredWith(count: Long)    extends Event
  final case class Emit(n: Int)                 extends Event

  /** This application codec owns its version prefix; the journal treats it as opaque bytes. */
  object AddCodec extends Codec[Add]:
    private val raw                          = Codec.derived[Add]
    def encode(event: Add): Try[Array[Byte]] = raw.encode(event).map { bytes =>
      ByteBuffer.allocate(4 + bytes.length).putInt(1).put(bytes).array()
    }
    def decode(buffer: ByteBuffer): Try[Add] = Try {
      require(buffer.getInt() == 1, "unsupported Add version")
      raw.decode(buffer).get
    }

  object SpawnCodec extends Codec[Spawn.type]:
    def encode(event: Spawn.type): Try[Array[Byte]] = Success(Array.emptyByteArray)
    def decode(buffer: ByteBuffer): Try[Spawn.type] = Success(Spawn)

  /** Writes v2 and reads both versions without runtime schema/version dispatch. */
  object AddCodecV2 extends Codec[Add]:
    def encode(event: Add): Try[Array[Byte]] = Try {
      ByteBuffer.allocate(12).putInt(2).putLong(event.n.toLong).array()
    }
    def decode(buffer: ByteBuffer): Try[Add] = Try {
      buffer.getInt() match
        case 1     => Add(buffer.getInt())
        case 2     => Add(Math.toIntExact(buffer.getLong()))
        case other => throw new IllegalArgumentException(s"unsupported Add version $other")
    }

  private val EmitCodec = Codec.derived[Emit]

  given Codec[Add]        = AddCodec
  given Codec[Spawn.type] = SpawnCodec
  given Codec[Emit]       = EmitCodec

  final class StorageBoundary(
      override val ref: ProcessRef[Event],
      childRef: ProcessRef[Event],
      store: EventStore[ParIO, Event],
      ioCalls: AtomicInteger,
      recreateChild: Boolean
  ) extends Process[ParIO, Store]:

    import dsl.*

    def handle: Receive =
      case Initialize if recreateChild =>
        register(ref, new Counter(childRef, store, recordStart = true, recordInitialize = true))
      case Initialize => unit
      case Start      => unit
      case Store(n)   =>
        register(ref, new Counter(childRef, store)) ++
          suspend(ParIO.delay(ioCalls.incrementAndGet())).void ++
          (Add(n) ~> childRef)

  final class Parent(
      override val ref: ProcessRef[Event],
      childRef: ProcessRef[Event],
      store: EventStore[ParIO, Event],
      recordChildStart: Boolean = false,
      recordChildInitialize: Boolean = false,
      override val version: Long = 1L
  )(using CodecAvailability[Spawn.type])
      extends Process[ParIO, Spawn.type]
      with Replayable:

    import dsl.*

    def handle: Receive =
      case Start => unit
      case Spawn =>
        register(ref, new Counter(childRef, store, recordChildStart, recordChildInitialize)) ++ (Add(7) ~> childRef)

  /** A journaled counter: each `Add` folds into `count` and acks, so the recorded deliveries alone reconstruct it. */
  final class Counter(
      override val ref: ProcessRef[Event],
      store: EventStore[ParIO, Event],
      recordStart: Boolean = false,
      recordInitialize: Boolean = false,
      override val version: Long = 1L
  )(using CodecAvailability[Add])
      extends Process[ParIO, Add]
      with Replayable:

    import dsl.*

    @volatile var count: Long          = 0
    @volatile var initialized: Boolean = false

    def handle: Receive =
      case Initialize =>
        eval {
          initialized = true
          if recordInitialize then store.add(ref, InitializedWith(count))
        }
      case Start  => if recordStart then eval(store.add(ref, StartedWith(count))) else unit
      case Add(n) =>
        eval {
          require(initialized, "Add was delivered before Initialize")
          count += n
          store.add(ref, Acked(count))
        }

  /** A snapshotable counter: its state is a running count, so it can be restored from a snapshot instead of re-folded.
    */
  final class SnapCounter(
      override val ref: ProcessRef[Event],
      store: EventStore[ParIO, Event],
      recordAcked: Boolean = true,
      recordStart: Boolean = false,
      recordRestored: Boolean = false,
      override val version: Long = 1L
  )(using CodecAvailability[Add])
      extends Process[ParIO, Add]
      with Replayable
      with Snapshotable:

    import dsl.*

    @volatile var count: Long                   = 0
    @volatile var restoredVersion: Option[Long] = None

    def serialize(): Array[Byte]          = ByteBuffer.allocate(8).putLong(count).array()
    def restore(snapshot: Snapshot): Unit =
      restoredVersion = Some(snapshot.metadata.processVersion)
      count = ByteBuffer.wrap(snapshot.data).getLong

    def handle: Receive =
      case Initialize => unit
      case Restored   => if recordRestored then eval(store.add(ref, RestoredWith(count))) else unit
      case Start      => if recordStart then eval(store.add(ref, StartedWith(count))) else unit
      case Add(n)     => eval { count += n; if recordAcked then store.add(ref, Acked(count)) }

  /** Runs `call` for each `Add(n)`, then sends `Acked(n)` to `ledger`. It does not handle an `Add` of zero. */
  final class Caller(
      override val ref: ProcessRef[Event],
      ledger: ProcessRef[Event],
      call: Int => ParIO[Unit],
      override val bufferSize: Int = -1
  )(using CodecAvailability[Add])
      extends Process[ParIO, Add]
      with Replayable:

    import dsl.*

    def handle: Receive =
      case Add(n) if n > 0 => suspend(call(n)) ++ Acked(n.toLong) ~> ledger

  /** Records every `Acked` it gets. It is not replayable, so after a restart it has only what is sent again. */
  final class Ledger(override val ref: ProcessRef[Event], store: EventStore[ParIO, Event])
      extends Process[ParIO, Acked]:

    import dsl.*

    def handle: Receive = { case acked: Acked => eval(store.add(ref, acked)) }

  /** Relays each `Emit(n)` as an `Add(n)` to a fixed child - a sender whose send is exercised during replay. */
  final class Relay(
      override val ref: ProcessRef[Event],
      childRef: ProcessRef[Event]
  )(using CodecAvailability[Emit])
      extends Process[ParIO, Emit]
      with Replayable:

    import dsl.*

    def handle: Receive =
      case Start   => unit
      case Emit(n) => Add(n) ~> childRef

  private def deleteSingleEntrySegment(dir: Path, seq: Long): Unit =
    Files.delete(dir.resolve(s"$seq-$seq.jrl"))
