package io.parapet.journal

import io.parapet.TestUtils.{TestIO, given}
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.file.{Files, Path}
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The delivery journal on a [[JournalStoreLocal]]: what reaches the files, and when. */
class DeliveryJournalSpec extends AnyFunSuite:

  private val ref = ProcessRef[Event]("a")

  private def draft(id: Long): JournalEntry =
    JournalEntry.Stored(
      JournalEntry.UnknownSeq,
      id,
      ref,
      ref,
      0L,
      Array[Byte](id.toByte),
      processVersion = 1L,
      position = None
    )

  private def names(dir: Path): Vector[String] =
    val listing = Files.list(dir)
    try listing.iterator().asScala.map(_.getFileName.toString).toVector.sorted
    finally listing.close()

  /** Opens `store`, as the runtime does, and runs `use` on a started journal. Then closes the journal, which fails if
    * its writer did. TestIO runs a started fiber on the calling thread, so the writer gets a thread of its own, and
    * `use` begins once the writer waits for work: close requires a started journal.
    */
  private def recording(store: JournalStore[TestIO], config: JournalConfig = JournalConfig(batchSize = 4))(
      use: DeliveryJournal[TestIO] => Unit
  ): Unit =
    store.open().unsafeRun()
    val journal = DeliveryJournal.fresh(store, config)
    val writer  = new Thread(() => journal.start.unsafeRun(), "delivery-journal-writer")
    writer.start()
    try
      awaitWaiting(writer)
      use(journal)
      journal.close().unsafeRun()
    finally
      writer.join(TimeUnit.SECONDS.toMillis(5L))
      if writer.isAlive then writer.interrupt()
    writer.isAlive shouldBe false

  private def awaitWaiting(thread: Thread): Unit =
    val waiting  = Set(Thread.State.WAITING, Thread.State.TIMED_WAITING)
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5L)
    while !waiting.contains(thread.getState) && System.nanoTime() < deadline do Thread.sleep(1L)
    withClue("the journal writer did not start: ")(waiting should contain(thread.getState))

  test("close publishes the admitted deliveries, then closes the store, which records a clean stop") {
    val dir = Files.createTempDirectory("delivery-journal-spec")
    recording(new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir))) { journal =>
      journal.admit(draft(1L)).unsafeRun() shouldBe 1L
      journal.admit(draft(2L)).unsafeRun() shouldBe 2L
    }
    // No running marker is left.
    names(dir) shouldBe Vector("open")

    val reopened = new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir))
    reopened.open().unsafeRun()
    reopened.read(0L).unsafeRun().map(_.seq) shouldBe Vector(1L, 2L)
    reopened.maxSeq.unsafeRun() shouldBe Some(2L)
    reopened.close().unsafeRun()
  }

  test("every kind of entry gets the seq the recorder assigned, whatever seq it was created with") {
    val dir = Files.createTempDirectory("delivery-journal-spec")
    recording(new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir))) { journal =>
      journal.admit(draft(1L)).unsafeRun() shouldBe 1L
      journal.admit(JournalEntry.ChildRegistered(JournalEntry.UnknownSeq, ref, ref, 1L)).unsafeRun() shouldBe 2L
      journal.admit(JournalEntry.Processed(JournalEntry.UnknownSeq, ref, 1L)).unsafeRun() shouldBe 3L
    }

    val reopened = new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir))
    reopened.open().unsafeRun()
    val Vector(stored, registered, processed) = reopened.read(0L).unsafeRun(): @unchecked
    stored.seq shouldBe 1L
    registered shouldBe JournalEntry.ChildRegistered(2L, ref, ref, 1L)
    processed shouldBe JournalEntry.Processed(3L, ref, 1L)
    // Only the stored event has an envelope.
    reopened.maxEnvelopeId.unsafeRun() shouldBe Some(1L)
    reopened.close().unsafeRun()
  }

  test("the default flush interval is one second") {
    JournalConfig.default.flushInterval shouldBe Some(1.second)
  }

  test("with a flush interval, a buffered delivery reaches the store while the journal stays open") {
    val dir   = Files.createTempDirectory("delivery-journal-spec")
    val store = new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir))
    recording(store, JournalConfig(batchSize = 4, flushInterval = Some(20.millis))) { journal =>
      journal.admit(draft(1L)).unsafeRun() shouldBe 1L
      val deadline = System.nanoTime() + 5.seconds.toNanos
      while store.maxSeq.unsafeRun().isEmpty && System.nanoTime() < deadline do Thread.sleep(1L)
      store.read(0L).unsafeRun().map(_.seq) shouldBe Vector(1L)
    }
  }

  test("truncate publishes the buffered tail before deleting the sealed segments it covers") {
    val dir = Files.createTempDirectory("delivery-journal-spec")
    // With a limit of one byte every entry seals the one before it, and truncate deletes sealed segments only.
    val store = new JournalStoreLocal[TestIO](JournalStoreLocal.Config(dir, maxSegmentBytes = 1L))
    // Without an interval, the tail stays buffered until truncate flushes it.
    recording(store, JournalConfig(batchSize = 4, flushInterval = None)) { journal =>
      journal.admit(draft(1L)).unsafeRun() shouldBe 1L
      journal.admit(draft(2L)).unsafeRun() shouldBe 2L
      store.read(0L).unsafeRun() shouldBe empty

      journal.truncate(1L).unsafeRun()
      journal.read(0L).unsafeRun().map(_.seq) shouldBe Vector(2L)
      journal.maxSeq.unsafeRun() shouldBe Some(2L)

      journal.admit(draft(3L)).unsafeRun() shouldBe 3L
    }
    names(dir) shouldBe Vector("2-2.jrl", "high-water", "open")
  }
