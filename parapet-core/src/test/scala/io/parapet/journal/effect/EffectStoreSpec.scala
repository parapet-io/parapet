package io.parapet.journal.effect

import io.parapet.TestUtils.{TestIO, given}
import io.parapet.journal.log.Log
import io.parapet.journal.{FileUtils, JournalConfig, JournalDurability, JournalStoreLocal}
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.file.{Files, NoSuchFileException, Path}
import scala.jdk.CollectionConverters.*

/** The effect logs of all processes on local files: routing, the order check, the bound on open logs, and boot. */
class EffectStoreSpec extends AnyFunSuite:

  private val a = ProcessRef[Event]("a")
  private val b = ProcessRef[Event]("b")
  private val c = ProcessRef[Event]("c")

  private def key(seq: Long, id: Int): EffectKey =
    EffectKey(seq, List(PathSegment(id, PathSegment.Kind.Suspend)))

  private def entry(seq: Long, id: Int): EffectEntry =
    EffectEntry(key(seq, id), EffectOutcome.Success(Array(seq.toByte, id.toByte)))

  private def config(dir: Path, maxOpenLogs: Int = JournalConfig.DefaultMaxOpenLogs): JournalConfig =
    JournalConfig(dataDir = dir.toString, maxOpenLogs = maxOpenLogs)

  // A segment always takes its first record, and here no second one: every record but the last is in a sealed segment.
  private def oneRecordPerSegment(dir: Path): JournalConfig =
    config(dir).copy(maxSegmentBytes = 1L)

  private def opened(config: JournalConfig): EffectStore[TestIO] =
    val store = new EffectStore[TestIO](config)
    store.open().unsafeRun()
    store

  private def logDirectory(dir: Path, process: ProcessRef.Unknown): Path =
    dir.resolve("effects").resolve(FileUtils.processId(process.value))

  private def logConfig(logDirectory: Path, sealOnStart: Boolean = false): Log.Config =
    Log.Config(logDirectory, JournalStoreLocal.DefaultMaxSegmentBytes, sealOnStart = sealOnStart)

  /** The keys in the log of `process`, read with a log of its own once no store uses the directory. */
  private def keys(dir: Path, process: ProcessRef.Unknown): Vector[EffectKey] =
    val log = new EffectLog(process.value, logConfig(logDirectory(dir, process)))
    log.init()
    try
      val sealedEntries = log.readFooters().flatMap((path, _) => log.readSegment(path).get.entries)
      (sealedEntries ++ log.readActive()).map(_.key).toVector
    finally log.close()

  /** The bytes recorded at `key`, `(seq, id)` in the records of this spec, or None when nothing is recorded there. */
  private def recorded(store: EffectStore[TestIO], process: ProcessRef.Unknown, key: EffectKey): Option[Seq[Int]] =
    store.getOutcome(process, key).unsafeRun().map {
      case EffectOutcome.Success(bytes) => bytes.toSeq.map(_.toInt)
      case other                        => fail(s"expected a success at $key, got $other")
    }

  /** The sealed segments in the log of `process`, oldest first, each with its lowest and highest seq. */
  private def sealedSegments(dir: Path, process: ProcessRef.Unknown): Vector[(Path, Long, Long)] =
    val log = new EffectLog(process.value, logConfig(logDirectory(dir, process)))
    log.init()
    try log.readFooters().map((path, segment) => (path, segment.footer.minSeq, segment.footer.maxSeq)).toVector
    finally log.close()

  private def names(dir: Path): Vector[String] =
    val listing = Files.list(dir)
    try listing.iterator().asScala.map(_.getFileName.toString).toVector.sorted
    finally listing.close()

  test("a batch is split by process, each log keeps the order of admission, and maxSeq is the highest seq") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val store = opened(config(dir))
    store.maxSeq.unsafeRun() shouldBe None

    store.append(Vector(a -> entry(1L, 1), b -> entry(2L, 1), a -> entry(1L, 2), a -> entry(3L, 1))).unsafeRun()
    store.maxSeq.unsafeRun() shouldBe Some(3L)
    store.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(1L, 1), key(1L, 2), key(3L, 1))
    keys(dir, b) shouldBe Vector(key(2L, 1))
  }

  test("each log is in a directory named by the process ID, 32 hex digits, also for a child reference") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val child = a.child[Event]("worker")
    val store = opened(config(dir))

    store.append(Vector(a -> entry(1L, 1), child -> entry(2L, 1))).unsafeRun()
    store.close().unsafeRun()

    val directories = names(dir.resolve("effects"))
    directories shouldBe Vector(FileUtils.processId("a"), FileUtils.processId("a/worker")).sorted
    (all(directories) should fullyMatch).regex("[0-9a-f]{32}")
    keys(dir, child) shouldBe Vector(key(2L, 1))
  }

  test("open reads the highest seq of every log, and a reopened log continues its open file") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(config(dir))
    first.append(Vector(a -> entry(1L, 1), b -> entry(5L, 1))).unsafeRun()
    first.close().unsafeRun()

    val second = opened(config(dir))
    second.maxSeq.unsafeRun() shouldBe Some(5L)
    second.append(Vector(a -> entry(6L, 1))).unsafeRun()
    second.close().unsafeRun()

    // No small sealed segment per run: the open file was continued, and the clean stop removed the running marker.
    names(logDirectory(dir, a)) shouldBe Vector("open")
    keys(dir, a) shouldBe Vector(key(1L, 1), key(6L, 1))
  }

  test("after open, a record below the last seq that a log holds from the previous run fails the batch") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(config(dir))
    first.append(Vector(a -> entry(5L, 1))).unsafeRun()
    first.close().unsafeRun()

    val second = opened(config(dir))
    intercept[IllegalStateException](second.append(Vector(a -> entry(4L, 1))).unsafeRun())
    second.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(5L, 1))
  }

  test("the process of a log is read from its open file, or from a sealed segment when the open file has none") {
    val logDirectory = Files.createTempDirectory("effect-store-spec").resolve("log")

    // An open file without a header: the log holds no record.
    val empty = new EffectLog("a/worker", logConfig(logDirectory))
    empty.init()
    empty.close()
    EffectLog.processIn(logDirectory) shouldBe None

    val written = new EffectLog("a/worker", logConfig(logDirectory))
    written.init()
    written.append(entry(1L, 1)).get
    written.close()
    EffectLog.processIn(logDirectory) shouldBe Some("a/worker")

    // Seals the open file and leaves an empty one.
    val sealing = new EffectLog("a/worker", logConfig(logDirectory, sealOnStart = true))
    sealing.init()
    sealing.close()
    names(logDirectory).count(_.endsWith(Log.SegmentExtension)) shouldBe 1
    EffectLog.processIn(logDirectory) shouldBe Some("a/worker")
  }

  test("open skips a directory with no header, and the process's first write starts its log there") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val empty = new EffectLog(a.value, logConfig(logDirectory(dir, a)))
    empty.init()
    empty.close()

    val store = opened(config(dir))
    store.maxSeq.unsafeRun() shouldBe None
    store.append(Vector(a -> entry(1L, 1))).unsafeRun()
    store.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(1L, 1))
  }

  test("a record below the last seq of its log fails the batch before any of it is written") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val store = opened(config(dir))
    store.append(Vector(a -> entry(5L, 1))).unsafeRun()

    val error = intercept[IllegalStateException] {
      store.append(Vector(b -> entry(6L, 1), a -> entry(4L, 1))).unsafeRun()
    }
    error.getMessage should include("out of delivery order")
    store.maxSeq.unsafeRun() shouldBe Some(5L)
    store.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(5L, 1))
    Files.exists(logDirectory(dir, b)) shouldBe false
  }

  test("records of one process out of delivery order inside a batch fail it") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val store = opened(config(dir))

    intercept[IllegalStateException] {
      store.append(Vector(a -> entry(5L, 1), a -> entry(4L, 2))).unsafeRun()
    }
    store.close().unsafeRun()

    Files.exists(logDirectory(dir, a)) shouldBe false
  }

  test(
    "with maxOpenLogs of one, a batch over three logs is written one log at a time, and a released log opens again"
  ) {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val store = opened(config(dir, maxOpenLogs = 1))

    store.append(Vector(a -> entry(1L, 1), b -> entry(2L, 1), c -> entry(3L, 1))).unsafeRun()
    store.append(Vector(a -> entry(4L, 1))).unsafeRun()
    store.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(1L, 1), key(4L, 1))
    keys(dir, b) shouldBe Vector(key(2L, 1))
    keys(dir, c) shouldBe Vector(key(3L, 1))
  }

  test("under ProcessCrash the logs are written without a sync") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val store = opened(config(dir).copy(durability = JournalDurability.ProcessCrash))

    store.append(Vector(a -> entry(1L, 1))).unsafeRun()
    store.close().unsafeRun()

    keys(dir, a) shouldBe Vector(key(1L, 1))
  }

  test("after open, getOutcome finds the outcomes of the previous run in its sealed segments and its open file") {
    val dir      = Files.createTempDirectory("effect-store-spec")
    val segments = config(dir).copy(maxSegmentBytes = 300)
    val first    = opened(segments)
    for seq <- 1L to 20L do first.append(Vector(a -> entry(seq, 1), a -> entry(seq, 2))).unsafeRun()
    first.append(Vector(b -> entry(21L, 1))).unsafeRun()
    first.close().unsafeRun()

    val ranges = sealedSegments(dir, a).map((_, min, max) => (min, max))
    withClue(s"expected several sealed segments, some with more than one delivery: $ranges\n") {
      ranges.size should be > 2
      ranges.exists((min, max) => min < max) shouldBe true
    }

    val second = opened(segments)
    for seq <- 1 to 20; id <- 1 to 2 do recorded(second, a, key(seq, id)) shouldBe Some(Seq(seq, id))
    recorded(second, a, key(20L, 3)) shouldBe None
    recorded(second, a, key(21L, 1)) shouldBe None
    recorded(second, b, key(21L, 1)) shouldBe Some(Seq(21, 1))
    recorded(second, c, key(1L, 1)) shouldBe None
    second.close().unsafeRun()
  }

  test("a delivery whose records fill several segments is read whole, also when the next one shares its last segment") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(oneRecordPerSegment(dir))
    first.append(Vector(entry(1L, 1), entry(1L, 2), entry(1L, 3)).map(a -> _)).unsafeRun()
    first.close().unsafeRun()
    // The third record is in the open file, which this run continues with the next deliveries.
    val second = opened(config(dir))
    second.append(Vector(entry(2L, 1), entry(4L, 1)).map(a -> _)).unsafeRun()
    second.close().unsafeRun()
    sealedSegments(dir, a).map((_, min, max) => (min, max)) shouldBe Vector((1L, 1L), (1L, 1L))

    val third = opened(config(dir))
    // The order in which forks ask is not the order of their records.
    Vector(3, 1, 2).foreach(id => recorded(third, a, key(1L, id)) shouldBe Some(Seq(1, id)))
    recorded(third, a, key(2L, 1)) shouldBe Some(Seq(2, 1))
    // Delivery 3 recorded nothing.
    recorded(third, a, key(3L, 1)) shouldBe None
    recorded(third, a, key(4L, 1)) shouldBe Some(Seq(4, 1))
    third.close().unsafeRun()
  }

  test("segments that hold only deliveries before the first one asked for are not read") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(oneRecordPerSegment(dir))
    first.append((1L to 4L).map(seq => a -> entry(seq, 1)).toVector).unsafeRun()
    first.close().unsafeRun()

    val sealedPaths = sealedSegments(dir, a).map((path, _, _) => path)
    sealedPaths should have size 3
    val second = opened(config(dir))
    // Reading a deleted segment fails. A snapshot covers deliveries 1 and 2, so replay asks for 3 first.
    sealedPaths.take(2).foreach(Files.delete)
    recorded(second, a, key(3L, 1)) shouldBe Some(Seq(3, 1))
    recorded(second, a, key(4L, 1)) shouldBe Some(Seq(4, 1))
    second.close().unsafeRun()
  }

  test("a segment that cannot be read fails getOutcome, and is not taken for a missing outcome") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(oneRecordPerSegment(dir))
    first.append(Vector(a -> entry(1L, 1), a -> entry(2L, 1))).unsafeRun()
    first.close().unsafeRun()

    val sealedPaths = sealedSegments(dir, a).map((path, _, _) => path)
    sealedPaths should have size 1
    val second = opened(config(dir))
    sealedPaths.foreach(Files.delete)
    intercept[NoSuchFileException](second.getOutcome(a, key(1L, 1)).unsafeRun())
    second.close().unsafeRun()
  }

  test("hasRecordsAfter looks at the last delivery that boot found in the log of that process") {
    val dir   = Files.createTempDirectory("effect-store-spec")
    val first = opened(oneRecordPerSegment(dir))
    first.append(Vector(a -> entry(1L, 1), a -> entry(3L, 1), b -> entry(5L, 1))).unsafeRun()
    first.hasRecordsAfter(a, 0L).unsafeRun() shouldBe false
    first.close().unsafeRun()

    val second = opened(config(dir))
    second.hasRecordsAfter(a, 1L).unsafeRun() shouldBe true
    second.hasRecordsAfter(a, 2L).unsafeRun() shouldBe true
    second.hasRecordsAfter(a, 3L).unsafeRun() shouldBe false
    second.hasRecordsAfter(b, 3L).unsafeRun() shouldBe true
    second.hasRecordsAfter(c, 0L).unsafeRun() shouldBe false

    // Replay records a missing outcome under Execute, which does not count as a later delivery.
    second.append(Vector(a -> entry(6L, 1))).unsafeRun()
    second.hasRecordsAfter(a, 3L).unsafeRun() shouldBe false
    second.close().unsafeRun()
  }

  test("maxOpenLogs must be positive") {
    val dir = Files.createTempDirectory("effect-store-spec")
    intercept[IllegalArgumentException](new EffectStore[TestIO](config(dir, maxOpenLogs = 0)))
  }
