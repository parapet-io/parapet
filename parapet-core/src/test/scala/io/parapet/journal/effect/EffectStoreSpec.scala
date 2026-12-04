package io.parapet.journal.effect

import io.parapet.TestUtils.{TestIO, given}
import io.parapet.journal.log.Log
import io.parapet.journal.{FileUtils, JournalConfig, JournalDurability, JournalStoreLocal}
import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.file.{Files, Path}
import scala.jdk.CollectionConverters.*

/** The effect logs of all processes on local files: routing, the order check, the bound on open logs, and boot. */
class EffectStoreSpec extends AnyFunSuite:

  private val a = ProcessRef[Event]("a")
  private val b = ProcessRef[Event]("b")
  private val c = ProcessRef[Event]("c")

  private def key(seq: Long, id: Int): EffectKey =
    EffectKey(seq, List(PathSegment(id, PathSegment.Kind.Suspend)))

  private def entry(seq: Long, id: Int): EffectEntry =
    EffectEntry(key(seq, id), EffectOutcome.Success(Array(id.toByte)))

  private def config(dir: Path, maxOpenLogs: Int = JournalConfig.DefaultMaxOpenLogs): JournalConfig =
    JournalConfig(dataDir = dir.toString, maxOpenLogs = maxOpenLogs)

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

  test("maxOpenLogs must be positive") {
    val dir = Files.createTempDirectory("effect-store-spec")
    intercept[IllegalArgumentException](new EffectStore[TestIO](config(dir, maxOpenLogs = 0)))
  }
