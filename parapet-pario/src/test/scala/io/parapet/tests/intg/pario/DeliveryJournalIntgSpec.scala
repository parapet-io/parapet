package io.parapet.tests.intg.pario

import io.parapet.effect.ParIO
import io.parapet.effect.ParIO.given
import io.parapet.journal.{DeliveryJournal, JournalConfig, JournalEntry, JournalStore, JournalStoreLocal, Recorder}
import io.parapet.runtime.{Context, DslInterpreter, Envelope, EventTransformers, Orchestrator, Scheduler}
import io.parapet.{Codec, CodecAvailability, DeadLetterProcess, Event, ParConfig, Process, ProcessRef, Replayable}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.ByteBuffer
import java.nio.file.{Files, Path}
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong, AtomicReference}
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, CyclicBarrier, TimeUnit, TimeoutException}
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Success, Try}

class DeliveryJournalIntgSpec extends AnyFunSuite:

  private val ref          = ProcessRef[Event]("a")
  private val awaitSeconds = 10L

  private case class E(id: Long) extends Event derives Codec

  private val ECodec = summon[Codec[E]]

  extension [A](fa: ParIO[A]) private def run(): A = fa.unsafeRunSync()

  private def draft(id: Long): JournalEntry = draft(id, ECodec.encode(E(id)).get)

  private def draft(id: Long, event: Array[Byte]): JournalEntry =
    JournalEntry.Stored(JournalEntry.UnknownSeq, id, ref, ref, 0L, event, processVersion = 1L, position = None)

  private def storedIn(entries: Vector[JournalEntry]): Vector[JournalEntry.Stored] =
    entries.collect { case stored: JournalEntry.Stored => stored }

  private def storeAt(dir: Path): JournalStoreLocal[ParIO] =
    new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir))

  /** Runs `use` on an open store of its own for `dir`, which no other open store may share, and closes it. */
  private def withStore[A](dir: Path)(use: JournalStoreLocal[ParIO] => A): A =
    val store = storeAt(dir)
    store.open().run()
    try use(store)
    finally store.close().run()

  private def seqsOnDisk(dir: Path): Vector[Long] =
    withStore(dir)(_.read(0L).run().map(_.seq))

  private def fileRanges(dir: Path): Vector[(Long, Long)] =
    val listing = Files.list(dir)
    try
      listing
        .iterator()
        .asScala
        .map(_.getFileName.toString)
        .filter(_.endsWith(".jrl"))
        .map { name =>
          val Array(min, max) = name.stripSuffix(".jrl").split('-'): @unchecked
          (min.toLong, max.toLong)
        }
        .toVector
        .sortBy(_._1)
    finally listing.close()

  private def assertDisjointAndIncreasing(ranges: Vector[(Long, Long)]): Unit =
    ranges.foreach { case (min, max) => min should be <= max }
    ranges.sliding(2).foreach {
      case Vector((_, previousMax), (nextMin, _)) => previousMax should be < nextMin
      case _                                      => ()
    }

  private def verifyPublication(actual: Vector[Vector[JournalEntry]], expectedSeqs: Vector[Long]): Unit =
    actual.foreach { batch =>
      batch should not be empty
      batch.map(_.seq) shouldBe batch.map(_.seq).sorted
    }
    actual.flatten.map(_.seq) shouldBe expectedSeqs
    actual.sliding(2).foreach {
      case Vector(previous, next) => previous.last.seq should be < next.head.seq
      case _                      => ()
    }

  final private case class Running[A](thread: Thread, result: AtomicReference[Try[A]])

  /** A started journal. Its writer is its own and ends when the journal closes. */
  final private case class ActiveJournal(journal: DeliveryJournal[ParIO])

  private def startThread[A](name: String)(body: => A): Running[A] =
    val result = new AtomicReference[Try[A]]()
    val thread = new Thread(() => result.set(Try(body)), name)
    thread.start()
    Running(thread, result)

  private def startJournal(journal: DeliveryJournal[ParIO]): ActiveJournal =
    journal.start.run()
    ActiveJournal(journal)

  /** Opens `store`, as the runtime does, and starts a journal on it. */
  private def fresh(
      store: JournalStore[ParIO],
      config: JournalConfig = JournalConfig.default
  ): ActiveJournal =
    store.open().run()
    startJournal(DeliveryJournal.fresh(store, config))

  /** Opens `store`, as the runtime does, and starts a journal on it that continues after `highWater`. */
  private def resume(
      store: JournalStore[ParIO],
      highWater: Long,
      config: JournalConfig = JournalConfig.default
  ): ActiveJournal =
    store.open().run()
    startJournal(DeliveryJournal.resume(store, highWater, config))

  private def awaitAll[A](running: Seq[Running[A]], clue: String): Vector[Try[A]] =
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(awaitSeconds)
    running.foreach { run =>
      val remaining = deadline - System.nanoTime()
      if remaining > 0 then run.thread.join(math.max(1L, TimeUnit.NANOSECONDS.toMillis(remaining)))
    }

    val live = running.filter(_.thread.isAlive)
    if live.nonEmpty then
      live.foreach(_.thread.interrupt())
      fail(s"$clue did not terminate: ${live.map(_.thread.getName).mkString(", ")}")

    running.toVector.map { run =>
      Option(run.result.get()).getOrElse(fail(s"${run.thread.getName} terminated without reporting an outcome"))
    }

  private def awaitOne[A](running: Running[A], clue: String): Try[A] =
    awaitAll(Vector(running), clue).head

  private def await(latch: CountDownLatch, clue: String): Unit =
    withClue(clue) {
      latch.await(awaitSeconds, TimeUnit.SECONDS) shouldBe true
    }

  private def stopThreads(threads: Seq[Thread]): Unit =
    threads.filter(_.isAlive).foreach(_.interrupt())
    threads.foreach(_.join(1000L))

  /** Ends the writer of a journal the test did not close. A failed journal's close raises, and its writer has ended. */
  private def stop(active: ActiveJournal): Unit =
    Try(active.journal.close().run())
    ()

  private def close(active: ActiveJournal): Unit =
    active.journal.close().run()

  private def failureOf[A](result: Try[A]): Throwable = result match
    case Failure(error) => error
    case Success(value) => fail(s"expected failure, got $value")

  private def assertSameFailure(expected: Throwable)(body: => Any): Unit =
    val actual = intercept[Throwable](body)
    withClue(s"expected the original failure instance, got $actual") {
      (actual eq expected) shouldBe true
    }

  final private class ControlledStore(
      firstResult: Either[Throwable, Unit] = Right(()),
      gateFirst: Boolean = true
  ) extends JournalStore[ParIO]:
    val firstEntered = new CountDownLatch(if gateFirst then 1 else 0)

    private val releaseFirst   = new CountDownLatch(if gateFirst then 1 else 0)
    private val calls          = new AtomicInteger(0)
    private val attempts       = new CopyOnWriteArrayList[Vector[JournalEntry]]()
    private val durableBatches = new CopyOnWriteArrayList[Vector[JournalEntry]]()
    private val truncations    = new AtomicInteger(0)
    private val closes         = new AtomicInteger(0)

    override def open(): ParIO[Unit] = ParIO.delay(())

    override def append(entries: Vector[JournalEntry]): ParIO[Unit] =
      ParIO.blocking {
        val call = calls.getAndIncrement()
        attempts.add(entries)
        if call == 0 && gateFirst then
          firstEntered.countDown()
          if !releaseFirst.await(awaitSeconds, TimeUnit.SECONDS) then
            throw new TimeoutException("test did not release the first append")
          firstResult match
            case Left(error) => throw error
            case Right(())   => ()
        durableBatches.add(entries)
        ()
      }

    override def read(afterSeq: Long): ParIO[Vector[JournalEntry]] =
      ParIO.delay(durableBatches.asScala.toVector.flatten.filter(_.seq > afterSeq).sortBy(_.seq))

    override def maxSeq: ParIO[Option[Long]] =
      ParIO.delay(durableBatches.asScala.iterator.flatMap(_.iterator).map(_.seq).maxOption)

    override def maxEnvelopeId: ParIO[Option[Long]] =
      ParIO.delay(
        storedIn(durableBatches.asScala.toVector.flatten).flatMap(entry => Vector(entry.id, entry.cause)).maxOption
      )

    override def truncate(upToSeq: Long): ParIO[Unit] =
      ParIO.delay {
        truncations.incrementAndGet()
        ()
      }

    override def close(): ParIO[Unit] =
      ParIO.delay {
        closes.incrementAndGet()
        ()
      }

    def release(): Unit = releaseFirst.countDown()

    def appendAttempts: Vector[Vector[JournalEntry]] = attempts.asScala.toVector

    def truncateCount: Int = truncations.get()

    def closeCount: Int = closes.get()

  test("buffered mode may return before a partial batch is durable") {
    val store = new ControlledStore(gateFirst = false)
    // Without an interval, the partial batch stays buffered until flush.
    val active = fresh(store, JournalConfig.default.copy(batchSize = 4, flushInterval = None))

    try
      active.journal.admit(draft(1L)).run() shouldBe 1L
      store.appendAttempts shouldBe empty

      active.journal.flush().run()
      store.appendAttempts.map(_.map(_.seq)) shouldBe Vector(Vector(1L))
      store.closeCount shouldBe 0
      close(active)
      // Closing the journal closes the store, which records a clean stop.
      store.closeCount shouldBe 1
    finally stop(active)
  }

  test("records opaque union payloads whose discriminator belongs to the codec") {
    case class Other() extends Event
    val codec = new Codec[E | Other] {
      def encode(value: E | Other): Try[Array[Byte]] = Try {
        value match {
          case E(id)   => ByteBuffer.allocate(9).put(1.toByte).putLong(id).array()
          case Other() => Array(2.toByte)
        }
      }
      def decode(buffer: ByteBuffer): Try[E | Other] = Try {
        buffer.get() match {
          case 1     => E(buffer.getLong())
          case 2     => Other()
          case other => throw new IllegalArgumentException(s"unknown discriminator $other")
        }
      }
    }
    val store  = new ControlledStore(gateFirst = false)
    val active = fresh(store)
    try
      active.journal.admit(draft(1L, codec.encode(E(7)).get)).run()
      active.journal.admit(draft(2L, codec.encode(Other()).get)).run()
      active.journal.flush().run()
      val entries = storedIn(store.appendAttempts.flatten)
      entries.size shouldBe 2
      entries.map(e => codec.decode(e.event).get) shouldBe Vector(E(7), Other())
      close(active)
    finally stop(active)
  }

  test("runtime encoding is lazy and encoding failures do not consume a journal sequence") {
    val store   = new ControlledStore(gateFirst = false)
    val active  = fresh(store)
    val config  = ParConfig.default.copy(journal = JournalConfig(enabled = true))
    val context = new Context[ParIO](config, EventTransformers.empty, None, Some(active.journal), None)
    val idle    = new Scheduler[ParIO]:
      def start: ParIO[Unit] = ParIO.unit
      def maybeSignal(processState: Context.ProcessState[ParIO], task: Scheduler.Deliver[ParIO]): ParIO[Unit] =
        ParIO.unit

    class Receiver(name: String, codec: Codec[E])
        extends Process[ParIO, E](using CodecAvailability.Available(codec))
        with Replayable:
      override val ref: ProcessRef[Event] = ProcessRef[Event](name)
      def handle: Receive                 = { case E(_) => dsl.unit }

    val calls = new AtomicInteger(0)
    val boom  = new IllegalArgumentException("cannot encode")
    try
      context.bind(DslInterpreter(context)).run()
      context.bind(new Orchestrator(context)).run()
      context.bind(idle).run()
      context.register(ProcessRef.SystemRef, new DeadLetterProcess.DeadLetterLoggingProcess[ParIO]).run()

      for throwsDirectly <- Vector(false, true) do
        val failing = new Codec[E] {
          def encode(value: E): Try[Array[Byte]] = {
            calls.incrementAndGet()
            if throwsDirectly then throw boom else Failure(boom)
          }
          def decode(buffer: ByteBuffer): Try[E] = ECodec.decode(buffer)
        }
        val receiver = new Receiver(s"failing-$throwsDirectly", failing)
        context.register(ProcessRef.SystemRef, receiver).run()
        val before = calls.get()
        val send   = context.send(Envelope(ref, E(1L), receiver.ref), None)
        calls.get() shouldBe before
        send.run() shouldBe Orchestrator.UnencodableEvent
        calls.get() shouldBe before + 1

        // The sender does not exist, so the dead letter process gets the event, with the error of the codec.
        val Some(Scheduler.Deliver(envelope, _, _)) =
          context.getProcessState(ProcessRef.DeadLetterRef).get.tryTakeTask.run(): @unchecked
        val Event.DeadLetter(_, event, _, error) = envelope.event: @unchecked
        event shouldBe E(1L)
        error.getCause shouldBe boom
        store.appendAttempts shouldBe empty

      val receiver = new Receiver("encoding", ECodec)
      context.register(ProcessRef.SystemRef, receiver).run()
      val envelope = Envelope(ref, E(2L), receiver.ref)
      context.send(envelope, None).run() shouldBe Orchestrator.Ok
      close(active)
      val Vector(stored) = storedIn(store.appendAttempts.flatten): @unchecked
      stored.seq shouldBe 1L
      stored.id shouldBe envelope.id
    finally stop(active)
  }

  test("write-ahead mode waits for the admitted delivery to become durable") {
    val store     = new ControlledStore()
    val active    = fresh(store, JournalConfig(batchSize = 4, writeMode = Recorder.WriteMode.WriteAhead))
    var admission = Option.empty[Running[Long]]

    try
      val running = startThread("write-ahead-admit")(active.journal.admit(draft(1L)).run())
      admission = Some(running)
      await(store.firstEntered, "write-ahead admission did not reach the store")

      running.thread.isAlive shouldBe true
      store.maxSeq.run() shouldBe None

      store.release()
      awaitOne(running, "write-ahead admission").get shouldBe 1L
      store.maxSeq.run() shouldBe Some(1L)
      store.appendAttempts.map(_.map(_.seq)) shouldBe Vector(Vector(1L))
      close(active)
    finally
      store.release()
      stopThreads(admission.toVector.map(_.thread))
      stop(active)
  }

  test("truncate publishes the buffered tail before discarding covered segments") {
    val dir = Files.createTempDirectory("recorder-truncate")
    // With a limit of one byte every entry seals the one before it, and truncate deletes sealed segments only.
    val store = new JournalStoreLocal[ParIO](JournalStoreLocal.Config(dir, maxSegmentBytes = 1L))
    // Without an interval, the tail stays buffered until truncate flushes it.
    val active = fresh(store, JournalConfig(batchSize = 4, flushInterval = None))

    try
      active.journal.admit(draft(1L)).run() shouldBe 1L
      active.journal.admit(draft(2L)).run() shouldBe 2L
      store.read(0L).run() shouldBe empty

      active.journal.truncate(1L).run()
      active.journal.read(0L).run().map(_.seq) shouldBe Vector(2L)
      active.journal.maxSeq.run() shouldBe Some(2L)

      active.journal.admit(draft(3L)).run() shouldBe 3L
      close(active)
      seqsOnDisk(dir) shouldBe Vector(2L, 3L)
    finally stop(active)
  }

  test("truncate does not reach the store when flushing the buffered tail fails") {
    val boom  = new RuntimeException("disk full")
    val store = new ControlledStore(firstResult = Left(boom))
    // Without an interval, the first append the store sees is the one truncate's flush requests.
    val active     = fresh(store, JournalConfig(batchSize = 4, flushInterval = None))
    var truncation = Option.empty[Running[Unit]]

    try
      active.journal.admit(draft(1L)).run() shouldBe 1L
      val running = startThread("truncate-after-flush")(active.journal.truncate(1L).run())
      truncation = Some(running)
      await(store.firstEntered, "truncate did not start flushing the buffered tail")

      store.release()
      (failureOf(awaitOne(running, "truncate after failed flush")) eq boom) shouldBe true
      store.truncateCount shouldBe 0

      assertSameFailure(boom)(active.journal.admit(draft(2L)).run())
      assertSameFailure(boom)(active.journal.flush().run())
      assertSameFailure(boom)(active.journal.close().run())
      // A journal whose recorder failed leaves the store open, so the stop is not recorded as clean.
      store.closeCount shouldBe 0
    finally
      store.release()
      stopThreads(truncation.toVector.map(_.thread))
      stop(active)
  }

  test("concurrent admission preserves every position and publishes batches in FIFO order") {
    val workersCount = 8
    val perWorker    = 80
    val batchSize    = 8
    val total        = workersCount * perWorker
    val store        = new ControlledStore(gateFirst = false)
    val active       = fresh(store, JournalConfig(batchSize = batchSize))
    val barrier      = new CyclicBarrier(workersCount)
    val nextId       = new AtomicLong(0L)
    val workers      = (1 to workersCount).map { worker =>
      startThread(s"admit-$worker") {
        barrier.await(awaitSeconds, TimeUnit.SECONDS)
        Vector.fill(perWorker) {
          val id = nextId.incrementAndGet()
          id -> active.journal.admit(draft(id)).run()
        }
      }
    }

    try
      val returned = awaitAll(workers, "concurrent admissions").flatMap(_.get)
      close(active)

      val actual       = store.appendAttempts
      val expectedSeqs = (1L to total.toLong).toVector
      verifyPublication(actual, expectedSeqs)
      actual.map(_.size) shouldBe Vector.fill(total / batchSize)(batchSize)
      returned.size shouldBe total
      returned.map(_._1).distinct.size shouldBe total
      storedIn(actual.flatten).map(entry => entry.id -> entry.seq).toMap shouldBe returned.toMap
    finally
      stopThreads(workers.map(_.thread))
      stop(active)
  }

  test("sequence exhaustion rejects overflow without losing the final valid position") {
    val store = new ControlledStore(gateFirst = false)
    // Without an interval, the final position stays buffered until flush.
    val active = resume(store, Long.MaxValue - 1L, JournalConfig(batchSize = 4, flushInterval = None))

    try
      active.journal.admit(draft(1L)).run() shouldBe Long.MaxValue
      an[IllegalStateException] should be thrownBy active.journal.admit(draft(2L)).run()
      store.appendAttempts shouldBe empty

      active.journal.flush().run()
      close(active)
      store.appendAttempts.map(_.map(_.seq)) shouldBe Vector(Vector(Long.MaxValue))
    finally stop(active)
  }

  test("reopening continues past the supplied high-water instead of overwriting segments") {
    val dir   = Files.createTempDirectory("recorder-reopen")
    val first = fresh(storeAt(dir), JournalConfig(batchSize = 4))

    try
      (1L to 6L).foreach(i => first.journal.admit(draft(i)).run())
      close(first)
    finally stop(first)

    val highWater = withStore(dir)(_.maxSeq.run().getOrElse(0L))
    val second    = resume(storeAt(dir), highWater, JournalConfig(batchSize = 4))

    try
      (1L to 5L).foreach(i => second.journal.admit(draft(i)).run())
      close(second)
    finally stop(second)

    seqsOnDisk(dir) shouldBe (1L to 11L).toVector
    assertDisjointAndIncreasing(fileRanges(dir))
  }

  test("construction rejects invalid parameters") {
    an[IllegalArgumentException] should be thrownBy DeliveryJournal.fresh[ParIO](
      storeAt(Files.createTempDirectory("r")),
      JournalConfig(batchSize = 0)
    )
    an[IllegalArgumentException] should be thrownBy DeliveryJournal.resume[ParIO](
      storeAt(Files.createTempDirectory("r")),
      highWater = -1L
    )
  }
