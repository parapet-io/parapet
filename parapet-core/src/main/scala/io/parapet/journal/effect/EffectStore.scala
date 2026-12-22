package io.parapet.journal.effect

import io.parapet.ProcessRef
import io.parapet.effect.Monad.*
import io.parapet.effect.Outcome.{Canceled, Failed, Succeeded}
import io.parapet.effect.{Clock, Effect, Monad, Parallel}
import io.parapet.journal.effect.EffectLog.SeqRange
import io.parapet.journal.effect.EffectStore.*
import io.parapet.journal.log.Log
import io.parapet.journal.{FileUtils, JournalConfig}
import org.slf4j.LoggerFactory

import java.nio.file.{Files, Path}
import scala.collection.mutable
import scala.collection.mutable.ListBuffer
import scala.concurrent.CancellationException
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** The effect logs of all processes: one [[EffectLog]] per process, in `<dataDir>/effects/<process ID>`, where the ID
  * is [[FileUtils.processId]] of the process's reference. A process's log is created when its first record is written.
  * Inside, a process is the value of its reference, which is also the header of its log's segments.
  *
  * At most `maxOpenLogs` logs hold their open file at a time; writing to one more releases the least recently written,
  * which opens its file again on its next write. [[open]] runs before the journal's writer starts, [[append]] only on
  * the writer, and [[close]] after the writer stopped. Inside [[append]] only the writer uses the maps, and the fiber
  * that writes a log touches only that log, so nothing needs a lock. [[maxSeq]] can be read at any time.
  *
  * After a failed append the store must not be used again, except to close it; nothing guards against it.
  */
final class EffectStore[F[_]](config: JournalConfig, clock: Clock = Clock())(using
    effect: Effect[F],
    parallel: Parallel[F]
):
  require(config.maxOpenLogs > 0, s"maxOpenLogs must be positive, got ${config.maxOpenLogs}")

  private val logger    = LoggerFactory.getLogger(getClass)
  private val directory = Path.of(config.dataDir).resolve("effects")

  // Every log, by its process.
  private val logs = mutable.HashMap.empty[String, EffectLog]

  // The highest seq written to each log, for the order check.
  private val lastSeqs = mutable.HashMap.empty[String, Long]

  // The logs that hold their open file, the least recently written first.
  private val active = new LRU[String, EffectLog](config.maxOpenLogs, (_, log) => log.release().get)

  private val effectOutcomes = mutable.HashMap.empty[String, EffectOutcomes]

  // The highest seq in any log, durable under the configured durability.
  @volatile private var highestSeq = Option.empty[Long]

  /** Opens the log in every directory, of a registered process or not: a valid open file is continued and a damaged one
    * is sealed. The process of a log is read from a segment header. A directory with no header holds no record, so it
    * is left as it is until its process writes again. Each log is released once its highest `seq` is read.
    */
  def open(): F[Unit] =
    effect.delay {
      if Files.isDirectory(directory) then
        val listing     = Files.list(directory)
        val directories =
          try listing.iterator().asScala.filter(Files.isDirectory(_)).toVector.sorted
          finally listing.close()
        directories.foreach { logDirectory =>
          EffectLog.processIn(logDirectory).foreach { process =>
            val log = newLog(process, logDirectory)
            logs(process) = log
            log.init()
            effectOutcomes += (process -> new EffectOutcomes(log))
            log.maxSeq().foreach { seq =>
              lastSeqs(process) = seq
              raiseHighest(seq)
            }
            log.release().get
          }
        }
    }

  /** Writes a batch. It splits the batch by process, keeping the order of admission inside each, and checks that each
    * log stays in delivery order. Then it writes the logs in groups of at most `maxOpenLogs`: each log of a group is
    * written and synced on a fiber of its own, all at the same time, and the group completes when the last of them
    * returns. A failure is terminal.
    */
  def append(records: Vector[(ProcessRef.Unknown, EffectEntry)]): F[Unit] =
    effect.suspend {
      val byProcess = split(records)
      checkOrder(byProcess)
      byProcess.grouped(config.maxOpenLogs).foldLeft(effect.pure(())) { (written, group) =>
        written >> write(group)
      }
    }

  def getOutcome(process: ProcessRef.Unknown, key: EffectKey): F[Option[EffectOutcome]] =
    effect.delay(effectOutcomes.get(process.value).flatMap(o => o.get(key)))

  /** Whether the log of `process` holds a record of a delivery after `seq`. */
  def hasRecordsAfter(process: ProcessRef.Unknown, seq: Long): F[Boolean] =
    effect.delay(effectOutcomes.get(process.value).exists(_.maxSeq > seq))

  /** The highest delivery `seq` in any effect log, or None when no log holds a record. */
  def maxSeq: F[Option[Long]] =
    effect.delay(highestSeq)

  /** Closes every log, which records a clean stop for each. The first failure is raised after all were tried. */
  def close(): F[Unit] =
    effect.delay {
      val failures = logs.values.toVector.flatMap(log => Try(log.close()).failed.toOption)
      logs.clear()
      active.clear()
      failures.headOption.foreach { first =>
        failures.tail.foreach(first.addSuppressed)
        throw first
      }
    }

  /** The records of each process, in the order of admission; the processes in the order of their first record. */
  private def split(records: Vector[(ProcessRef.Unknown, EffectEntry)]): Vector[Batch] =
    val byProcess = mutable.LinkedHashMap.empty[String, mutable.ArrayBuffer[EffectEntry]]
    records.foreach((process, entry) => byProcess.getOrElseUpdate(process.value, mutable.ArrayBuffer.empty) += entry)
    byProcess.iterator.map((process, entries) => Batch(process, entries.toVector)).toVector

  /** A log is in delivery order: no record has a `seq` below the one before it, or below the last one written to the
    * log. No program can break this, so a record that does is a bug, and it fails the batch before any of it is
    * written.
    */
  private def checkOrder(byProcess: Vector[Batch]): Unit =
    byProcess.foreach { case Batch(process, entries) =>
      val seqs = lastSeqs.get(process).iterator ++ entries.iterator.map(_.key.deliverySeq)
      seqs.sliding(2).foreach {
        case Seq(previous, next) if next < previous =>
          throw new IllegalStateException(
            s"effect records of $process out of delivery order: seq $next after $previous"
          )
        case _ => ()
      }
    }

  private def write(group: Vector[Batch]): F[Unit] = {

    // On the writer: the maps, and each eviction before the next file opens.
    val prepareLogs = (batches: Vector[Batch]) =>
      effect.delay(batches.map(batch => getOrCreateLog(batch.process) -> batch))

    // Every fiber starts before any is joined, and all are joined before a failure is raised, so no fiber still
    // writes when the store is closed. An append writes a file, so it runs on the blocking pool.
    val writeBatches = (prepared: Vector[(EffectLog, Batch)]) =>
      Monad
        .sequence(prepared.map((log, batch) => effect.startBlocking(append(log, batch))))
        .flatMap(fibers => Monad.sequence(fibers.map(_.join)))
        .flatMap(outcomes =>
          Monad.sequence(outcomes.map[F[AppendResult]] {
            case Succeeded(value) => effect.pure(value)
            case Failed(error)    => effect.raiseError(error)
            case Canceled()       => effect.raiseError(new CancellationException("effect log store has been canceled"))
          })
        )

    val res = group
      .sliding(config.maxOpenLogs, config.maxOpenLogs)
      .map { chunk =>
        prepareLogs(chunk)
          .flatMap(writeBatches)
          .flatMap(results =>
            effect.delay(results.foreach { case AppendResult(process, lastSeq) =>
              lastSeqs(process) = lastSeq
              raiseHighest(lastSeq)
            })
          )
      }
      .toList

    Monad.sequenceDiscard(res)
  }

  /** Runs on a fiber of its own, so it touches only `log`: it appends the batch's records, then syncs once. */
  private def append(log: EffectLog, batch: Batch): F[AppendResult] = effect.delay {
    batch.entries.foreach(entry => log.append(entry).get)
    log.sync().get
    AppendResult(batch.process, batch.entries.last.key.deliverySeq)
  }

  private def getOrCreateLog(process: String): EffectLog =
    val exists = logs.contains(process)
    val log    = logs.getOrElseUpdate(process, newLog(process, directory.resolve(FileUtils.processId(process))))
    active.put(process, log)
    if !exists then log.init()
    log

  private def newLog(process: String, logDirectory: Path): EffectLog =
    new EffectLog(
      process,
      Log.Config(
        dataDir = logDirectory,
        maxSegmentSize = config.maxSegmentBytes,
        durability = config.durability,
        maxEntrySize = config.maxEntryBytes,
        sealOnStart = false
      ),
      clock
    )

  private def raiseHighest(seq: Long): Unit =
    highestSeq = Some(highestSeq.fold(seq)(Math.max(_, seq)))

  private def range(entries: List[EffectEntry]): Option[SeqRange] =
    if entries.nonEmpty then Some(SeqRange(entries.head.key.deliverySeq, entries.last.key.deliverySeq))
    else Option.empty

  class EffectOutcomes(log: EffectLog) {
    private val outcomes: mutable.Map[EffectKey, EffectOutcome]           = mutable.Map.empty
    private val segments: ListBuffer[(SeqRange, () => List[EffectEntry])] = ListBuffer.empty
    var lastSeq                                                           = -1L

    {
      log.readFooters().foreach { (path, footer) =>
        segments.append(
          (SeqRange(footer.footer.minSeq, footer.footer.maxSeq), () => log.readSegment(path).get.entries)
        )
      }
      val active = log.readActive()
      range(active).foreach(range => segments.append((range, () => active)))
    }

    val maxSeq: Long = segments.lastOption.fold(-1L)((range, _) => range.maxSeq)

    def get(key: EffectKey): Option[EffectOutcome] = synchronized {
      val seq = key.deliverySeq
      require(seq >= lastSeq, s"out of order seq. $seq should be >= $lastSeq")
      lastSeq = seq
      val started = segments.takeWhile((range, _) => range.minSeq <= seq)
      if (started.nonEmpty) {
        segments.remove(0, started.size)
        outcomes.filterInPlace((recorded, _) => recorded.deliverySeq >= seq)
        started.foreach { (range, entries) =>
          if (range.maxSeq >= seq) {
            logger.debug(s"reading range=$range for $seq")
            entries().foreach(e => outcomes.put(e.key, e.outcome))
          }
        }
      }
      outcomes.get(key)
    }

  }

object EffectStore:

  // TODO dedicated async pool for log blocking ops

  private case class Batch(process: String, entries: Vector[EffectEntry])
  private case class AppendResult(process: String, lastSeq: Long)

  /** A map in access order that holds at most `capacity` entries: a put past it removes the least recently put or read
    * entry and passes it to `onEvict`.
    */
  final private class LRU[K, V](capacity: Int, onEvict: (K, V) => Unit)
      extends java.util.LinkedHashMap[K, V](16, 0.75f, true):

    override protected def removeEldestEntry(eldest: java.util.Map.Entry[K, V]): Boolean =
      val evict = size() > capacity
      if evict then onEvict(eldest.getKey, eldest.getValue)
      evict
