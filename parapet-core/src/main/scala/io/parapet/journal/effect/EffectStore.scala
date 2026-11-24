package io.parapet.journal.effect

import io.parapet.ProcessRef
import io.parapet.effect.Monad.*
import io.parapet.effect.Outcome.{Canceled, Failed, Succeeded}
import io.parapet.effect.{Clock, Effect, Monad, Parallel}
import io.parapet.journal.{FileUtils, JournalConfig}
import io.parapet.journal.effect.EffectStore.*
import io.parapet.journal.log.Log

import java.nio.file.{Files, Path}
import scala.collection.mutable
import scala.concurrent.CancellationException
import scala.jdk.CollectionConverters.*
import scala.util.Try

//trait EffectStore[F[_]]:
//  def

/** The effect logs of all processes: one [[EffectLog]] per process, in `<dataDir>/effects/<process ID>`, where the ID
  * is [[FileUtils.processId]] of the process's reference. A process's log is created when its first record is written.
  * Inside, a process is the value of its reference, which is also the header of its log's segments.
  *
  * At most `maxOpenLogs` logs hold their open file at a time; writing to one more releases the least recently written,
  * which opens its file again on its next write. [[open]] runs before the journal's writer starts, [[append]] only on
  * the writer, and [[close]] after the writer stopped, so the logs need no lock. [[maxSeq]] can be read at any time.
  *
  * After a failed append the store must not be used again, except to close it; nothing guards against it.
  */
final class EffectStore[F[_]](config: JournalConfig, clock: Clock = Clock())(using
    effect: Effect[F],
    parallel: Parallel[F]
):
  require(config.maxOpenLogs > 0, s"maxOpenLogs must be positive, got ${config.maxOpenLogs}")

  private val directory = Path.of(config.dataDir).resolve("effects")

  // Every log, by its process.
  private val logs = mutable.HashMap.empty[String, EffectLog]

  // The highest seq written to each log, for the order check.
  private val lastSeqs = mutable.HashMap.empty[String, Long]

  // The logs that hold their open file, the least recently written first.
  private val active = new LRU[String, EffectLog](config.maxOpenLogs, (_, log) => log.release().get)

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
            log.maxSeq().foreach { seq =>
              lastSeqs(process) = seq
              raiseHighest(seq)
            }
            log.release().get
          }
        }
    }

  /** Writes a batch. It splits the batch by process, keeping the order of admission inside each, and checks that each
    * log stays in delivery order. Then it writes the logs in groups of at most `maxOpenLogs`, and syncs each group's
    * logs at the same time; it completes when the last sync returns. A failure is terminal.
    */
  def append(records: Vector[(ProcessRef.Unknown, EffectEntry)]): F[Unit] =
    effect.suspend {
      val byProcess = split(records)
      checkOrder(byProcess)
      byProcess.grouped(config.maxOpenLogs).foldLeft(effect.pure(())) { (written, group) =>
        written >> write(group)
      }
    }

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

    val writeBatch   = (batch: Batch) => effect.start(append(batch.process, batch.entries))
    val writeBatches = (batches: Vector[Batch]) =>
      Monad.sequence(
        batches
          .map(writeBatch)
          .map(fa =>
            fa.flatMap(_.join.flatMap {
              case Succeeded(value) => effect.pure(value)
              case Failed(error)    => effect.raiseError(error)
              case Canceled() => effect.raiseError(new CancellationException("effect log store has been canceled"))
            })
          )
      )

    val prepareLogs = (batches: Vector[Batch]) =>
      effect.delay {
        batches.foreach(b => getOrCreateLog(b.process))
      }

    val res = group
      .sliding(config.maxOpenLogs)
      .map { chunk =>
        prepareLogs(chunk) >> writeBatches(chunk).flatMap(results =>
          effect.delay(results.foreach { case AppendResult(process, lasSeq) =>
            lastSeqs(process) = lasSeq
            raiseHighest(lasSeq)
          })
        )
      }
      .toList

    Monad.sequenceDiscard(res)
  }

  private def append(process: String, entries: Vector[EffectEntry]): F[AppendResult] = effect.delay {
    val log = active.get(process)
    require(log != null, s"log[${process}] is not active")
    entries.foreach { entry =>
      log.append(entry).get
      log.sync().get
    }
    AppendResult(process, entries.last.key.deliverySeq)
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

object EffectStore:

  // TODO dedicated async pool for log blocking ops

  private case class Batch(process: String, entries: Vector[EffectEntry])
  private case class AppendResult(process: String, lasSeq: Long)

  /** A map in access order that holds at most `capacity` entries: a put past it removes the least recently put or read
    * entry and passes it to `onEvict`.
    */
  final private class LRU[K, V](capacity: Int, onEvict: (K, V) => Unit)
      extends java.util.LinkedHashMap[K, V](16, 0.75f, true):

    override protected def removeEldestEntry(eldest: java.util.Map.Entry[K, V]): Boolean =
      val evict = size() > capacity
      if evict then onEvict(eldest.getKey, eldest.getValue)
      evict
