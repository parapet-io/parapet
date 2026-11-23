package io.parapet.journal.effect

import io.parapet.ProcessRef
import io.parapet.effect.Monad.*
import io.parapet.effect.{Clock, Effect, Parallel}
import io.parapet.journal.{JournalConfig, JournalDurability}
import io.parapet.journal.log.Log

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.{HexFormat}
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Try

//trait EffectStore[F[_]]:
//  def

/** The effect logs of all processes: one [[EffectLog]] per process, in `<dataDir>/effects/<hex of the process
  * reference>`. A process's log is created when its first record is written.
  *
  * At most `maxOpenLogs` logs hold their open file at a time; the others are released and open it again on their next
  * write. [[open]] runs before the journal's writer starts, [[append]] only on the writer, and [[close]] after the
  * writer stopped, so the logs need no lock. [[maxSeq]] can be read at any time.
  *
  * After a failed append the store must not be used again, except to close it; nothing guards against it.
  */
final class EffectStore[F[_]](config: JournalConfig, clock: Clock = Clock())(using
    effect: Effect[F],
    parallel: Parallel[F]
):
  require(config.maxOpenLogs > 0, s"maxOpenLogs must be positive, got ${config.maxOpenLogs}")

  private val directory = Path.of(config.dataDir).resolve("effects")
  private val hex       = HexFormat.of()

  private val logs = mutable.HashMap.empty[ProcessRef.Unknown, EffectLog]

  // The highest seq written to each log, for the order check.
  private val lastSeqs = mutable.HashMap.empty[ProcessRef.Unknown, Long]
  // The logs that hold their open file, in access order: the least recently written first.
  private val holding = new java.util.LinkedHashMap[ProcessRef.Unknown, EffectLog](16, 0.75f, true)
  // The highest seq in any log, durable under the configured durability.
  @volatile private var highest = Option.empty[Long]

  /** Opens the log of every process that has a directory, registered or not: a valid open file is continued and a
    * damaged one is sealed. Each log is released once its highest `seq` is read.
    */
  def open(): F[Unit] =
    effect.delay {
      if Files.isDirectory(directory) then
        val listing     = Files.list(directory)
        val directories =
          try listing.iterator().asScala.filter(Files.isDirectory(_)).toVector.sorted
          finally listing.close()
        directories.foreach { logDirectory =>
          val process = processOf(logDirectory.getFileName.toString)
          val log     = newLog(process)
          logs(process) = log
          log.init()
          log.maxSeq().foreach { seq =>
            lastSeqs(process) = seq
            raiseHighest(seq)
          }
          log.release().get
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
    effect.delay(highest)

  /** Closes every log, which records a clean stop for each. The first failure is raised after all were tried. */
  def close(): F[Unit] =
    effect.delay {
      val failures = logs.values.toVector.flatMap(log => Try(log.close()).failed.toOption)
      logs.clear()
      holding.clear()
      failures.headOption.foreach { first =>
        failures.tail.foreach(first.addSuppressed)
        throw first
      }
    }

  /** The records of each process, in the order of admission; the processes in the order of their first record. */
  private def split(
      records: Vector[(ProcessRef.Unknown, EffectEntry)]
  ): Vector[(ProcessRef.Unknown, Vector[EffectEntry])] =
    val byProcess = mutable.LinkedHashMap.empty[ProcessRef.Unknown, mutable.ArrayBuffer[EffectEntry]]
    records.foreach((process, entry) => byProcess.getOrElseUpdate(process, mutable.ArrayBuffer.empty) += entry)
    byProcess.iterator.map((process, entries) => process -> entries.toVector).toVector

  /** A log is in delivery order: no record has a `seq` below the one before it, or below the last one written to the
    * log. No program can break this, so a record that does is a bug, and it fails the batch before any of it is
    * written.
    */
  private def checkOrder(byProcess: Vector[(ProcessRef.Unknown, Vector[EffectEntry])]): Unit =
    byProcess.foreach { (process, entries) =>
      val seqs = lastSeqs.get(process).iterator ++ entries.iterator.map(_.key.deliverySeq)
      seqs.sliding(2).foreach {
        case Seq(previous, next) if next < previous =>
          throw new IllegalStateException(
            s"effect records of $process out of delivery order: seq $next after $previous"
          )
        case _ => ()
      }
    }

  /** Writes the records of one group, then syncs the logs it wrote to. */
  private def write(group: Vector[(ProcessRef.Unknown, Vector[EffectEntry])]): F[Unit] =
    effect
      .delay {
        makeRoom(group.map(_._1).toSet)
        group.map { (process, entries) =>
          val log = logs.getOrElseUpdate(process, createLog(process))
          entries.foreach(entry => log.append(entry).get)
          holding.put(process, log)
          lastSeqs(process) = entries.last.key.deliverySeq
          log
        }
      }
      .flatMap { written =>
        sync(written) >> effect.delay(group.foreach((_, entries) => raiseHighest(entries.last.key.deliverySeq)))
      }

  /** Releases the least recently written logs outside `group` until the group's logs fit in `maxOpenLogs`. They were
    * synced with an earlier batch or group, so releasing forces nothing.
    */
  private def makeRoom(group: Set[ProcessRef.Unknown]): Unit =
    val needed = group.count(process => !holding.containsKey(process))
    var excess = holding.size + needed - config.maxOpenLogs
    val held   = holding.entrySet().iterator()
    while excess > 0 && held.hasNext do
      val entry = held.next()
      if !group.contains(entry.getKey) then
        entry.getValue.release().get
        held.remove()
        excess -= 1

  /** Forces the logs at the same time under HostCrash, because forces on different files overlap. */
  private def sync(written: Vector[EffectLog]): F[Unit] =
    config.durability match
      case JournalDurability.HostCrash    => parallel.par(written.map(log => effect.delay(log.sync().get)))
      case JournalDurability.ProcessCrash => effect.pure(())

  /** Creates the log of a process that has none yet, with its open file. */
  private def createLog(process: ProcessRef.Unknown): EffectLog =
    val log = newLog(process)
    log.init()
    log

  private def newLog(process: ProcessRef.Unknown): EffectLog =
    new EffectLog(
      process,
      Log.Config(
        dataDir = directory.resolve(hex.formatHex(process.value.getBytes(UTF_8))),
        maxSegmentSize = config.maxSegmentBytes,
        durability = config.durability,
        maxEntrySize = config.maxEntryBytes,
        sealOnStart = false
      ),
      clock
    )

  private def processOf(directoryName: String): ProcessRef.Unknown =
    ProcessRef(new String(hex.parseHex(directoryName), UTF_8))

  private def raiseHighest(seq: Long): Unit =
    highest = Some(highest.fold(seq)(Math.max(_, seq)))


object EffectStore {
  class LRU[K, V](capacity: Int, onEvict: (K, V) => Unit) extends java.util.LinkedHashMap[K, V] {
    override def removeEldestEntry(eldest: java.util.Map.Entry[K, V]): Boolean = {
      if (size() > capacity) {
        onEvict(eldest.getKey, eldest.getValue)
        true
      } else {
        false
      }
    }
  }
}
