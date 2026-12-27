package io.parapet.journal.effect

import io.parapet.ProcessRef
import io.parapet.effect.Effect
import io.parapet.effect.Monad.*
import io.parapet.journal.{JournalConfig, Recorder}

import EffectJournal.*

/** Records the outcomes of effects to an [[EffectStore]]. Handlers admit records to one [[Recorder]] for all effect
  * logs, and its writer is the only thing that writes to a log.
  *
  * In [[Recorder.WriteMode.Buffered]] mode, [[admit]] returns after admission. In [[Recorder.WriteMode.WriteAhead]]
  * mode, it waits for its record and all earlier admissions to be stored. A write failure is terminal and causes every
  * durability waiter and subsequent operation to fail.
  *
  * The store must be open when the journal is created; [[close]] closes it.
  */
final class EffectJournal[F[_]](store: EffectStore[F], config: JournalConfig)(using effect: Effect[F]):

  // The recorder's ids are not used: a record is found by its delivery seq and path.
  private val recorder = Recorder[F, (ProcessRef.Unknown, EffectEntry)](
    new EffectSink[F](store),
    Recorder.Config(
      startId = 0L,
      batchSize = config.batchSize,
      writeMode = config.writeMode,
      flushInterval = config.flushInterval
    )
  )

  /** Admits `entry` to the log of `process` under the configured write mode. */
  private[parapet] def admit(process: ProcessRef.Unknown, entry: EffectEntry): F[Unit] =
    recorder.admit((process, entry)).void

  /** Starts the recorder, which writes admitted records until [[close]]. A journal is started once. */
  private[parapet] def start: F[Unit] = recorder.start

  def getOutcome(processRef: ProcessRef.Unknown, key: EffectKey): F[Option[EffectOutcome]] =
    store.getOutcome(processRef, key)

  /** Whether the log of `processRef`, as boot found it, holds a record of a delivery after `seq`. */
  def hasRecordsAfter(processRef: ProcessRef.Unknown, seq: Long): F[Boolean] =
    store.hasRecordsAfter(processRef, seq)

  /** Writes all records admitted before this call returns. */
  def flush(): F[Unit] = recorder.flush()

  /** The highest delivery `seq` in any effect log, or None when no log holds a record. */
  def maxSeq: F[Option[Long]] = store.maxSeq

  /** Rejects new admissions, writes all admitted records, and closes the recorder, then the store. A journal whose
    * recorder failed leaves the store open, so the stop is not recorded as clean.
    */
  def close(): F[Unit] = recorder.close() >> store.close()

object EffectJournal:

  /** Hands the recorder's batches to the store, in admission order. */
  final private class EffectSink[F[_]](store: EffectStore[F])
      extends Recorder.Sink[F, (ProcessRef.Unknown, EffectEntry)]:

    def append(entries: Vector[Recorder.Entry[(ProcessRef.Unknown, EffectEntry)]]): F[Unit] =
      store.append(entries.map(_.data))
