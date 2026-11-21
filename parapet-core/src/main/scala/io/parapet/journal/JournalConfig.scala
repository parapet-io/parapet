package io.parapet.journal

import java.util.concurrent.TimeUnit
import scala.concurrent.duration.FiniteDuration

/** Controls the storage guarantee acknowledged by a successful journal append. */
enum JournalDurability:
  /** File data and metadata are forced before append completion. */
  case HostCrash

  /** Append completes when the operating system has accepted the bytes into its page cache. */
  case ProcessCrash

/** Tuning for [[DeliveryJournal]].
  *
  * @param enabled
  *   whether deliveries are recorded to the journal; off by default.
  * @param dataDir
  *   directory holding the journal segment files.
  * @param batchSize
  *   maximum entries in a buffered batch.
  * @param writeMode
  *   whether delivery admission waits for the configured storage guarantee.
  * @param flushInterval
  *   how long the writer waits for work before it writes a buffered batch that is not full, one second by default; it
  *   matters only in [[Recorder.WriteMode.Buffered]] mode. A crash then loses about one interval of deliveries. None:
  *   such a batch is written only when it fills, on flush or on close, so a crash in a quiet application loses up to
  *   one batch.
  * @param durability
  *   storage guarantee acknowledged by each journal append.
  * @param maxSegmentBytes
  *   target size at which the active journal file is sealed and rotated.
  * @param maxEntryBytes
  *   maximum encoded size accepted for one delivery.
  */
final case class JournalConfig(
    enabled: Boolean = false,
    dataDir: String = "parapet-journal",
    batchSize: Int = JournalConfig.DefaultBatchSize,
    writeMode: Recorder.WriteMode = Recorder.WriteMode.Buffered,
    flushInterval: Option[FiniteDuration] = Some(JournalConfig.DefaultFlushInterval),
    durability: JournalDurability = JournalDurability.HostCrash,
    maxSegmentBytes: Long = JournalStoreLocal.DefaultMaxSegmentBytes,
    maxEntryBytes: Int = JournalStoreLocal.DefaultMaxEntryBytes
)

object JournalConfig:
  val DefaultBatchSize: Int = 1024

  val DefaultFlushInterval: FiniteDuration = FiniteDuration(1L, TimeUnit.SECONDS)

  val default: JournalConfig = JournalConfig()
