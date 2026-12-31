package io.parapet.snapshot

/** Snapshotting / recovery configuration (see `dev-docs/snapshot.md`).
  *
  * @param enabled
  *   master switch. When on, the runtime periodically snapshots [[Snapshotable]] processes to `dataDir` as they run.
  * @param dataDir
  *   directory holding the per-process snapshot files; must survive restarts for recovery to be useful.
  * @param maxEventsPerSnapshot
  *   a process is snapshotted at least every this many events. Bounds how many events a restart has to replay.
  * @param maxSnapshotIntervalMillis
  *   a process with changes is snapshotted when this much time has passed since its last snapshot, also when it gets no
  *   more events. Without the journal, a crash or a stop loses the changes made since the last snapshot. `0` turns it
  *   off: then only `maxEventsPerSnapshot` counts, and a process with fewer events gets no snapshot.
  * @param queueCapacity
  *   capacity of the background snapshot-writer queue; a snapshot enqueued when it is full is dropped (best-effort).
  */
final case class SnapshotConfig(
    enabled: Boolean = false,
    dataDir: String = "parapet-snapshots",
    maxEventsPerSnapshot: Int = 1000,
    maxSnapshotIntervalMillis: Long = 10000,
    queueCapacity: Int = 1024
)

object SnapshotConfig:
  val disabled: SnapshotConfig = SnapshotConfig()
