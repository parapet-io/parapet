package io.parapet.snapshot

import io.parapet.ProcessRef

/** A captured process state.
  */
final case class Snapshot(metadata: Snapshot.Metadata, data: Array[Byte])

object Snapshot {

  /** Snapshot metadata.
    *
    * @param processRef
    *   the process this snapshot belongs to.
    * @param id
    *   unique snapshot id.
    * @param parentId
    *   the process's previous snapshot. `0` for a process's first snapshot.
    * @param seq
    *   the `seq` of the last journaled delivery folded into this state, so recovery replays only the entries after it;
    *   `0` when the state includes none. Deliveries that are not journaled have no `seq`.
    * @param createdAt
    *   creation time
    * @param processVersion
    *   [[io.parapet.Process.version]] of the process when the snapshot was taken
    */
  final case class Metadata(
      processRef: ProcessRef.Unknown,
      id: Long,
      parentId: Long,
      seq: Long,
      createdAt: Long,
      processVersion: Long
  )
}
