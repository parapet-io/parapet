package io.parapet.journal

import io.parapet.journal.effect.EffectKey
import io.parapet.{Codec, ProcessRef}

/** A record of the delivery journal. All records share one numbering: a record is created with
  * [[JournalEntry.UnknownSeq]], and the recorder gives it its `seq` when it is admitted.
  */
sealed trait JournalEntry derives Codec:
  def seq: Long

object JournalEntry {

  /** The `seq` of a record that is not admitted yet. */
  val UnknownSeq: Long = -1

  // Cases are encoded by ordinal, so new cases are only appended.

  /** An event sent to a replayable process, stored before it goes into the mailbox. Its `seq` is the number of the
    * delivery.
    *
    * @param id
    *   identity of the source envelope
    * @param sender
    *   the originating process
    * @param receiver
    *   the addressed process
    * @param cause
    *   id of the envelope that caused this delivery (`0` for none)
    * @param event
    *   the opaque payload produced by the application codec, which owns any version information about it
    * @param processVersion
    *   the [[io.parapet.Process.version]] of `receiver` when the event was stored
    * @param position
    *   the place of the send in its handler  .
    */
  final case class Stored(
      seq: Long,
      id: Long,
      sender: ProcessRef.Unknown,
      receiver: ProcessRef.Unknown,
      cause: Long,
      event: Array[Byte],
      processVersion: Long,
      position: Option[EffectKey]
  ) extends JournalEntry

  /** The handler of delivery `eventSeq` registered `child` under `parent`. Recovery uses it to replay a dynamic process
    * tree in the right order.
    */
  final case class ChildRegistered(
      seq: Long,
      parent: ProcessRef.Unknown,
      child: ProcessRef.Unknown,
      eventSeq: Long
  ) extends JournalEntry

  /** `receiver` handled delivery `eventSeq`: its handler and the forks of the handler completed. A handler that failed
    * or cancelled itself completed too.
    */
  final case class Processed(seq: Long, receiver: ProcessRef.Unknown, eventSeq: Long) extends JournalEntry
}
