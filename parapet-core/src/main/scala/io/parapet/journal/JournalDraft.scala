package io.parapet.journal

import io.parapet.ProcessRef

/** A delivery to record.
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
  *   the opaque payload produced by the application codec
  * @param processVersion
  *   the [[io.parapet.Process.version]] of `receiver`
  */
@deprecated
// delete it. DeliveryJournal can use JournalEntry directly
final private[parapet] case class JournalDraft(
    id: Long,
    sender: ProcessRef.Unknown,
    receiver: ProcessRef.Unknown,
    cause: Long,
    event: Array[Byte],
    processVersion: Long,
    kind: JournalEntry.Kind = JournalEntry.Kind.Event
)
