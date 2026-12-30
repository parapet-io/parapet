package io.parapet.journal

import io.parapet.journal.effect.EffectKey
import io.parapet.{Codec, ProcessRef}

import java.nio.ByteBuffer
import scala.util.Try



sealed trait JournalEntry derives Codec:
  def seq: Long

object JournalEntry {

  val UnknowSeq: Long = -1

  case class Stored(seq: Long, id:Long, sender: ProcessRef.Unknown, receiver: ProcessRef.Unknown,
                    cause:Long, event: Array[Byte], processVersion:Long, position: Option[EffectKey]) extends JournalEntry

//  case class ChildRegistered(seq: Long, parent, child, position: Option[EffectKey])

  case class Processed(seq: Long, receiver:ProcessRef.Unknown, eventSeq:Long) extends JournalEntry

//  case class Dropped(seq: Long, receiver, eventSeq) extends JournalEntry


  /** Runtime record routing, independent of application payload formats. */
  enum Kind(val id: Int):
    case Event        extends Kind(0)
    case Registration extends Kind(1)

  object Kind {
    def fromId(id: Int): Kind = id match {
      case 0 => Kind.Event
      case 1 => Kind.Registration
      case _ => throw new IllegalArgumentException(s"unknown journal entry kind: $id")
    }

    given Codec[Kind] with {
      def encode(value: Kind): Try[Array[Byte]] = summon[Codec[Int]].encode(value.id)
      def decode(buffer: ByteBuffer): Try[Kind] = Try(fromId(buffer.getInt()))
    }
  }
}
