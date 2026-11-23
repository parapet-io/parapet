package io.parapet.journal.effect

import io.parapet.effect.Clock
import io.parapet.journal.effect.EffectLog.*
import io.parapet.journal.log.{Log, LogCodec}
import io.parapet.{Codec, ProcessRef}

/** The recorded outcomes of one process, in the order of their deliveries; the log does not check the order.
  */
final class EffectLog(process: ProcessRef.Unknown, config: Log.Config, clock: Clock = Clock())
    extends Log[EffectEntry, ProcessRef.Unknown, SeqRange, SeqRange](config, clock):

  override protected def currentCodec: LogCodec[EffectEntry, ProcessRef.Unknown, SeqRange] = Codecs

  override protected def lookupCodec(version: Int): Option[LogCodec[EffectEntry, ProcessRef.Unknown, SeqRange]] =
    Option.when(version == Codecs.version)(Codecs)

  override protected def emptyState: SeqRange = SeqRange(minSeq = Long.MaxValue, maxSeq = 0L)

  override protected def updateState(state: SeqRange, entry: EffectEntry): SeqRange =
    SeqRange(
      minSeq = Math.min(state.minSeq, entry.key.deliverySeq),
      maxSeq = Math.max(state.maxSeq, entry.key.deliverySeq)
    )

  override protected def createHeader(state: SeqRange): ProcessRef.Unknown = process

  override protected def createFooter(state: SeqRange): SeqRange = state

  /** One delivery can fill several segments, so the range can repeat, and the segment ID keeps the name unique. */
  override protected def fileName(segmentId: Long, state: SeqRange): String =
    s"${state.minSeq}-${state.maxSeq}-$segmentId"

  /** The highest delivery `seq` in the log, or None when it holds no record. It is read from the sealed footers and the
    * active segment.
    */
  def maxSeq(): Option[Long] =
    val sealedMax = readFooters().map { case (_, segment) => segment.footer.maxSeq }
    (sealedMax ++ readActive().map(_.key.deliverySeq)).maxOption

object EffectLog:

  /** The lowest and highest delivery `seq` of a segment: its footer, and the state while it is written. */
  final case class SeqRange(minSeq: Long, maxSeq: Long) derives Codec

  private val Codecs: LogCodec[EffectEntry, ProcessRef.Unknown, SeqRange] =
    new LogCodec[EffectEntry, ProcessRef.Unknown, SeqRange]:
      def version: Int                           = 1
      def headerCodec: Codec[ProcessRef.Unknown] = summon[Codec[ProcessRef[?]]]
      def entryCodec: Codec[EffectEntry]         = summon[Codec[EffectEntry]]
      def footerCodec: Codec[SeqRange]           = summon[Codec[SeqRange]]
