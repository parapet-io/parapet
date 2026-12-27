package io.parapet.journal.effect

import io.parapet.Codec
import io.parapet.effect.Clock
import io.parapet.journal.effect.EffectLog.*
import io.parapet.journal.log.{Log, LogCodec, SegmentReader}

import java.nio.channels.FileChannel
import java.nio.file.{Files, Path, StandardOpenOption}
import scala.jdk.CollectionConverters.*

/** The recorded outcomes of one process, in the order of their deliveries; the log does not check the order. Every
  * segment has `process`, the value of the process's reference, in its [[EffectLog.Header]].
  */
final class EffectLog(process: String, config: Log.Config, clock: Clock = Clock())
    extends Log[EffectEntry, Header, Footer, SeqRange](config, clock):

  override protected def currentCodec: LogCodec[EffectEntry, Header, Footer] = Codecs

  override protected def lookupCodec(version: Int): Option[LogCodec[EffectEntry, Header, Footer]] = lookup(version)

  override protected def emptyState: SeqRange = SeqRange(minSeq = Long.MaxValue, maxSeq = 0L)

  override protected def updateState(state: SeqRange, entry: EffectEntry): SeqRange =
    SeqRange(
      minSeq = Math.min(state.minSeq, entry.key.deliverySeq),
      maxSeq = Math.max(state.maxSeq, entry.key.deliverySeq)
    )

  override protected def createHeader(state: SeqRange): Header = Header(process)

  override protected def createFooter(state: SeqRange): Footer = Footer(minSeq = state.minSeq, maxSeq = state.maxSeq)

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

  /** The header of every segment: the value of the process's reference. */
  final case class Header(process: String) derives Codec

  /** The lowest and highest delivery `seq` in a sealed segment. */
  final case class Footer(minSeq: Long, maxSeq: Long) derives Codec

  /** The lowest and highest delivery `seq` in the segment being written. */
  final case class SeqRange(minSeq: Long, maxSeq: Long) {
    def contains(seq: Long): Boolean = minSeq <= seq && seq <= maxSeq
  }

  /** The process whose log is in the directory `dir`, read from a segment header without opening the log: the open
    * file's, or a sealed segment's when the open file has none. None when no file holds a header, so the log holds no
    * record. Must not run while a log has the directory open.
    */
  def processIn(dir: Path): Option[String] =
    val header = Log.readOpenHeader(dir, lookup).orElse {
      val files         = Files.list(dir)
      val sealedSegment =
        try files.iterator().asScala.find(_.getFileName.toString.endsWith(Log.SegmentExtension))
        finally files.close()
      sealedSegment.map { path =>
        val channel = FileChannel.open(path, StandardOpenOption.READ)
        try SegmentReader.readHeader(channel, lookup).header
        finally channel.close()
      }
    }
    header.map(_.process)

  private val Codecs: LogCodec[EffectEntry, Header, Footer] =
    new LogCodec[EffectEntry, Header, Footer]:
      def version: Int                   = 1
      def headerCodec: Codec[Header]     = summon[Codec[Header]]
      def entryCodec: Codec[EffectEntry] = summon[Codec[EffectEntry]]
      def footerCodec: Codec[Footer]     = summon[Codec[Footer]]

  private def lookup(version: Int): Option[LogCodec[EffectEntry, Header, Footer]] =
    Option.when(version == Codecs.version)(Codecs)
