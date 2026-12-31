package io.parapet.journal

import io.parapet.Codec

import java.nio.ByteBuffer
import java.util.zip.CRC32

/** The on-disk byte layout of a [[JournalEntry]].
  *
  * Layout:
  * {{{
  * [magic "PJRN": Int][format version: Short]
  * [payload length: Int][payload][crc32(payload): Int]
  *
  * payload = the entry, encoded by its [[Codec]]
  * }}}
  */
object JournalEntryBinaryFormat:

  /** A blob that cannot be decoded. */
  final class CorruptEntryException(message: String) extends RuntimeException(message)

  private val Magic: Int           = 0x504a524e // "PJRN"
  private val FormatVersion: Short = 1

  private val MagicSize    = java.lang.Integer.BYTES
  private val VersionSize  = java.lang.Short.BYTES
  private val IntSize      = java.lang.Integer.BYTES
  private val ChecksumSize = java.lang.Integer.BYTES
  private val HeaderSize   = MagicSize + VersionSize

  /** Encodes one entry to a self-contained blob. */
  def encode(entry: JournalEntry): Array[Byte] =
    val payload = encodePayload(entry)
    val buf     = ByteBuffer.allocate(HeaderSize + IntSize + payload.length + ChecksumSize)
    buf.putInt(Magic)
    buf.putShort(FormatVersion)
    buf.putInt(payload.length)
    buf.put(payload)
    buf.putInt(crc32(payload))
    buf.array()

  /** Encodes a batch as the concatenation of per-entry blobs. */
  def encodeBatch(entries: Seq[JournalEntry]): Array[Byte] =
    val parts = entries.map(encode)
    val out   = ByteBuffer.allocate(parts.foldLeft(0)(_ + _.length))
    parts.foreach(out.put)
    out.array()

  /** Decodes a single-entry blob. */
  def decode(bytes: Array[Byte]): JournalEntry =
    val buf   = ByteBuffer.wrap(bytes)
    val entry = readEntry(buf)
    check(!buf.hasRemaining, "trailing bytes after entry")
    entry

  /** Decodes every entry in a batch blob, in stored order. */
  def decodeBatch(bytes: Array[Byte]): Vector[JournalEntry] =
    val buf     = ByteBuffer.wrap(bytes)
    val entries = Vector.newBuilder[JournalEntry]
    while buf.hasRemaining do entries += readEntry(buf)
    entries.result()

  private def readEntry(buf: ByteBuffer): JournalEntry =
    check(buf.remaining() >= HeaderSize, "truncated header")
    check(buf.getInt() == Magic, "not a journal entry (bad magic)")
    val version = buf.getShort()
    check(version == FormatVersion, s"unsupported format version: $version")
    val payload = readBytes(buf, "payload")
    check(crc32(payload) == readInt(buf, "payload checksum"), "payload checksum mismatch")
    decodePayload(payload)

  private def encodePayload(entry: JournalEntry): Array[Byte] =
    summon[Codec[JournalEntry]].encode(entry).get

  private def decodePayload(bytes: Array[Byte]): JournalEntry =
    summon[Codec[JournalEntry]]
      .decode(bytes)
      .fold(error => throw new CorruptEntryException(s"invalid payload: $error"), identity)

  /** Reads a `[length: Int][bytes]` chunk, bounds-checking the length before allocating. */
  private def readBytes(buf: ByteBuffer, name: String): Array[Byte] =
    val length = readInt(buf, s"$name length")
    check(length >= 0 && length <= buf.remaining(), s"truncated $name")
    val bytes = new Array[Byte](length)
    buf.get(bytes)
    bytes

  private def readInt(buf: ByteBuffer, name: String): Int =
    check(buf.remaining() >= IntSize, s"truncated $name")
    buf.getInt()

  // getValue returns Long only because Java lacks an unsigned int; the checksum itself is 32 bits
  private def crc32(bytes: Array[Byte]): Int =
    val crc = new CRC32()
    crc.update(bytes)
    crc.getValue.toInt

  private def check(condition: Boolean, message: => String): Unit =
    if !condition then throw new CorruptEntryException(message)
