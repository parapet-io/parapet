package io.parapet.journal

import io.parapet.{Event, ProcessRef}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

class JournalEntryBinaryFormatSpec extends AnyFunSuite:

  private val sender   = ProcessRef[Event]("journal-spec/sender a") // fs/UTF-8-exercising refs
  private val receiver = ProcessRef[Event]("journal-spec/receiver b")

  private def entry(
      seq: Long,
      id: Long = 0L,
      cause: Long = 0L,
      event: String = "event",
      processVersion: Long = 1L
  ): JournalEntry =
    JournalEntry.Stored(
      seq,
      id,
      sender,
      receiver,
      cause,
      event.getBytes(UTF_8),
      processVersion,
      position = None
    )

  private def sameAs(a: JournalEntry, b: JournalEntry): Unit =
    (a, b) match
      case (a: JournalEntry.Stored, b: JournalEntry.Stored) =>
        a.event.toVector shouldBe b.event.toVector
        // Arrays are compared by reference, so the rest is compared with the same array on both sides.
        a.copy(event = b.event) shouldBe b
        ()
      case _ =>
        a shouldBe b
        ()

  test("encode/decode round-trips one entry") {
    val original = entry(seq = 42L, id = 99L, cause = 7L, event = "hello", processVersion = 5L)
    sameAs(JournalEntryBinaryFormat.decode(JournalEntryBinaryFormat.encode(original)), original)
  }

  test("round-trips the records that hold no event") {
    val registered = JournalEntry.ChildRegistered(2L, parent = sender, child = receiver, eventSeq = 1L)
    val processed  = JournalEntry.Processed(3L, sender, eventSeq = 1L)
    sameAs(JournalEntryBinaryFormat.decode(JournalEntryBinaryFormat.encode(registered)), registered)
    sameAs(JournalEntryBinaryFormat.decode(JournalEntryBinaryFormat.encode(processed)), processed)
  }

  test("round-trips an empty event payload") {
    val original = entry(1L, event = "")
    sameAs(JournalEntryBinaryFormat.decode(JournalEntryBinaryFormat.encode(original)), original)
  }

  test("an unknown format version is rejected") {
    val blob   = JournalEntryBinaryFormat.encode(entry(1L))
    val header = ByteBuffer.wrap(blob)
    header.putShort(4, (header.getShort(4) + 1).toShort) // the version follows the 4-byte magic
    val error = the[JournalEntryBinaryFormat.CorruptEntryException] thrownBy JournalEntryBinaryFormat.decode(blob)
    error.getMessage should include("unsupported format version")
  }

  test("encodeBatch/decodeBatch round-trips every entry in order") {
    val entries = Vector(entry(1L), entry(2L, cause = 1L), entry(3L, cause = 2L, event = "third"))
    val decoded = JournalEntryBinaryFormat.decodeBatch(JournalEntryBinaryFormat.encodeBatch(entries))
    decoded.map(_.seq) shouldBe Vector(1L, 2L, 3L)
    decoded.zip(entries).foreach((d, o) => sameAs(d, o))
  }

  test("decodeBatch of an empty batch is empty") {
    JournalEntryBinaryFormat.decodeBatch(JournalEntryBinaryFormat.encodeBatch(Vector.empty)) shouldBe empty
  }

  test("a foreign blob is rejected by magic") {
    val error = the[JournalEntryBinaryFormat.CorruptEntryException] thrownBy
      JournalEntryBinaryFormat.decode("not a journal entry".getBytes(UTF_8))
    error.getMessage should include("magic")
  }

  test("a truncated blob is rejected") {
    val blob = JournalEntryBinaryFormat.encode(entry(1L))
    a[JournalEntryBinaryFormat.CorruptEntryException] should be thrownBy
      JournalEntryBinaryFormat.decode(blob.take(blob.length - 4)) // drop the checksum
  }

  test("a flipped payload byte fails the checksum") {
    val blob = JournalEntryBinaryFormat.encode(entry(1L, event = "state"))
    blob(blob.length - 6) = (blob(blob.length - 6) ^ 0xff).toByte // inside the payload
    val error = the[JournalEntryBinaryFormat.CorruptEntryException] thrownBy JournalEntryBinaryFormat.decode(blob)
    error.getMessage should include("checksum")
  }

  test("decode rejects trailing bytes after one entry") {
    val blob = JournalEntryBinaryFormat.encode(entry(1L))
    a[JournalEntryBinaryFormat.CorruptEntryException] should be thrownBy
      JournalEntryBinaryFormat.decode(blob :+ 0.toByte)
  }
