package io.parapet.journal.effect

import io.parapet.Codec
import io.parapet.exceptions.RecordedEffectException
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import java.io.IOException
import java.util.HexFormat

/** The stored format of an effect record, and the failure data a recorded failure keeps. */
class EffectRecordSpec extends AnyFunSuite:

  private val codec = summon[Codec[EffectEntry]]
  private val hex   = HexFormat.of()

  private val suspendKey = EffectKey(7L, List(PathSegment(1, PathSegment.Kind.Suspend)))
  // seq 7, one segment: id 1, kind Suspend (ordinal 0)
  private val suspendKeyHex = "0000000000000007" + "00000001" + "00000001" + "00000000"

  // A change here is a change to records already stored: cases are only appended, fields not changed in place.
  test("a record encodes to fixed bytes, for each case of the outcome") {
    val success = EffectEntry(suspendKey, EffectOutcome.Success(Array[Byte](1, 2)))
    hex.formatHex(codec.encode(success).get) shouldBe
      suspendKeyHex + "00000000" + "00000002" + "0102"

    val failure =
      EffectEntry(suspendKey, EffectOutcome.Failure(FailureData("java.io.IOException", Some("disk"), Nil, None)))
    hex.formatHex(codec.encode(failure).get) shouldBe
      suspendKeyHex + "00000001" +
      "00000013" + hex.formatHex("java.io.IOException".getBytes("UTF-8")) + // type
      "01" + "00000004" + hex.formatHex("disk".getBytes("UTF-8")) +         // message
      "00000000" +                                                          // no frames
      "00"                                                                  // no cause

    val cancelled = EffectEntry(suspendKey, EffectOutcome.Cancelled())
    hex.formatHex(codec.encode(cancelled).get) shouldBe suspendKeyHex + "00000002"

    val nested = EffectEntry(
      EffectKey(9L, List(PathSegment(2, PathSegment.Kind.Async), PathSegment(1, PathSegment.Kind.RaceRight))),
      EffectOutcome.Cancelled()
    )
    hex.formatHex(codec.encode(nested).get) shouldBe
      "0000000000000009" + "00000002" + "00000002" + "00000001" + "00000001" + "00000004" + "00000002"
  }

  test("a record decodes to what was encoded") {
    val frame  = new StackTraceElement("app", "mod", "1.0", "a.B", "run", "B.scala", 12)
    val data   = FailureData("java.io.IOException", None, List(frame), Some(FailureData("x.Y", Some("y"), Nil, None)))
    val record = EffectEntry(suspendKey, EffectOutcome.Failure(data))

    codec.decode(codec.encode(record).get).get shouldBe record

    val success = codec.decode(codec.encode(EffectEntry(suspendKey, EffectOutcome.Success(Array[Byte](3)))).get).get
    success.key shouldBe suspendKey
    success.outcome match
      case EffectOutcome.Success(bytes) => bytes.toVector shouldBe Vector[Byte](3)
      case other                        => fail(s"expected a success, got $other")
  }

  test("failure data keeps the type, message, frames and causes") {
    val cause = new IllegalStateException("inner")
    val error = new IOException("outer", cause)

    val data = FailureData.of(error)

    data.exceptionType shouldBe "java.io.IOException"
    data.message shouldBe Some("outer")
    data.stackTrace shouldBe error.getStackTrace.toList
    data.cause.map(_.exceptionType) shouldBe Some("java.lang.IllegalStateException")
    data.cause.flatMap(_.message) shouldBe Some("inner")
    data.cause.flatMap(_.cause) shouldBe None
    FailureData.of(new RuntimeException()).message shouldBe None
  }

  test("failure data ends a cycle of causes at a cause already seen") {
    val first  = new RuntimeException("first")
    val second = new RuntimeException("second", first)
    first.initCause(second)

    val data = FailureData.of(first)

    data.message shouldBe Some("first")
    data.cause.flatMap(_.message) shouldBe Some("second")
    data.cause.flatMap(_.cause) shouldBe None
  }

  test("failure data keeps at most 32 causes, counted from the outer exception") {
    val outer = (1 to 40).foldLeft(new RuntimeException("0"))((inner, n) => new RuntimeException(n.toString, inner))

    val chain =
      Iterator.iterate(Option(FailureData.of(outer)))(_.flatMap(_.cause)).takeWhile(_.isDefined).flatten.toList

    chain.size shouldBe 1 + FailureData.MaxCauses
    chain.head.message shouldBe Some("40")
    chain.last.message shouldBe Some("8")
    chain.last.cause shouldBe None
  }

  test("the recorded exception carries the recorded type, message, frames and converted causes") {
    val frame = new StackTraceElement("a.B", "run", "B.scala", 12)
    val data  =
      FailureData("java.io.IOException", Some("disk full"), List(frame), Some(FailureData("x.Y", None, Nil, None)))

    val exception = RecordedEffectException.toException(data)

    exception.exceptionType shouldBe "java.io.IOException"
    exception.getMessage shouldBe "disk full"
    exception.getStackTrace.toList shouldBe List(frame)
    exception.toString shouldBe "RecordedEffectException(java.io.IOException: disk full)"
    exception.getCause match
      case cause: RecordedEffectException =>
        cause.exceptionType shouldBe "x.Y"
        cause.getMessage shouldBe null
        cause.getCause shouldBe null
        cause.toString shouldBe "RecordedEffectException(x.Y)"
      case other => fail(s"expected a converted cause, got $other")
  }
