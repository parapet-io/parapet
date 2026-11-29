package io.parapet.journal.effect

import io.parapet.Codec
import io.parapet.effect.Outcome
import io.parapet.exceptions.RecordedEffectException

import scala.util.Try
import io.parapet.journal.effect.FailureData.given

import java.nio.ByteBuffer

object Codecs {

  private[parapet] object ThrowableCodec extends Codec[Throwable]:
    private val failureDataCodec                            = summon[Codec[FailureData]]
    override def encode(value: Throwable): Try[Array[Byte]] =
      failureDataCodec.encode(FailureData.of(value))

    override def decode(buff: ByteBuffer): Try[Throwable] =
      failureDataCodec.decode(buff).map(f => RecordedEffectException.toException(f))

  given Codec[Throwable] = ThrowableCodec

  given [A: Codec]: Codec[Outcome[A]] = Codec.derived[Outcome[A]]

}
