package io.parapet.journal.effect

import io.parapet.Codec

// Cases are encoded by ordinal, so new cases are only appended.
sealed trait EffectOutcome derives Codec

object EffectOutcome:
  case class Success(result: Array[Byte]) extends EffectOutcome
  case class Failure(data: FailureData)   extends EffectOutcome
  case class Cancelled()                  extends EffectOutcome
