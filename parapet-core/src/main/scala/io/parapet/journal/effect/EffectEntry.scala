package io.parapet.journal.effect

import io.parapet.Codec

case class EffectEntry(key: EffectKey, outcome: EffectOutcome) derives Codec
