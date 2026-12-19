package io.parapet

/** Opts a process into recording and replay of its business deliveries and supported effect outcomes.
  *
  * Delivery recovery requires a [[Codec]] for the process's complete input protocol. When effect journaling is enabled,
  * each journal-aware operation must provide a [[Codec]] for its recorded outcome. An operation without the required
  * codec fails before execution.
  *
  * A delivery is replayed only by the [[Process.version]] that recorded it.
  */
trait Replayable
