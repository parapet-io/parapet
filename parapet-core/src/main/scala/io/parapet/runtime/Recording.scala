package io.parapet.runtime

import io.parapet.journal.effect.EffectKey

/** How interpreted code treats the operations a replayable process records. The interpreter passes it down to nested
  * programs; a branch's counter is not part of it, because it is the state of a running branch and stays private to the
  * interpreter.
  */
enum Recording:

  def key: Option[EffectKey] =
    this match
      case Branch(prefix) => Option(prefix)
      case Off            => Option.empty

  /** Operations are recorded under this branch: the delivery's `seq` and the path prefix. */
  case Branch(prefix: EffectKey)

  /** Nothing is recorded: operations run as in a process that is not replayable. An event that is not journaled, such
    * as a lifecycle event, has no `seq` to record under, so its handler runs under it.
    */
  case Off
