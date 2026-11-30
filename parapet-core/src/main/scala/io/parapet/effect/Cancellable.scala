package io.parapet.effect
import io.parapet.dsl.Dsl.DslF

/** Handle to work that can be stopped, such as a job started with [[io.parapet.dsl.Dsl.FlowOps.background]]. */
trait Cancellable[F[_]] {

  /** Stops the work and suspends until it has ended. Does nothing if it has ended already. */
  def cancel: DslF[F, Unit]

}
