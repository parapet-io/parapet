package io.parapet.effect
import io.parapet.dsl.Dsl.DslF

trait Cancellable[F[_]] {

  def cancel: DslF[F, Unit]

}
