package io.parapet.effect

import io.parapet.dsl.Dsl
import io.parapet.dsl.Dsl.{DslF, WithDsl}
import io.parapet.{Codec, CodecAvailability}

/** Handle to a forked, concurrently-running [[Dsl]] computation.
  *
  * Returned from [[Dsl.FlowOps.fork]]. Use [[join]] to await its result, or [[cancel]] to stop it before completion.
  */
trait Fiber[F[_], A]:
  /** Suspends until the fiber completes and returns its terminal outcome. */
  def join: DslF[F, Outcome[A]]

  /** Requests cancellation. Idempotent. */
  def cancel: DslF[F, Unit]

/** [[Fiber]] implementations. */
object Fiber:
  /** A real concurrent [[Fiber]] backed by an [[EffectFiber]] from the underlying effect runtime.
    */
  // TODO move to runtime package
  final class RuntimeFiber[F[_], A](fiber: EffectFiber[F, A], codec: Option[Codec[Outcome[A]]])
      extends Fiber[F, A]
      with WithDsl[F]:
    import dsl.*

    private val codecAvailability: CodecAvailability[Outcome[A]] = codec match {
      case Some(value) => CodecAvailability.Available(value)
      case None        => CodecAvailability.Missing()
    }

    def join: DslF[F, Outcome[A]] =
      suspend(fiber.join)(using codecAvailability)

    def cancel: DslF[F, Unit] =
      unrecorded(suspend(fiber.cancel))

  /** A trivial fiber that wraps an already-known value; used by the `Id` interpreter where fork is degenerate.
    */
  final class IdFiber[A](value: A) extends Fiber[[x] =>> x, A] with WithDsl[[x] =>> x]:
    import dsl.*

    def join: DslF[[x] =>> x, Outcome[A]] =
      pure(Outcome.Succeeded(value))

    def cancel: DslF[[x] =>> x, Unit] =
      unit
