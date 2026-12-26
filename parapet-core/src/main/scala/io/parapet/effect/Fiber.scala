package io.parapet.effect

import io.parapet.dsl.Dsl
import io.parapet.dsl.Dsl.{DslF, WithDsl}

/** Handle to a forked, concurrently-running [[Dsl]] computation.
  *
  * Returned from [[Dsl.FlowOps.fork]]. Use [[join]] to await its result, or [[cancel]] to stop it before completion.
  */
trait Fiber[F[_], A] extends Cancellable[F]:
  /** Suspends until the fiber completes and returns its terminal outcome. */
  def join: DslF[F, Outcome[A]]

  /** Requests cancellation. Idempotent. */
  def cancel: DslF[F, Unit]

/** [[Fiber]] implementations. */
object Fiber:
  /** A real concurrent [[Fiber]] backed by an [[EffectFiber]] from the underlying effect runtime.
    *
    * `join` and `cancel` record nothing: in a replayable process the fork records how it ended at its own key, and
    * `join` returns that outcome.
    */
  // TODO move to runtime package
  final class RuntimeFiber[F[_], A](fiber: EffectFiber[F, A]) extends Fiber[F, A] with WithDsl[F]:
    import dsl.*

    def join: DslF[F, Outcome[A]] =
      unrecorded(suspend(fiber.join))

    def cancel: DslF[F, Unit] =
      unrecorded(suspend(fiber.cancel))

  final class PureFiber[F[_], A](outcome: Outcome[A]) extends Fiber[F, A] with WithDsl[F]:

    import dsl.*

    def join: DslF[F, Outcome[A]] =
      eval(outcome)

    def cancel: DslF[F, Unit] =
      unit

  /** A trivial fiber that wraps an already-known value; used by the `Id` interpreter where fork is degenerate.
    */
  final class IdFiber[A](value: A) extends Fiber[[x] =>> x, A] with WithDsl[[x] =>> x]:
    import dsl.*

    def join: DslF[[x] =>> x, Outcome[A]] =
      pure(Outcome.Succeeded(value))

    def cancel: DslF[[x] =>> x, Unit] =
      unit
