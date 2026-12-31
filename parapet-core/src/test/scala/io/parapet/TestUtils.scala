package io.parapet

import io.parapet.dsl.Dsl.*
import io.parapet.effect.{Effect, EffectFiber, Monad, Outcome, Parallel, Poll}
import io.parapet.runtime.*
import io.parapet.journal.effect.EffectKey
import io.parapet.runtime.Context.ProcessState
import io.parapet.runtime.Orchestrator.SubmissionResult
import io.parapet.runtime.Scheduler.Deliver
import io.parapet.{ParConfig, ProcessRef}

import java.util.concurrent.CancellationException
import scala.collection.mutable.ListBuffer
import scala.concurrent.duration.FiniteDuration

object TestUtils:
  type Id[A] = A

  final private class TestCancellation extends CancellationException("effect canceled")

  given Monad[Id] with
    def pure[A](value: A): A = value

    extension [A](fa: A) def flatMap[B](f: A => B): B = f(fa)

  sealed trait TestIO[+A]:
    def unsafeRun(): A

    final def map[B](f: A => B): TestIO[B] =
      flatMap(value => TestIO.pure(f(value)))

    final def flatMap[B](f: A => TestIO[B]): TestIO[B] =
      TestIO.delay(f(unsafeRun()).unsafeRun())

    final def handleErrorWith[B >: A](f: Throwable => TestIO[B]): TestIO[B] =
      TestIO.delay {
        try unsafeRun()
        catch case error: Throwable => f(error).unsafeRun()
      }

  object TestIO:
    def pure[A](value: A): TestIO[A] =
      new TestIO[A]:
        def unsafeRun(): A = value

    def delay[A](thunk: => A): TestIO[A] =
      new TestIO[A]:
        def unsafeRun(): A = thunk

    def unit: TestIO[Unit] =
      pure(())

    def raiseError[A](error: Throwable): TestIO[A] =
      delay(throw error)

  given Effect[TestIO] with
    def pure[A](value: A): TestIO[A] =
      TestIO.pure(value)

    extension [A](fa: TestIO[A])
      def flatMap[B](f: A => TestIO[B]): TestIO[B] =
        fa.flatMap(f)

      override def map[B](f: A => B): TestIO[B] =
        fa.map(f)

      def handleErrorWith(f: Throwable => TestIO[A]): TestIO[A] =
        fa.handleErrorWith(f)

    def delay[A](thunk: => A): TestIO[A] =
      TestIO.delay(thunk)

    def blocking[A](thunk: => A): TestIO[A] =
      TestIO.delay(thunk)

    def suspend[A](thunk: => TestIO[A]): TestIO[A] =
      TestIO.delay(thunk.unsafeRun())

    def raiseError[A](error: Throwable): TestIO[A] =
      TestIO.raiseError(error)

    def canceled: TestIO[Unit] =
      TestIO.raiseError(new TestCancellation)

    def sleep(duration: FiniteDuration): TestIO[Unit] =
      TestIO.delay(Thread.sleep(duration.toMillis))

    def start[A](fa: TestIO[A]): TestIO[EffectFiber[TestIO, A]] =
      TestIO.delay {
        val outcome =
          try Outcome.Succeeded(fa.unsafeRun())
          catch
            case _: TestCancellation => Outcome.Canceled()
            case error: Throwable    => Outcome.Failed(error)
        new EffectFiber[TestIO, A]:
          def join: TestIO[Outcome[A]] = TestIO.pure(outcome)
          def cancel: TestIO[Unit]     = TestIO.unit
      }

    def startBlocking[A](fa: TestIO[A]): TestIO[EffectFiber[TestIO, A]] =
      start(fa)

    def race[A, B](left: TestIO[A], right: TestIO[B]): TestIO[Either[A, B]] =
      TestIO.delay(Left(left.unsafeRun()))

    def guarantee[A](fa: TestIO[A])(finalizer: TestIO[Unit]): TestIO[A] =
      TestIO.delay {
        try
          val value = fa.unsafeRun()
          finalizer.unsafeRun()
          value
        catch
          case original: Throwable =>
            try finalizer.unsafeRun()
            catch case finalizerError: Throwable => original.addSuppressed(finalizerError)
            throw original
      }

    def onCancel[A](fa: TestIO[A])(finalizer: TestIO[Unit]): TestIO[A] =
      fa

    def uncancellable[A](body: Poll[TestIO] => TestIO[A]): TestIO[A] =
      body(new Poll[TestIO]:
        def apply[B](fa: TestIO[B]): TestIO[B] = fa)

  /** Runs the effects one after another, on the calling thread. */
  given Parallel[TestIO] with
    def par(effects: Seq[TestIO[Unit]]): TestIO[Unit] =
      TestIO.delay(effects.foreach(_.unsafeRun()))

  final class RuntimeFixture:
    val captured: ListBuffer[Envelope] = ListBuffer.empty

    private val scheduler: Scheduler[TestIO] = new Scheduler[TestIO]:
      def start: TestIO[Unit] = TestIO.unit

      def maybeSignal(processState: ProcessState[TestIO], task: Deliver[TestIO]): TestIO[Unit] = TestIO.unit

    val context: Context[TestIO] =
      Context[TestIO](ParConfig.default, EventTransformers.empty).unsafeRun()

    private val orchestrator: Orchestrator[TestIO] = new Orchestrator[TestIO](context):
      override def deliver(envelope: Envelope, position: Option[EffectKey]): TestIO[SubmissionResult] =
        TestIO.delay { captured += envelope; Orchestrator.Ok }

    context.bind(orchestrator).unsafeRun()
    context.bind(scheduler).unsafeRun() // creates the built-in Noop under ProcessRef.NoopRef

    captured.clear() // drop any boot-time envelopes captured by the stub orchestrator

    private val impl = DslInterpreter[TestIO](context)

    def runWithSender[A](
        sender: ProcessRef.Unknown,
        program: DslF[TestIO, A],
        scope: Scope = Scope.empty
    ): A =
      program
        .foldMap(
          impl.interpret(
            sender,
            context.getProcessState(ProcessRef.NoopRef).get,
            scope,
            Recording.Off
          )
        )
        .unsafeRun()

    def run[A](program: DslF[TestIO, A], scope: Scope = Scope.empty): A =
      runWithSender(ProcessRef.UndefinedRef, program, scope)
