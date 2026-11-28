package io.parapet.runtime

import io.parapet.dsl.Dsl.*
import io.parapet.dsl.{Dsl, FunctionK, ~>}
import io.parapet.effect.Monad.*
import io.parapet.effect.{Deferred, Effect, Fiber}
import io.parapet.exceptions.{RecordedEffectException, RecoveryContractViolation}
import io.parapet.journal.effect.{EffectEntry, EffectKey, EffectOutcome, FailureData, PathSegment}
import io.parapet.runtime.Context.ProcessState
import io.parapet.runtime.Scheduler.{Deliver, ProcessQueueIsFull}
import io.parapet.runtime.Scope
import io.parapet.{Codec, Event, Process, ProcessRef}

import java.util.concurrent.atomic.AtomicInteger
import scala.util.{Failure, Success, Try}

/** Translates parapet [[Dsl.FlowOp]] programs into the user's effect type `F[_]`.
  *
  * The interpreter is the bridge between the abstract DSL and a concrete runtime: every operation in the algebra is
  * mapped to an `F`-effect and all routing/scheduling work goes through the surrounding [[Context]] and [[Scheduler]].
  *
  * Custom interpreters can be plugged in via [[io.parapet.ParApp.interpreter]] for cases such as tracing or recording.
  *
  * The interpreter also carries an immutable [[Scope]] reader context. The scheduler seeds that context from the
  * incoming envelope, `Send` / `Forward` stamp it onto outbound envelopes, [[WithScope]] reads it, and [[MapScope]]
  * interprets a nested program under a derived scope.
  *
  * A [[Recording]] says how the interpreted code treats the operations a replayable process records. The interpreter
  * passes it down to nested programs, together with the counter of the branch they belong to.
  */
object DslInterpreter:
  /** A natural transformation from `FlowOp[F, *]` to `F[*]`. Several overloads adapt the call-site to whatever target
    * identification is convenient (raw ref vs. resolved [[ProcessState]]).
    */
  trait Interpreter[F[_]]:
    /** Interprets ops in the context of `target`, from [[Scope.empty]], outside any journaled delivery. */
    def interpret(sender: ProcessRef.Unknown, target: ProcessRef.Unknown): ([x] =>> FlowOp[F, x]) ~> F

    /** Interprets ops in the context of `target` under `scope`, outside any journaled delivery. */
    def interpret(
        sender: ProcessRef.Unknown,
        target: ProcessRef.Unknown,
        scope: Scope
    ): ([x] =>> FlowOp[F, x]) ~> F

    /** Interprets ops against a known [[ProcessState]] under `scope`, treating recorded operations as `recording` says.
      * Each call starts a branch: under [[Recording.Branch]] its first recorded operation takes number 1.
      */
    def interpret(
        sender: ProcessRef.Unknown,
        processState: ProcessState[F],
        scope: Scope,
        recording: Recording
    ): ([x] =>> FlowOp[F, x]) ~> F

  /** Builds the default [[Impl]] interpreter bound to `context`. */
  def apply[F[_]](context: Context[F])(using effect: Effect[F]): Interpreter[F] =
    Impl(context)

  /** Default [[Interpreter]] implementation. Delegates routing to [[Context.schedule]] and applies any registered
    * [[EventTransformer]] before enqueueing.
    */
  final class Impl[F[_]](context: Context[F])(using effect: Effect[F])
      extends Interpreter[F]
      with com.typesafe.scalalogging.StrictLogging:
    def interpret(sender: ProcessRef.Unknown, target: ProcessRef.Unknown): ([x] =>> FlowOp[F, x]) ~> F =
      interpret(sender, target, Scope.empty)

    def interpret(
        sender: ProcessRef.Unknown,
        target: ProcessRef.Unknown,
        scope: Scope
    ): ([x] =>> FlowOp[F, x]) ~> F =
      val processState = context.getProcessState(target).get
      interpret(sender, processState, scope, Recording.Off)

    def interpret(
        sender: ProcessRef.Unknown,
        processState: ProcessState[F],
        scope: Scope,
        recording: Recording
    ): ([x] =>> FlowOp[F, x]) ~> F =
      interpretIn(sender, processState, scope, recording, new AtomicInteger(0))

    /** Interprets ops in a branch that has started: `counter` holds the last number the branch took. */
    private def interpretIn(
        sender: ProcessRef.Unknown,
        processState: ProcessState[F],
        scope: Scope,
        recording: Recording,
        counter: AtomicInteger
    ): ([x] =>> FlowOp[F, x]) ~> F =
      // A nested program of the same branch: the same recording and the same counter.
      def same(next: Scope): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, next, recording, counter)

      // A body that records nothing. Nothing under Off takes a number, so the counter is never read.
      def off: ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, scope, Recording.Off, counter)

      def refuse[A](reason: String): F[A] =
        effect.raiseError(RecoveryContractViolation(processState.process.ref, reason))

      def branch(kind: PathSegment.Kind): ([x] =>> FlowOp[F, x]) ~> F =
        recording match
          case Recording.Branch(prefix) =>
            interpretIn(
              sender,
              processState,
              scope,
              Recording.Branch(prefix.copy(path = prefix.path :+ PathSegment(counter.incrementAndGet, kind))),
              counter
            )
          case Recording.Off     => off
          case Recording.Refused => same(scope) // todo delete

      def branchFrom(prefix: EffectKey, kind: PathSegment.Kind): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(
          sender,
          processState,
          scope,
          Recording.Branch(prefix.copy(path = prefix.path :+ PathSegment(counter.incrementAndGet, kind))),
          counter
        )

      new FunctionK[[x] =>> FlowOp[F, x], F]:
        def apply[A](fa: FlowOp[F, A]): F[A] =
          fa match
            case Dsl.Pure(value) =>
              effect.pure(value)

            case UnitFlow() =>
              effect.pure(())

            case Send(event, senderOverride, receiver, receivers) =>
              if context.replaying then effect.pure(())
              else
                val source = senderOverride.getOrElse(processState.process.ref)
                val first  = send(source, event, receiver, scope)
                if receivers.nonEmpty then
                  first >> receivers.foldLeft(effect.pure(())) { (acc, next) =>
                    acc >> send(source, event, next, scope)
                  }
                else first

            case WithSender(runWithSender) =>
              runWithSender
                .asInstanceOf[ProcessRef[Event] => DslF[F, A]]
                .apply(sender.asInstanceOf[ProcessRef[Event]])
                .foldMap(same(scope))

            case Forward(event, receivers) =>
              if context.replaying then effect.pure(())
              else
                receivers
                  .foldLeft(effect.pure(())) { (acc, receiver) =>
                    acc >> send(sender, event, receiver, scope)
                  }

            case Par(flow) =>
              flow
                .asInstanceOf[DslF[F, Unit]]
                .foldMap(same(scope))

            case Fork(flow, codec) =>
              effect
                .start(
                  flow
                    .asInstanceOf[DslF[F, A]]
                    .foldMap(branch(PathSegment.Kind.Fork))
                )
                .map(fiber => Fiber.RuntimeFiber(fiber).asInstanceOf[A])

            case delay: Delay[F] =>
              if context.replaying then effect.pure(()) else effect.sleep(delay.duration)

            case Eval(thunk) =>
              effect.delay(thunk())

            case Suspend(thunk, codec) =>
              recording match
                case Recording.Off     => effect.suspend(thunk())
                case Recording.Refused =>
                  refuse("suspend runs outside a journaled delivery, so its outcome cannot be recorded")
                case Recording.Branch(prefix) =>
                  if context.replaying then refuse("replay of a recorded suspend is not supported yet")
                  else
                    codec match
                      case None => refuse("suspend has no codec for its value, so its outcome cannot be recorded")
                      case Some(codec) => recordSuspend(processState.process.ref, prefix, counter, thunk, codec)

            case SuspendF(thunk) =>
              effect
                .suspend(
                  thunk()
                    .asInstanceOf[DslF[F, A]]
                    .foldMap(same(scope))
                )

            case Race(first, second, codec) =>
              recording match
                case Recording.Branch(prefix) =>
                  record(
                    process = processState.process.ref,
                    keyThunk = () => prefix.append(PathSegment(counter.incrementAndGet(), PathSegment.Kind.Race)),
                    thunk = { key =>
                      val first0  = first.asInstanceOf[DslF[F, Any]].foldMap(branchFrom(key, PathSegment.Kind.RaceLeft))
                      val second0 =
                        second.asInstanceOf[DslF[F, Any]].foldMap(branchFrom(key, PathSegment.Kind.RaceRight))
                      effect.race(first0, second0).asInstanceOf[F[A]]
                    },
                    codec.get.asInstanceOf[Codec[A]]
                  )

                case Recording.Off | Recording.Refused =>
                  val first0  = first.asInstanceOf[DslF[F, Any]].foldMap(same(scope))
                  val second0 = second.asInstanceOf[DslF[F, Any]].foldMap(same(scope))
                  effect.race(first0, second0).asInstanceOf[F[A]]

            case Offload(_) if context.replaying =>
              effect.pure(().asInstanceOf[A])

            case Offload(body) =>
              for
                done  <- Deferred[F, Either[Throwable, Unit]]()
                fiber <- effect.startBlocking(
                  body()
                    .asInstanceOf[DslF[F, Any]]
                    .foldMap(off)
                    .map(_ => Right(()))
                    .handleErrorWith(error => effect.pure(Left(error)))
                    .flatMap(outcome => done.complete(outcome).void)
                ) // fixme cancellation can happen during flaMap, so fiber is not registered and canceled
                _ <- processState.offloads.add(fiber, done)
              yield ().asInstanceOf[A]

            case Register(parent, process: Process[F, ?] @unchecked) =>
              if context.replaying then context.register(parent, process).void
              else context.registerAndStart(parent, process).void

            case RaiseError(error) =>
              effect.raiseError(error)

            case HandleError(body, onError) =>
              body()
                .asInstanceOf[DslF[F, A]]
                .foldMap(same(scope))
                .handleErrorWith {
                  case violation: RecoveryContractViolation => effect.raiseError(violation)
                  case error => onError(error).asInstanceOf[DslF[F, A]].foldMap(same(scope))
                }

            case Halt(ref) =>
              context.remove(ref).void

            case Guarantee(body, finalizer) =>
              effect
                .guarantee(
                  body().asInstanceOf[DslF[F, Any]].foldMap(same(scope))
                ) {
                  finalizer()
                    .asInstanceOf[DslF[F, Unit]]
                    .foldMap(same(scope))
                }
                .void

            case Dsl.Lock(ref) =>
              context.getProcessState(ref).get.acquire.void

            case Dsl.Unlock(ref) =>
              context.getProcessState(ref).get.release >>
                context
                  .schedule(
                    Scheduler.Deliver(Envelope(ProcessRef.SystemRef, Scheduler.Inbox, ref))
                  )
                  .void

            case WithScope(f) =>
              f.asInstanceOf[Scope => DslF[F, A]]
                .apply(scope)
                .foldMap(same(scope))

            case MapScope(f, body) =>
              body
                .asInstanceOf[DslF[F, A]]
                .foldMap(same(f(scope)))

    /** Runs a recorded `suspend` live. It takes the branch's next number, runs the effect, admits the outcome to the
      * effect journal, then continues with the value, or raises the exception built from the recorded failure. A
      * cancelled effect records nothing; an effect that ended gets its outcome admitted without cancellation.
      */
    private def recordSuspend[A](
        process: ProcessRef.Unknown,
        prefix: EffectKey,
        counter: AtomicInteger,
        thunk: () => F[A],
        codec: Codec[A]
    ): F[A] =
      effect.uncancellable { poll =>
        // The number is taken when the operation runs, so it follows the order in which the branch runs them.
        effect.delay(nextKey(prefix, counter, PathSegment.Kind.Suspend)).flatMap { key =>
          poll(
            effect.onCancel(attempt(effect.suspend(thunk())))(
              context.admitEffect(process, EffectEntry(key, EffectOutcome.Cancelled())) >>
                effect.delay(println("record cancel"))
            )
          ).flatMap { result =>
            recorded(key, result, codec) match
              case Success((entry, continuation)) => context.admitEffect(process, entry) >> continuation
              case Failure(error)                 =>
                effect.raiseError(
                  RecoveryContractViolation(process, s"the outcome of $key cannot be stored: $error", Some(error))
                )
          }
        }
      }

    private def record[A](
        process: ProcessRef.Unknown,
        keyThunk: () => EffectKey,
        thunk: EffectKey => F[A],
        codec: Codec[A]
    ): F[A] =
      effect.uncancellable { poll =>
        // The number is taken when the operation runs, so it follows the order in which the branch runs them.
        effect.delay(keyThunk()).flatMap { key =>
          poll(effect.onCancel(attempt(effect.suspend(thunk(key))))(effect.delay(println("cancel")))).flatMap { result =>
            recorded(key, result, codec) match
              case Success((entry, continuation)) => context.admitEffect(process, entry) >> continuation
              case Failure(error)                 =>
                effect.raiseError(
                  RecoveryContractViolation(process, s"the outcome of $key cannot be stored: $error", Some(error))
                )
          }
        }
      }

//    private def record[A](
//                           process: ProcessRef.Unknown,
//                           key: EffectKey,
//                           kind: PathSegment.Kind,
//                           counter: AtomicInteger,
//                           thunk: () => F[A],
//                           codec: Codec[A]
//                         )

    /** The record of an outcome, and how the handler continues after it: with the value, or with the exception built
      * from the recorded failure. Fails when the outcome cannot be stored: the value or the failure does not encode, or
      * the record is larger than the journal accepts.
      */
    private def recorded[A](
        key: EffectKey,
        result: Either[Throwable, A],
        codec: Codec[A]
    ): Try[(EffectEntry, F[A])] =
      for
        (outcome, continuation) <- result match
          case Right(value) =>
            codec.encode(value).map(bytes => (EffectOutcome.Success(bytes), effect.pure(value)))
          case Left(error) =>
            Try(FailureData.of(error)).map { data =>
              (EffectOutcome.Failure(data), effect.raiseError[A](RecordedEffectException.toException(data)))
            }
        entry = EffectEntry(key, outcome)
      // bytes <- summon[Codec[EffectEntry]].encode(entry)
      // _     <- Try(
      //   require(
      //     bytes.length <= context.maxEffectEntryBytes,
      //     s"the record takes ${bytes.length} bytes, more than maxEntryBytes ${context.maxEffectEntryBytes}"
      //   )
      // )
      yield (entry, continuation)

    /** The key of the branch's next operation: the prefix with the next number and `kind` appended. */
    private def nextKey(prefix: EffectKey, counter: AtomicInteger, kind: PathSegment.Kind): EffectKey =
      EffectKey(prefix.deliverySeq, prefix.path :+ PathSegment(counter.incrementAndGet(), kind))

    private def attempt[A](fa: F[A]): F[Either[Throwable, A]] =
      fa.map[Either[Throwable, A]](Right(_)).handleErrorWith(error => effect.pure(Left(error)))

    private def send(
        sender: ProcessRef.Unknown,
        eventThunk: () => Event,
        receiver: ProcessRef.Unknown,
        scope: Scope
    ): F[Unit] =
      effect.suspend {
        val event = context.eventTransformers.get(receiver) match
          case Some(transformer) => transformer.transform(eventThunk())
          case None              => eventThunk()
        val envelope = Envelope(sender, event, receiver, scope)
        context.schedule(Deliver(envelope)).flatMap {
          case ProcessQueueIsFull => effect.delay(logger.debug(s"mailbox full for $receiver; dropping $envelope"))
          case _                  => effect.pure(())
        }
      }
