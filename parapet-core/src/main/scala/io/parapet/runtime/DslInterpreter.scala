package io.parapet.runtime

import io.parapet.dsl.Dsl.*
import io.parapet.dsl.{Dsl, Free, FunctionK, ~>}
import io.parapet.effect.Fiber.{PureFiber, RuntimeFiber}
import io.parapet.effect.Monad.*
import io.parapet.effect.Outcome.{Canceled, Failed, Succeeded}
import io.parapet.effect.{Cancellable, Deferred, Effect, EffectFiber, Fiber, Outcome}
import io.parapet.exceptions.{RecordedEffectException, RecoveryContractViolation}
import io.parapet.journal.EffectReplayPolicy
import io.parapet.journal.effect.{EffectEntry, EffectKey, EffectOutcome, FailureData, PathSegment}
import io.parapet.runtime.Context.{FiberTracker, ProcessState}
import io.parapet.runtime.Scheduler.{Deliver, ProcessQueueIsFull}
import io.parapet.runtime.Scope
import io.parapet.{Codec, Event, Process, ProcessRef}

import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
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
      interpretIn(sender, processState, scope, recording, new AtomicInteger(0), processState.fibers)

    /** Interprets ops in a branch that has started: `counter` holds the last number the branch took. */
    private def interpretIn(
        sender: ProcessRef.Unknown,
        processState: ProcessState[F],
        scope: Scope,
        recording: Recording,
        counter: AtomicInteger,
        fiberTracker: FiberTracker[F]
    ): ([x] =>> FlowOp[F, x]) ~> F =
      // A nested program of the same branch: the same recording and the same counter.
      def same(next: Scope): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, next, recording, counter, fiberTracker)

      def same1(fiberTracker: FiberTracker[F]): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, scope, Recording.Off, counter, fiberTracker)

      // A body that records nothing. Nothing under Off takes a number, so the counter is never read.
      def off(fiberTracker: FiberTracker[F]): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, scope, Recording.Off, counter, fiberTracker)

      def refuse[A](reason: String): F[A] =
        effect.raiseError(RecoveryContractViolation(processState.process.ref, reason))

      // A new branch at `key`, with a counter of its own.
      def branch(key: EffectKey, fiberTracker: FiberTracker[F]): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, scope, Recording.Branch(key), new AtomicInteger(0), fiberTracker)

      // Nothing waits for the outcome of `work`, so its failure is logged.
      def logFailure(what: String, work: F[Unit]): F[Unit] =
        work.handleErrorWith(error =>
          effect.delay(logger.error(s"$what of process ${processState.process.ref} failed", error))
        )

      new FunctionK[[x] =>> FlowOp[F, x], F]:
        def apply[A](fa: FlowOp[F, A]): F[A] =
          fa match
            case Dsl.Pure(value) =>
              effect.pure(value)

            case UnitFlow() =>
              effect.pure(())

            case Unrecorded(body) => body.asInstanceOf[DslF[F, A]].foldMap(off(fiberTracker)).asInstanceOf[F[A]]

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
              val body              = flow.asInstanceOf[DslF[F, Any]]
              val childFiberTracker = new FiberTracker[F]()
              recording match
                case Recording.Branch(prefix) =>
                  codec match
                    case None        => refuse("fork has no codec for its value, so its end cannot be recorded")
                    case Some(codec) =>

                      if (context.replaying) {
                        for {
                          key <- effect.delay(nextKey(prefix, counter, PathSegment.Kind.Fork))
                          f   <- replayFork(
                            processState.process.ref,
                            key,
                            codec,
                            () =>
                              trackBackground(
                                fiberTracker,
                                body
                                  .foldMap(same1(childFiberTracker))
                                  .flatMap(a => childFiberTracker.waitForCompletion.as(a)),
                                childFiberTracker.close
                              ).map(fiber => Fiber.RuntimeFiber(fiber).asInstanceOf[A])
                          )
                        } yield f

                      } else {
                        for
                          // The parent takes the number before the body starts, so the body's prefix does not depend
                          // on which fiber runs first.
                          key   <- effect.delay(nextKey(prefix, counter, PathSegment.Kind.Fork))
                          fiber <- trackBackground(
                            fiberTracker,
                            body
                              .foldMap(branch(key, childFiberTracker))
                              .flatMap(a => childFiberTracker.waitForCompletion.as(a)),
                            childFiberTracker.close
                          )
                        yield Fiber
                          .RuntimeFiber(
                            recordedFork(processState.process.ref, key, codec.asInstanceOf[Codec[Any]], fiber)
                          )
                          .asInstanceOf[A]

                      }

                case Recording.Off =>
                  trackBackground(
                    fiberTracker,
                    body
                      .foldMap(off(childFiberTracker))
                      .flatMap(a => childFiberTracker.waitForCompletion.as(a)),
                    childFiberTracker.close
                  ).map(fiber => Fiber.RuntimeFiber(fiber).asInstanceOf[A])

            case delay: Delay[F] =>
              if context.replaying then effect.pure(()) else effect.sleep(delay.duration)

            case Eval(thunk) =>
              effect.delay(thunk())

            case Suspend(thunk, codec) =>
              recording match
                case Recording.Off            => effect.suspend(thunk())
                case Recording.Branch(prefix) =>
                  if (context.replaying) {
                    codec.fold(refuse("suspend has no codec for its value, so its outcome cannot be recorded"))(codec =>
                      effect
                        .delay(nextKey(prefix, counter, PathSegment.Kind.Suspend))
                        .flatMap(key =>
                          replayEffect(processState.process.ref, key, codec, () => effect.suspend(thunk()))
                        )
                    )
                  } else
                    codec.fold(refuse("suspend has no codec for its value, so its outcome cannot be recorded"))(codec =>
                      recordSuspend(processState.process.ref, prefix, counter, thunk, codec)
                    )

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
                  codec match
                    case None        => refuse("race has no codec for its value, so its outcome cannot be recorded")
                    case Some(codec) =>
                      record(
                        process = processState.process.ref,
                        keyThunk = () => prefix.append(PathSegment(counter.incrementAndGet(), PathSegment.Kind.Race)),
                        thunk = { key =>
                          val first0 =
                            first
                              .asInstanceOf[DslF[F, Any]]
                              .foldMap(branch(nextKey(key, counter, PathSegment.Kind.RaceLeft), fiberTracker))
                          val second0 = second
                            .asInstanceOf[DslF[F, Any]]
                            .foldMap(branch(nextKey(key, counter, PathSegment.Kind.RaceRight), fiberTracker))
                          effect.race(first0, second0).asInstanceOf[F[A]]
                        },
                        codec = codec.asInstanceOf[Codec[A]]
                      )

                case Recording.Off =>
                  val first0  = first.asInstanceOf[DslF[F, Any]].foldMap(same(scope))
                  val second0 = second.asInstanceOf[DslF[F, Any]].foldMap(same(scope))
                  effect.race(first0, second0).asInstanceOf[F[A]]

            case Offload(_) if context.replaying =>
              effect.pure(().asInstanceOf[A])

            case Offload(body) =>
              val childFiberTracker = new FiberTracker[F]()
              trackBackground(
                fiberTracker,
                logFailure(
                  "offload",
                  body()
                    .asInstanceOf[DslF[F, Unit]]
                    .foldMap(off(childFiberTracker))
                    .flatMap(_ => childFiberTracker.waitForCompletion)
                ),
                childFiberTracker.close,
                blocking = true
              ).map(_ => ().asInstanceOf[A])

            case Background(_) if context.replaying =>
              effect.pure(NotStarted.asInstanceOf[A])

            case Background(body) =>
              val backgroundFibers = new FiberTracker[F]()
              trackBackground(
                processState.background,
                logFailure(
                  "background job",
                  body()
                    .asInstanceOf[DslF[F, Unit]]
                    .foldMap(interpretIn(sender, processState, scope, Recording.Off, counter, backgroundFibers))
                ) >> backgroundFibers.waitForCompletion,
                backgroundFibers.close
              ).map(fiber => Fiber.RuntimeFiber(fiber).asInstanceOf[A])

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

    private def replayFork[A](
        processRef: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[A],
        fallback: () => F[Fiber[F, A]]
    ): F[Fiber[F, A]] =
      context.effectJournal.get.getOutcome(processRef, key).flatMap {
        case Some(outcome) =>
          outcome match {
            case EffectOutcome.Success(result) => effect.delay(PureFiber(Succeeded(codec.decode(result).get)))
            case EffectOutcome.Failure(data)   =>
              effect.delay(PureFiber(Failed(RecordedEffectException.toException(data))))
            case EffectOutcome.Cancelled() => effect.delay(PureFiber(Canceled()))
          }
        case None =>
          context.config.journal.effectReplayPolicy match {
            case EffectReplayPolicy.Execute  => fallback()
            case EffectReplayPolicy.FailFast =>
              effect.raiseError(RecoveryContractViolation(processRef, s"missing outcome for key=$key"))
          }
      }

    private def replayEffect[A](
        processRef: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[A],
        fallback: () => F[A]
    ): F[A] =
      context.effectJournal.get.getOutcome(processRef, key).flatMap {
        case Some(outcome) =>
          outcome match {
            case EffectOutcome.Success(result) => effect.delay(codec.decode(result).get)
            case EffectOutcome.Failure(data)   => effect.raiseError(RecordedEffectException.toException(data))
            case EffectOutcome.Cancelled()     => effect.canceled.asInstanceOf[F[A]]
          }
        case None =>
          context.config.journal.effectReplayPolicy match {
            case EffectReplayPolicy.Execute  => fallback()
            case EffectReplayPolicy.FailFast =>
              effect.raiseError(RecoveryContractViolation(processRef, s"missing outcome for key=$key"))
          }
      }

    /** Runs a recorded `suspend` live. It takes the branch's next number, runs the effect, admits the outcome to the
      * effect journal, then continues with the value, or raises the exception built from the recorded failure.
      */
    private def recordSuspend[A](
        process: ProcessRef.Unknown,
        prefix: EffectKey,
        counter: AtomicInteger,
        thunk: () => F[A],
        codec: Codec[A]
    ): F[A] =
      record(process, () => nextKey(prefix, counter, PathSegment.Kind.Suspend), _ => thunk(), codec)

    /** Runs a recorded operation live and admits its outcome at its key. A cancelled one admits `Cancelled`: the
      * operation is what knows it was stopped. One that ended admits its value or its failure, and is not cancelled
      * after that.
      */
    private def record[A](
        process: ProcessRef.Unknown,
        keyThunk: () => EffectKey,
        thunk: EffectKey => F[A],
        codec: Codec[A]
    ): F[A] =
      effect.uncancellable { poll =>
        // The number is taken when the operation runs, so it follows the order in which the branch runs them.
        effect.delay(keyThunk()).flatMap { key =>
          // The finalizer is installed while masked, so a cancel that lands in the effect always runs it.
          effect
            .onCancel(poll(attempt(effect.suspend(thunk(key)))))(
              context.admitEffect(process, EffectEntry(key, EffectOutcome.Cancelled()))
            )
            .flatMap {
              case Right(value) =>
                entryOfSuccess(process, key, value, codec).flatMap(context.admitEffect(process, _)).map(_ => value)
              case Left(error) =>
                entryOfError(process, key, error).flatMap { entry =>
                  context.admitEffect(process, entry) >> effect.raiseError(recordedException(error))
                }
            }
        }
      }

    /** The record of `value` at `key`. Raises [[RecoveryContractViolation]] when the value does not encode. */
    private def entryOfSuccess[A](
        process: ProcessRef.Unknown,
        key: EffectKey,
        value: A,
        codec: Codec[A]
    ): F[EffectEntry] =
      codec.encode(value) match
        case Success(bytes) => effect.pure(EffectEntry(key, EffectOutcome.Success(bytes)))
        case Failure(error) => effect.raiseError(unstorable(process, key, error))

    /** The record of `error` at `key`. Raises [[RecoveryContractViolation]] when its failure data cannot be built. */
    private def entryOfError(process: ProcessRef.Unknown, key: EffectKey, error: Throwable): F[EffectEntry] =
      Try(FailureData.of(error)) match
        case Success(data)  => effect.pure(EffectEntry(key, EffectOutcome.Failure(data)))
        case Failure(cause) => effect.raiseError(unstorable(process, key, cause))

    // The exception built from the failure data of `error`, as replay builds it from the record.
    private def recordedException(error: Throwable): RecordedEffectException =
      RecordedEffectException.toException(FailureData.of(error))

    private def unstorable(process: ProcessRef.Unknown, key: EffectKey, error: Throwable): RecoveryContractViolation =
      RecoveryContractViolation(process, s"the outcome of $key cannot be stored: $error", Some(error))

    private def nextKey(prefix: EffectKey, counter: AtomicInteger, kind: PathSegment.Kind): EffectKey =
      EffectKey(prefix.deliverySeq, prefix.path :+ PathSegment(counter.incrementAndGet(), kind))

    // The fork running on `fiber`, with its outcome recorded at `key` by the first of `join` and `cancel` to see it.
    // Both wait for the fiber to end, so the record is the outcome `join` returns. A fork nobody joins or cancels
    // records no outcome.
    private def recordedFork(
        process: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[Any],
        fiber: EffectFiber[F, Any]
    ): EffectFiber[F, Any] =
      val end = new AtomicReference[Option[Outcome[Any]]](None)

      // Records `outcome` unless it is recorded already, and returns it as live `join` returns it.
      def record(outcome: Outcome[Any]): F[Outcome[Any]] =
        val recorded: F[(EffectEntry, Outcome[Any])] = outcome match
          case Outcome.Canceled()       => effect.pure((EffectEntry(key, EffectOutcome.Cancelled()), outcome))
          case Outcome.Succeeded(value) => entryOfSuccess(process, key, value, codec).map((_, outcome))
          case Outcome.Failed(error)    =>
            entryOfError(process, key, error).map((_, Outcome.Failed(recordedException(error))))
        recorded.flatMap { (entry, live) =>
          effect.delay(end.compareAndExchange(None, Some(live))).flatMap {
            case None           => context.admitEffect(process, entry).map(_ => live)
            case Some(previous) => effect.pure(previous)
          }
        }

      new EffectFiber[F, Any]:
        def join: F[Outcome[Any]] = fiber.join.flatMap(record)
        def cancel: F[Unit]       = fiber.cancel >> join.void

    // The handle of a background job at replay, where the job is not started: its cancel does nothing.
    private val NotStarted: Cancellable[F] = new Cancellable[F]:
      def cancel: DslF[F, Unit] = Free.pure(())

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

    private def trackBackground[A](
        tracker: FiberTracker[F],
        body: F[A],
        onExit: => F[Unit],
        blocking: Boolean = false
    ): F[EffectFiber[F, A]] =
      val id = UUID.randomUUID().toString
      for {
        tracked <- Deferred[F, Unit]()
        fiber   <- effect.uncancellable { _ =>
          val run = effect.guarantee(tracked.get >> body)(effect.guarantee(onExit)(tracker.remove(id)))
          // todo drop startBlocking and pass ExecutionContext directly
          (if blocking then effect.startBlocking(run) else effect.start(run))
            .flatMap(fiber => tracker.add(id, fiber) >> tracked.complete(()).map(_ => fiber))
        }
      } yield new EffectFiber[F, A]:
        def join: F[Outcome[A]] = fiber.join
        def cancel: F[Unit]     = fiber.cancel >> effect.guarantee(onExit)(tracker.remove(id))
