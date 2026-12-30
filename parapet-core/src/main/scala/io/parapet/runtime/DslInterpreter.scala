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
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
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

  /** Default [[Interpreter]] implementation. Delegates routing to [[Context.send]] and applies any registered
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
      interpretIn(
        sender,
        processState,
        scope,
        recording,
        new AtomicInteger(0),
        new AtomicBoolean(false),
        processState.fibers
      )

    /** Interprets ops in a branch that has started: `counter` holds the last number the branch took.
      *
      * `sendsOn` decides whether `send` and `forward` send at replay. Replay skips them while it is off: the live run
      * made those sends, and the receivers have them in their own journals. When an operation's outcome is missing and
      * [[EffectReplayPolicy.Execute]] runs the operation again, `sendsOn` turns on, and every send that follows it in
      * the branch is made. A missing outcome means the live handler did not get past that operation, so it never made
      * the sends after it. Without the flag they would be lost: replay would skip them, and no later start would make
      * them either, because the outcome is recorded now.
      *
      * {{{
      * case PlaceOrder(id) =>
      *   for
      *     _       <- Accepted(id) ~> customer      // sent live: skipped at replay
      *     receipt <- suspend(charge(id))           // the crash came here, so its outcome is missing:
      *                                              // Execute calls charge again, and sendsOn turns on
      *     _       <- Booked(id, receipt) ~> ledger // never sent live: sent at replay
      *   yield ()
      * }}}
      *
      * The flag belongs to the branch: nested programs of the branch share it (`same`, `off`), so a `suspend` inside
      * `handleError` turns it on for the sends after the `handleError` too. A fork body or a race side has a flag of
      * its own, set when the fork or race starts to the value its parent's flag has at that moment (`branch`). A `join`
      * or `cancel` of a fork that replay runs again turns on the flag of the branch that started it (`sendsAfterEnd`).
      * It is an `AtomicBoolean` because nested programs and fibers of the branch share it.
      *
      * It relies on WriteAhead, where an outcome is stored before the handler goes on. Under Buffered an outcome can be
      * missing although the handler went past it, and then the sends after it are made twice.
      */
    private def interpretIn(
        sender: ProcessRef.Unknown,
        processState: ProcessState[F],
        scope: Scope,
        recording: Recording,
        counter: AtomicInteger,
        sendsOn: AtomicBoolean,
        fiberTracker: FiberTracker[F]
    ): ([x] =>> FlowOp[F, x]) ~> F =
      // A nested program of the same branch: the same recording, counter and flag.
      def same(next: Scope): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, next, recording, counter, sendsOn, fiberTracker)

      // A body that records nothing. Nothing under Off takes a number, so the counter is never read.
      def off(fiberTracker: FiberTracker[F]): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(sender, processState, scope, Recording.Off, counter, sendsOn, fiberTracker)

      def refuse[A](reason: String): F[A] =
        effect.raiseError(RecoveryContractViolation(processState.process.ref, reason))

      // A new branch at `key`, a fork body or a race side, with a counter and a flag of its own. Its flag starts as
      // `sends`, the parent's flag when the fork or race starts:
      //   - On: the parent has already passed a missing step, so the live run never reached this fork or race. The
      //     branch never ran, nothing in it was sent, and it sends from its first operation.
      //   - Off: the live run reached it, and the branch may have sent before the crash. Its flag turns on only at its
      //     own first missing step.
      //
      //   suspend(charge(id)) ++ fork(Booked(id) ~> ledger)     // charge is missing: Booked is sent
      //   fork(Booked(id) ~> ledger ++ suspend(audit(id)))      // audit is missing: Booked was sent live, so skipped
      def branch(key: EffectKey, fiberTracker: FiberTracker[F], sends: Boolean): ([x] =>> FlowOp[F, x]) ~> F =
        interpretIn(
          sender,
          processState,
          scope,
          Recording.Branch(key),
          new AtomicInteger(0),
          new AtomicBoolean(sends),
          fiberTracker
        )

      // Turns sending on before `execute`, an operation replay runs again.
      def sendingFrom[A](execute: () => F[A]): () => F[A] =
        () => effect.delay(sendsOn.set(true)) >> execute()

      // Whether this branch is the side of a recorded race, or is inside one.
      def inRace: Boolean =
        recording.key.exists(
          _.path.exists(segment =>
            segment.kind == PathSegment.Kind.RaceLeft || segment.kind == PathSegment.Kind.RaceRight
          )
        )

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
              if context.replaying && !sendsOn.get then effect.pure(())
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
              if context.replaying && !sendsOn.get then effect.pure(())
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
                      // The parent takes the number before the body starts, so the body's prefix does not depend on
                      // which fiber runs first.
                      val keyAndSends = effect.delay((nextKey(prefix, counter, PathSegment.Kind.Fork), sendsOn.get))
                      keyAndSends.flatMap { (key, sends) =>
                        def run(handle: EffectFiber[F, Any] => EffectFiber[F, Any]): F[Fiber[F, Any]] = recordedFork(
                          processState.process.ref,
                          key,
                          codec.asInstanceOf[Codec[Any]],
                          body
                            .foldMap(branch(key, childFiberTracker, sends))
                            .flatMap(a => childFiberTracker.waitForCompletion.as(a))
                        )(trackBackground(fiberTracker, _, childFiberTracker.close))
                          .map(fiber => Fiber.RuntimeFiber(handle(fiber)))
                        val fork =
                          if context.replaying then
                            replayFork(
                              processState.process.ref,
                              key,
                              codec.asInstanceOf[Codec[Any]],
                              () => run(sendsAfterEnd(_, sendsOn))
                            )
                          else run(identity)
                        fork.map(_.asInstanceOf[A])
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
              // Replay runs the side of a race only when the race's outcome is missing. The delay waits then, or a timeout
              // would always win.
              if context.replaying && !inRace then effect.pure(()) else effect.sleep(delay.duration)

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
                          replayEffect(
                            processState.process.ref,
                            key,
                            codec,
                            sendingFrom(() => record(processState.process.ref, () => key, thunk, codec))
                          )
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
                      // The sides take their numbers with the race, so the operations after it have the same keys when
                      // replay does not run the sides.
                      effect
                        .delay {
                          val key = nextKey(prefix, counter, PathSegment.Kind.Race)
                          (
                            key,
                            nextKey(key, counter, PathSegment.Kind.RaceLeft),
                            nextKey(key, counter, PathSegment.Kind.RaceRight),
                            sendsOn.get
                          )
                        }
                        .flatMap { (key, left, right, sends) =>
                          val process     = processState.process.ref
                          val eitherCodec = codec.asInstanceOf[Codec[A]]
                          def run: F[A]   = record(
                            process,
                            () => key,
                            () =>
                              effect
                                .race(
                                  first.asInstanceOf[DslF[F, Any]].foldMap(branch(left, fiberTracker, sends)),
                                  second.asInstanceOf[DslF[F, Any]].foldMap(branch(right, fiberTracker, sends))
                                )
                                .asInstanceOf[F[A]],
                            eitherCodec
                          )
                          if context.replaying then
                            replayEffect(processState.process.ref, key, eitherCodec, sendingFrom(() => run))
                          else run
                        }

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
                    .foldMap(off(backgroundFibers))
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
                  .send(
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

    /** Replays the fork at `key`: a handle that returns its recorded end, without running its body, or, when the end is
      * missing and the policy is [[EffectReplayPolicy.Execute]], `fallback`.
      */
    private def replayFork[A](
        processRef: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[A],
        fallback: () => F[Fiber[F, A]]
    ): F[Fiber[F, A]] =
      recordedOutcome(processRef, key).flatMap {
        case Some(outcome) =>
          outcome match {
            case EffectOutcome.Success(result) =>
              decodeValue(processRef, key, codec, result).map(value => PureFiber(Succeeded(value)))
            case EffectOutcome.Failure(data) =>
              effect.delay(PureFiber(Failed(RecordedEffectException.toException(data))))
            case EffectOutcome.Cancelled() => effect.delay(PureFiber(Canceled()))
          }
        case None => replayMissing(processRef, key, fallback)
      }

    /** Replays the operation at `key`: its recorded outcome, or, when it is missing and the policy is
      * [[EffectReplayPolicy.Execute]], `execute`.
      */
    private def replayEffect[A](
        processRef: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[A],
        execute: () => F[A]
    ): F[A] =
      recordedOutcome(processRef, key).flatMap {
        case Some(outcome) =>
          outcome match {
            case EffectOutcome.Success(result) => decodeValue(processRef, key, codec, result)
            case EffectOutcome.Failure(data)   => effect.raiseError(RecordedEffectException.toException(data))
            case EffectOutcome.Cancelled()     => effect.canceled.asInstanceOf[F[A]]
          }
        case None => replayMissing(processRef, key, execute)
      }

    /** The outcome recorded at `key`. Raises [[RecoveryContractViolation]] when the log cannot be read. */
    private def recordedOutcome(processRef: ProcessRef.Unknown, key: EffectKey): F[Option[EffectOutcome]] =
      context.effectJournal.get
        .getOutcome(processRef, key)
        .handleErrorWith(error =>
          effect.raiseError(
            RecoveryContractViolation(processRef, s"the outcome of $key cannot be read: $error", Some(error))
          )
        )

    /** The value recorded at `key`. Raises [[RecoveryContractViolation]] when it does not decode. */
    private def decodeValue[A](
        processRef: ProcessRef.Unknown,
        key: EffectKey,
        codec: Codec[A],
        bytes: Array[Byte]
    ): F[A] =
      Try(codec.decode(bytes)).flatten match
        case Success(value) => effect.pure(value)
        case Failure(error) =>
          effect.raiseError(
            RecoveryContractViolation(processRef, s"the outcome of $key cannot be decoded: $error", Some(error))
          )

    // The policy for an operation that has no recorded outcome.
    private def replayMissing[A](processRef: ProcessRef.Unknown, key: EffectKey, execute: () => F[A]): F[A] =
      context.config.journal.effectReplayPolicy match {
        // A crash loses only the end of a log. With a later delivery recorded, nothing was lost here: live, the
        // handler did not reach this operation. Its code has changed, or it is not deterministic.
        case EffectReplayPolicy.Execute =>
          context.effectJournal.get.hasRecordsAfter(processRef, key.deliverySeq).flatMap {
            case false => execute()
            case true  =>
              effect.raiseError(
                RecoveryContractViolation(
                  processRef,
                  s"missing outcome for key=$key, but later deliveries are recorded: the handler does not match its log"
                )
              )
          }
        case EffectReplayPolicy.FailFast =>
          effect.raiseError(RecoveryContractViolation(processRef, s"missing outcome for key=$key"))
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
      record(process, () => nextKey(prefix, counter, PathSegment.Kind.Suspend), thunk, codec)

    /** Runs a recorded operation live and admits its outcome at its key: its value, its failure, or `Cancelled` when it
      * cancelled itself. One cancelled from outside, as when the application stops, admits nothing: the next start
      * finds its outcome missing, as after a crash. A [[RecoveryContractViolation]] raised inside it is not an outcome:
      * it is raised and not recorded.
      */
    private def record[A](
        process: ProcessRef.Unknown,
        keyThunk: () => EffectKey,
        thunk: () => F[A],
        codec: Codec[A]
    ): F[A] =
      effect.uncancellable { poll =>
        // The number is taken when the operation runs, so it follows the order in which the branch runs them.
        effect.delay(keyThunk()).flatMap { key =>
          // Canceled is the operation's own doing here: a cancel from outside ends this program as well.
          poll(Effect.observeOutcome(effect.suspend(thunk()))).flatMap {
            case Succeeded(value) =>
              entryOfSuccess(process, key, value, codec).flatMap(context.admitEffect(process, _)).map(_ => value)
            case Failed(violation: RecoveryContractViolation) => effect.raiseError(violation)
            case Failed(error)                                =>
              entryOfError(process, key, error).flatMap { entry =>
                context.admitEffect(process, entry) >> effect.raiseError(recordedException(error))
              }
            case Canceled() =>
              context.admitEffect(process, EffectEntry(key, EffectOutcome.Cancelled())) >>
                effect.canceled.asInstanceOf[F[A]]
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

    /** Starts `body` as a fork and records how it ended at `key`, once: the body does it when it ends, joined or not,
      * and the handle's `cancel` does it for a fork it cancelled. `join` returns the recorded end. A fork cancelled by
      * anything else, as when the application stops, records nothing: the next start finds its end missing.
      */
    private def recordedFork(process: ProcessRef.Unknown, key: EffectKey, codec: Codec[Any], body: F[Any])(
        start: F[Outcome[Any]] => F[EffectFiber[F, Outcome[Any]]]
    ): F[EffectFiber[F, Any]] =
      val end = new AtomicReference[Option[Outcome[Any]]](None)

      // Records `outcome` unless an end is recorded already, and returns the recorded one.
      def record(outcome: Outcome[Any]): F[Outcome[Any]] =
        val recorded: F[(EffectEntry, Outcome[Any])] = outcome match
          case Canceled()       => effect.pure((EffectEntry(key, EffectOutcome.Cancelled()), outcome))
          case Succeeded(value) => entryOfSuccess(process, key, value, codec).map((_, outcome))
          case Failed(violation: RecoveryContractViolation) => effect.raiseError(violation)
          case Failed(error)                                =>
            entryOfError(process, key, error).map((_, Failed(recordedException(error))))
        recorded.flatMap { (entry, live) =>
          effect.delay(end.compareAndExchange(None, Some(live))).flatMap {
            case None           => context.admitEffect(process, entry).map(_ => live)
            case Some(previous) => effect.pure(previous)
          }
        }

      val recording = effect.uncancellable { poll =>
        poll(Effect.observeOutcome(body))
          .flatMap(record)
          // Without a join nobody else sees it, and the next start finds the outcome missing.
          .handleErrorWith(error =>
            effect.delay(logger.error(s"fork $key of process $process ended without a record", error)) >>
              effect.raiseError(error)
          )
      }

      start(recording).map { fiber =>
        new EffectFiber[F, Any]:
          def join: F[Outcome[Any]] = ended(effect.delay(end.get.getOrElse(Canceled())))
          def cancel: F[Unit]       = fiber.cancel >> ended(record(Canceled())).void

          // The recorded end, or `canceled` when the fiber was cancelled. Its body may have recorded its end before that.
          private def ended(canceled: F[Outcome[Any]]): F[Outcome[Any]] = fiber.join.flatMap {
            case Succeeded(outcome) => effect.pure(outcome)
            case Canceled()         => canceled
            case Failed(error)      => effect.raiseError(error)
          }
      }

    /** The handle of a fork that replay runs again because its end is missing. Its `join` and `cancel` turn on the flag
      * of the branch that started the fork.
      *
      * A missing end means the fork had not ended when the crash came. `join` waits for the end, and `cancel` waits
      * until it is recorded, so live the branch was still inside that `join` or `cancel` and never made the sends after
      * it. Replay makes them.
      *
      * {{{
      * for
      *   fiber <- fork(suspend(charge(id)))   // the crash came while charge ran: the fork's end is missing
      *   _     <- Accepted(id) ~> customer    // sent live: skipped at replay
      *   _     <- fiber.join                  // live, the handler was waiting here: sendsOn turns on
      *   _     <- Booked(id) ~> ledger        // never sent live: sent at replay
      * yield ()
      * }}}
      */
    private def sendsAfterEnd[A](fiber: EffectFiber[F, A], sendsOn: AtomicBoolean): EffectFiber[F, A] =
      new EffectFiber[F, A]:
        def join: F[Outcome[A]] = effect.delay(sendsOn.set(true)) >> fiber.join
        def cancel: F[Unit]     = effect.delay(sendsOn.set(true)) >> fiber.cancel

    // The handle of a background job at replay, where the job is not started: its cancel does nothing.
    private val NotStarted: Cancellable[F] = new Cancellable[F]:
      def cancel: DslF[F, Unit] = Free.pure(())


    // todo add position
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
        context.send(envelope, None).flatMap {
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
