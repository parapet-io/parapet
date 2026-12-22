package io.parapet.runtime

import io.parapet.Event.{Initialize, Registered, Restored}
import io.parapet.effect.Effect
import io.parapet.effect.Monad.*
import io.parapet.effect.Outcome
import io.parapet.exceptions.RecoveryContractViolation
import io.parapet.journal.effect.EffectKey
import io.parapet.journal.{JournalEntry, RegisteredEventCodec}
import io.parapet.runtime.DslInterpreter.Interpreter
import io.parapet.runtime.Scope
import io.parapet.snapshot.{Snapshot, Snapshotable}
import io.parapet.{Event, Process, ProcessRef}
import org.slf4j.LoggerFactory

import scala.util.{Failure, Success}

/** Restores process state and replays recorded deliveries during application boot. */
final class Recovery[F[_]](context: Context[F], interpreter: Interpreter[F])(using effect: Effect[F]):

  private val logger = LoggerFactory.getLogger(classOf[Recovery[_]])

  private val recovered = scala.collection.mutable.Set.empty[ProcessRef.Unknown]

  // tracks seq per process
  private val processSeqTracker = scala.collection.mutable.Map.empty[ProcessRef.Unknown, Long]

  // Per process, the journal entries replay skipped because the restored snapshot already covers them.
  private val skippedEntries = scala.collection.mutable.Map.empty[ProcessRef.Unknown, Long]

  /** Advances the delivery-sequence and envelope-id counters past what the journals already hold. An effect log can
    * hold a `seq` above every delivery, an orphan whose delivery was lost, and a new delivery must not get it again.
    */
  def seedSequencers(): F[Unit] =
    for
      deliveriesMax <- context.journalMaxSeq
      effectsMax    <- context.effectsMaxSeq
      maxId         <- context.journalMaxEnvelopeId
      _             <- effect.delay {
        (deliveriesMax ++ effectsMax).maxOption.foreach(context.continueSeqAfter)
        maxId.foreach(Envelope.continueIdAfter)
      }
    yield ()

  /** Registers and recovers the initial processes, then replays the journal. */
  def boot(processes: List[Process[F, ?]]): F[Unit] =
    processes.foldLeft(effect.pure(()))((acc, process) =>
      acc >> context.register(ProcessRef.SystemRef, process).void
    ) >>
      processes.foldLeft(effect.pure(()))((acc, process) => acc >> recover(process)) >>
      replay() >>
      recoverPending()

  // ======================= RECOVER =======================  //

  /** Restores or initializes one process, then recovers the children it registered. */
  private def recover(process: Process[F, ?]): F[Unit] =
    if recovered.contains(process.ref) then effect.pure(())
    else
      recovered.add(process.ref)
      restoreState(process).flatMap {
        case true  => deliverLifecycle(process.ref, Restored)
        case false => deliverLifecycle(process.ref, Initialize)
      } >> recoverChildren(process.ref)

  private def recover(ref: ProcessRef.Unknown): F[Unit] =
    context.getProcessState(ref) match
      case Some(state) => recover(state.process)
      case None        => effect.raiseError(new IllegalStateException(s"process state doesn't exist. ref=$ref"))

  /** Restores `process` from its latest snapshot and records its replay boundary. */
  private def restoreState(process: Process[F, ?]): F[Boolean] =
    val ref: ProcessRef.Unknown = process.ref
    process match
      case snapshotable: Snapshotable =>
        context.snapshotManager.fold(effect.pure(Option.empty[Snapshot]))(_.restoreLatest(ref, snapshotable)).flatMap {
          case Some(restored) =>
            effect
              .delay {
                // New deliveries are numbered after the entries the snapshot covers.
                context.continueSeqAfter(restored.metadata.seq)
                context.getProcessState(ref).foreach { s =>
                  updateProcessSeq(ref, restored.metadata.seq)
                  s.checkpoints.initLastSeq(restored.metadata.seq)
                }
              }
              .map(_ => true)
          case None => effect.pure(false)
        }
      case _ => effect.pure(false)

  private def recoverChildren(parent: ProcessRef.Unknown): F[Unit] =
    context.child(parent).foldLeft(effect.pure(())) { (acc, childRef) =>
      acc >> context
        .getProcessState(childRef)
        .fold(effect.raiseError(new IllegalStateException(s"no state for child=$childRef")))(state =>
          recover(state.process)
        )
    }

  private def recoverPending(): F[Unit] =
    val pending = context.getProcesses.filterNot(process => recoveredOrRuntime(process.ref))
    if pending.isEmpty then effect.pure(())
    else
      pending.foldLeft(effect.pure(()))((acc, process) => acc >> recover(process)) >>
        recoverPending()

  private def recoveredOrRuntime(ref: ProcessRef.Unknown): Boolean =
    recovered.contains(ref) || ProcessRef.RuntimeProcessRefs.contains(ref)

  private def deliverLifecycle(ref: ProcessRef.Unknown, event: Event): F[Unit] =
    context.getProcessState(ref) match
      case None        => effect.raiseError(new IllegalStateException(s"recovery: no process for $ref"))
      case Some(state) =>
        effect.delay(state.process.canHandle(event)).flatMap {
          case false => effect.pure(())
          case true  =>
            runHandler(
              state
                .process(event)
                .foldMap(
                  interpreter
                    .interpret(ProcessRef.SystemRef, state, Scope.empty, Recording.Off)
                )
                .void
            )
        }

  // ======================= REPLAY ======================= //

  private def replay(): F[Unit] =
    context.readJournal(0L).flatMap { entries =>
      entries.foldLeft(effect.pure(()))((acc, entry) => acc >> replay(entry))
    } >> effect.delay(logSkippedEntries())

  private def replay(entry: JournalEntry): F[Unit] =
    context.getProcessState(entry.receiver) match
      case Some(_) if !recoveredOrRuntime(entry.receiver) =>
        effect.raiseError(
          new IllegalStateException(
            s"replay: process ${entry.receiver} received entry ${entry.seq} before recovery"
          )
        )
      case Some(state) =>
        if entry.seq > processSeq(state.process.ref)
        then replayDeliver(entry)
        else effect.delay(skippedEntries.updateWith(state.process.ref)(count => Some(count.getOrElse(0L) + 1)))
      case None =>
        effect.raiseError(
          new IllegalStateException(s"replay: no process for receiver ${entry.receiver} at seq ${entry.seq}")
        )

  private def replayDeliver(entry: JournalEntry): F[Unit] =
    context.getProcessState(entry.receiver) match
      case None        => effect.raiseError(new IllegalStateException(s"replay: no process for ref=${entry.receiver}"))
      case Some(state) =>
        if entry.kind == JournalEntry.Kind.Registration then
          RegisteredEventCodec.decode(entry.event) match
            case Failure(error)             => effect.raiseError(error)
            case Success(Registered(child)) => recover(child)
        else if !state.replayable then
          effect.raiseError(
            new IllegalStateException(
              s"replay: receiver ${entry.receiver} is not replayable for entry ${entry.seq}"
            )
          )
        else if entry.processVersion != state.process.version then
          effect.raiseError(
            RecoveryContractViolation(
              entry.receiver,
              s"delivery ${entry.seq} was recorded at version ${entry.processVersion}, " +
                s"but the process is at version ${state.process.version}"
            )
          )
        else
          state.process.eventCodec match
            case None =>
              effect.raiseError(
                new IllegalStateException(s"replay: process ${entry.receiver} does not provide an event codec")
              )
            case Some(codec) =>
              codec.decode(entry.event) match
                case Failure(error) => effect.raiseError(error)
                case Success(event) =>
                  val scope     = Scope.empty.put(Scope.Cause, entry.id)
                  val recording = Recording.Branch(EffectKey(entry.seq, Nil))
                  replayHandler(entry, event)(
                    state.process(event).foldMap(interpreter.interpret(entry.sender, state, scope, recording)).void
                  ) >>
                    // A fork that runs again under Execute ends before the next delivery, as it does live.
                    state.fibers.waitForCompletion >>
                    effect.delay(state.checkpoints.onDelivered(entry.seq))

  private def replayHandler(entry: JournalEntry, event: Event)(program: => F[Unit]): F[Unit] =
    runHandler(program).handleErrorWith {
      case violation: RecoveryContractViolation => effect.raiseError(violation)
      case error                                =>
        effect.delay(
          logger.error(s"replay: process ${entry.receiver} has failed to handle event $event, seq ${entry.seq}", error)
        )
    }

  private def runHandler(program: => F[Unit]): F[Unit] =
    Effect.observeOutcome(effect.suspend(program)).flatMap {
      case Outcome.Succeeded(()) => effect.pure(())
      case Outcome.Failed(error) => effect.raiseError(error)
      case Outcome.Canceled()    => effect.pure(())
    }

  /** One line per process: the journal is not truncated after a snapshot, so skipped entries are expected. */
  private def logSkippedEntries(): Unit =
    skippedEntries.foreach { (ref, count) =>
      logger.info(s"replay skipped $count journal entries of $ref, covered by its snapshot at seq ${processSeq(ref)}")
    }

  private def processSeq(ref: ProcessRef.Unknown): Long = processSeqTracker.getOrElse(ref, 0L)

  private def updateProcessSeq(ref: ProcessRef.Unknown, seq: Long): Unit =
    processSeqTracker.updateWith(ref) {
      case Some(value) => if seq < value then throw new IllegalStateException(s"seq=$seq < $value") else Some(seq)
      case None        => Some(seq)
    }
