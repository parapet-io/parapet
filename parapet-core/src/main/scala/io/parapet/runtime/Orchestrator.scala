package io.parapet.runtime

import com.typesafe.scalalogging.Logger
import io.parapet.Event.*
import io.parapet.ProcessRef.{DeadLetterRef, SystemRef}
import io.parapet.dsl.Dsl.{Dsl, FlowOps}
import io.parapet.effect.Monad.*
import io.parapet.effect.{Effect, Outcome, Parallel}
import io.parapet.exceptions.*
import io.parapet.journal.JournalEntry
import io.parapet.journal.effect.EffectKey
import io.parapet.runtime.Context.ProcessState
import io.parapet.runtime.Orchestrator.*
import io.parapet.runtime.Scheduler.*
import io.parapet.snapshot.Snapshotable
import io.parapet.utils.LoggerWrapper
import io.parapet.{Channel, Codec, Event, Process, ProcessRef}
import org.slf4j.LoggerFactory

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.DurationLong
import scala.util.Try

/** Takes an event from its sender to the end of its handler: stores it, puts it into the mailbox, runs the handler,
  * reports errors to the `ask` that waits or to the dead letter process, takes snapshots and stops processes.
  *
  * The [[Scheduler]] only decides which worker runs which process, and when.
  *
  * It uses the scheduler and the interpreter bound to `context`, so all three are bound before the first event.
  */
class Orchestrator[F[_]](context: Context[F])(using effect: Effect[F], parallel: Parallel[F]):

  private val logger = LoggerWrapper(Logger(LoggerFactory.getLogger(classOf[Orchestrator[?]])))

  // The registrations in the journal, as (event seq, child). Replay makes them again, and must not record them twice.
  private val recordedChildren = ConcurrentHashMap.newKeySet[(Long, ProcessRef.Unknown)]()

  /** Runs the internal routines of the runtime until it is cancelled. */
  private[parapet] def run: F[Unit] =
    logger.info("starting internal routines") >> snapshotTimer

  // ======================= SEND =======================  //

  /** Puts `envelope` into the mailbox of its receiver. An event for a replayable process is stored first.
    *
    * It does not check that the receiver handles the event. The receiver may still change its behavior before it gets
    * to the event, so that is checked in [[handle]].
    */
  def deliver(envelope: Envelope, position: Option[EffectKey]): F[SubmissionResult] =
    effect.suspend {
      context.getProcessState(envelope.receiver) match
        case None if envelope.event == Kill =>
          logger.debug(s"process: '${envelope.receiver}' is already gone. envelope: $envelope").as(UnknownProcess)
        case None =>
          val message = s"there is no such process with id=${envelope.receiver} registered in the system"
          reportError(envelope, UnknownProcessException(message)).as(UnknownProcess)
        case Some(processState) =>
          envelope.event match
            // Kill should behave differently. it should cancel current handle and clean up the queue.
            case Kill =>
              logger.debug(s"process: '${envelope.receiver}' is killed. envelope: $envelope") >>
                handleStop(processState, envelope).as(Ok)
            case event if context.journalEnabled && processState.replayable && journaled(event) =>
              storeAndEnqueue(processState, envelope, position)
            case _ =>
              enqueue(processState, Deliver(envelope, None, position))
    }

  /** Puts `task` into the mailbox and wakes a worker. A full mailbox drops it. */
  private[runtime] def enqueue(processState: ProcessState[F], task: Deliver[F]): F[SubmissionResult] =
    processState.tryPut(task).flatMap {
      case true  => context.scheduler.maybeSignal(processState, task).as(Ok)
      case false =>
        logger.warn(s"mailbox of ${processState.process} is full, dropped ${task.envelope}").as(ProcessQueueIsFull)
    }

  /** Stores the event, then puts it into the mailbox.
    *
    * The mailbox lock keeps the order of the mailbox the same as the order of the journal, so replay handles the events
    * in the order the live run did. A cancel cannot come between the two steps: the journal would hold an event that
    * the live run never handled.
    */
  private def storeAndEnqueue(
      processState: ProcessState[F],
      envelope: Envelope,
      position: Option[EffectKey]
  ): F[SubmissionResult] =
    val process = processState.process
    encode(process, envelope.event) match
      case scala.util.Failure(error) =>
        val message = s"process $process cannot store event: ${envelope.event}"
        reportError(envelope, EventDeliveryException(message, error)).as(UnencodableEvent)
      case scala.util.Success(encoded) =>
        val entry = JournalEntry.Stored(
          JournalEntry.UnknownSeq,
          envelope.id,
          envelope.sender,
          envelope.receiver,
          envelope.cause,
          encoded,
          process.version,
          position
        )
        processState.mailboxLock.withPermit(
          effect.uncancellable(_ =>
            admit(process.ref, entry).flatMap(seq => enqueue(processState, Deliver(envelope, Some(seq), position)))
          )
        )

  /** Runtime events are not stored. */
  private def journaled(event: Event): Boolean =
    event match
      case _: SystemEvent | Scheduler.Wake => false
      case _                               => true

  // The receiver's input type is erased by the process registry. A codec fails on an event it does not know.
  private def encode[A <: Event](process: Process[F, A], event: Event): Try[Array[Byte]] =
    Try {
      val codec: Codec[A] = process.eventCodec.getOrElse(
        throw new IllegalStateException(s"replayable process ${process.ref} does not provide an event codec")
      )
      codec.encode(event.asInstanceOf[A])
    }.flatten

  // ======================= HANDLE =======================  //

  /** Runs the handler of the event a worker took out of the mailbox. The forks and offloads of the handler can still
    * run when it returns; [[processed]] is called once they completed.
    */
  private[runtime] def handle(processState: ProcessState[F], task: Deliver[F]): F[Unit] =
    val envelope = task.envelope
    countDelivery(processState, task.seq) >> (envelope.event match
      case Stop => handleStop(processState, envelope)
      case _    =>
        processState.terminated.flatMap { terminated =>
          processState.stopped.flatMap { stopped =>
            if terminated || stopped then
              val message = s"process=${processState.process} is terminated"
              sendToDeadLetter(DeadLetter.of(envelope, new IllegalStateException(message)), envelope.causalScope)
            else runHandler(processState, envelope, task.seq)
          }
        })

  /** Counts the event towards the next snapshot. A stored event also moves the snapshot boundary to its `seq`. */
  private def countDelivery(processState: ProcessState[F], seq: Option[Long]): F[Unit] =
    if !snapshotting(processState) then effect.pure(())
    else
      effect.delay(seq match
        case Some(seq) => processState.checkpoints.onDelivered(seq)
        case None      => processState.checkpoints.onDelivered())

  /** Stops the process with its children and removes them, for `Stop` and for `Kill`. */
  private def handleStop(processState: ProcessState[F], envelope: Envelope): F[Unit] =
    val process = processState.process
    processState.stopped.flatMap {
      case true if envelope.event == Kill =>
        logger.debug(s"process: '${process.ref}' is already stopped. envelope: $envelope")
      case true =>
        sendToDeadLetter(DeadLetter.of(envelope, ProcessStoppedException(process.ref)), envelope.causalScope)
      case false =>
        stopProcess(
          envelope.sender,
          process.ref,
          envelope.causalScope,
          (_, error) => handleError(process, envelope, error)
        ) >> context.remove(process.ref).void
    }

  /** The operations of a stored event are recorded under its `seq`; those of any other event are not recorded. */
  private def runHandler(processState: ProcessState[F], envelope: Envelope, seq: Option[Long]): F[Unit] =
    val process   = processState.process
    val event     = envelope.event
    val recording = seq.fold(Recording.Off)(seq => Recording.Branch(EffectKey(seq, Nil)))
    effect.delay(Try(process.canHandle(event))).flatMap {
      case scala.util.Success(true) =>
        val interpreter =
          context.interpreter.interpret(envelope.sender, processState, envelope.causalScope, recording)
        // The handler can also throw before it returns its program.
        runEffect(
          effect.suspend(process(event).foldMap(interpreter)),
          envelope,
          error => handleError(process, envelope, error)
        )

      case scala.util.Success(false) =>
        val errorMessage = s"process $process handler is not defined for event: $event"
        event match
          case Initialize | Restored | Start => effect.pure(())
          case _                             =>
            logger.warn(errorMessage) >> reportError(envelope, EventMatchException(errorMessage))

      // The guard of a `case` threw.
      case scala.util.Failure(error) => handleError(process, envelope, error)
    }

  private def runEffect(program: F[Unit], envelope: Envelope, onError: Throwable => F[Unit]): F[Unit] =
    logger.debug(s"runEffect. envelope: $envelope") >> Effect.observeOutcome(program).flatMap {
      case Outcome.Succeeded(())                                => effect.pure(())
      case Outcome.Failed(violation: RecoveryContractViolation) => effect.raiseError(violation)
      case Outcome.Failed(error)                                => onError(error)
      case Outcome.Canceled() => logger.debug(s"runEffect canceled. envelope: $envelope")
    }

  // ======================= JOURNAL =======================  //

  /** Records that the event of `task` is handled: its handler, and the forks and offloads of the handler, completed.
    * Then takes a snapshot if one is due.
    *
    * In [[io.parapet.journal.Recorder.WriteMode.WriteAhead]] it waits for the record, and the process takes its next
    * event only after that. So at most one event of a process, the first one without this record, can have been running
    * when the application stopped.
    *
    * An event of a stopped process gets no record and no snapshot: a stop cancels the forks, so they completed without
    * finishing.
    */
  private[runtime] def processed(processState: ProcessState[F], task: Deliver[F]): F[Unit] =
    val ref = processState.process.ref
    processState.stopped.flatMap {
      case true  => effect.pure(())
      case false =>
        task.seq.fold(effect.pure(()))(seq =>
          admit(ref, JournalEntry.Processed(JournalEntry.UnknownSeq, ref, seq)).void
        ) >> maybeSnapshot(processState)
    }

  /** Records that the handler of event `eventSeq` registered `child`. A child registered outside of a stored event is
    * not recorded: replay does not run the code that registered it.
    */
  private[runtime] def recordRegistration(
      parent: ProcessRef.Unknown,
      child: ProcessRef.Unknown,
      eventSeq: Option[Long]
  ): F[Unit] =
    eventSeq.fold(effect.pure(())) { seq =>
      if context.replaying && recordedChildren.contains((seq, child)) then effect.pure(())
      else admit(parent, JournalEntry.ChildRegistered(JournalEntry.UnknownSeq, parent, child, seq)).void
    }

  /** Tells which registrations the journal holds, before replay makes them again. */
  private[runtime] def registrationsRecorded(entries: Vector[JournalEntry]): Unit =
    entries.foreach {
      case registered: JournalEntry.ChildRegistered => recordedChildren.add((registered.eventSeq, registered.child))
      case _                                        => ()
    }

  /** Writes `entry`, which belongs to `process`. The runtime cannot go on without its journal, so a failed write stops
    * the application, and the handler that is running cannot catch the error.
    */
  private def admit(process: ProcessRef.Unknown, entry: JournalEntry): F[Long] =
    context.deliveryJournal
      .fold(effect.raiseError[Long](new IllegalStateException("journal is not enabled")))(_.admit(entry))
      .handleErrorWith(error =>
        effect.raiseError(RecoveryContractViolation(process, s"the journal cannot be written: $error", Some(error)))
      )

  // ======================= SNAPSHOT =======================  //

  /** Wakes every process whose snapshot is due. A process that gets events takes its snapshots after them; this is for
    * a process that gets none. A worker takes the snapshot, because no handler may change the state meanwhile.
    */
  private def snapshotTimer: F[Unit] =
    val interval = context.maxSnapshotIntervalMillis
    // Changes then wait at most a tenth longer than the interval.
    val tick = math.max(1, interval / 10).millis

    def loop: F[Unit] = effect.sleep(tick) >> wakeDue >> loop

    if context.snapshotEnabled && interval > 0 then loop else effect.pure(())

  private def wakeDue: F[Unit] =
    effect.suspend(
      context.getProcesses
        .flatMap(process => context.getProcessState(process.ref))
        .filter(snapshotDue)
        .foldLeft(effect.pure(()))((acc, processState) =>
          acc >> context.scheduler
            .maybeSignal(processState, Deliver(Envelope(SystemRef, Wake, processState.process.ref)))
        )
    )

  private def snapshotDue(processState: ProcessState[F]): Boolean =
    snapshotting(processState) &&
      processState.checkpoints.due(context.maxEventsPerSnapshot, context.maxSnapshotIntervalMillis)

  /** Takes a snapshot of the process if one is due. Only for the worker that holds the lock of the process, and not
    * while a handler runs: [[Snapshotable.serialize]] reads the state.
    */
  private[runtime] def maybeSnapshot(processState: ProcessState[F]): F[Unit] =
    effect.suspend {
      if !snapshotDue(processState) then effect.pure(())
      else
        val tracker = processState.checkpoints
        context
          .snapshotAsync(
            processState.process.ref,
            processState.process.version,
            processState.process.asInstanceOf[Snapshotable],
            tracker.lastDeliveredSeq
          )
          .flatMap {
            case true  => effect.delay(tracker.onSnapshot())
            case false => effect.pure(()) // dropped: it stays due, so the next check tries again
          }
    }

  private def snapshotting(processState: ProcessState[F]): Boolean =
    context.snapshotEnabled && processState.snapshotable

  // ======================= ERRORS =======================  //

  private def handleError(process: Process[F, ?], envelope: Envelope, cause: Throwable): F[Unit] =
    val errorMessage = s"process $process has failed to handle event: ${envelope.event}"
    logger.error(errorMessage, cause) >> reportError(envelope, EventHandlingException(errorMessage, cause))

  /** Reports an event that could not be handled: to the channel if an `ask` sent it, otherwise to dead letter. */
  private def reportError(envelope: Envelope, error: Throwable): F[Unit] =
    context.getProcessState(envelope.sender) match
      case Some(sender) if sender.process.isInstanceOf[Channel[F, ?]] =>
        send(Failure(envelope.sender, envelope.event, envelope.receiver, error), sender, envelope.causalScope)
      case _ => sendToDeadLetter(DeadLetter.of(envelope, error), envelope.causalScope)

  /** An event the dead letter process itself could not handle is only logged: sent to it again, it would fail again. */
  private def sendToDeadLetter(deadLetter: DeadLetter, scope: Scope): F[Unit] =
    if deadLetter.receiver == DeadLetterRef then
      logger.warn(s"dead letter process could not handle event: ${deadLetter.event}, error: ${deadLetter.error}")
    else send(deadLetter, context.getProcessState(DeadLetterRef).get, scope)

  private def send(event: Event, receiver: ProcessState[F], scope: Scope): F[Unit] =
    summon[FlowOps[F, [x] =>> Dsl[F, x]]]
      .send(SystemRef, event, receiver.process.ref.asInstanceOf[ProcessRef[Event]])
      // The program is one send, which records nothing.
      .foldMap(context.interpreter.interpret(SystemRef, receiver, scope, Recording.Off))

  // ======================= STOP =======================  //

  /** Stops every process, children before their parents. */
  private[runtime] def stopAll: F[Unit] =
    stopProcess(
      SystemRef,
      SystemRef,
      Scope.empty,
      (ref, error) => logger.error(s"An error occurred while stopping process $ref", error)
    ).void

  private def stopProcess(
      sender: ProcessRef.Unknown,
      receiver: ProcessRef.Unknown,
      scope: Scope,
      onError: (ProcessRef.Unknown, Throwable) => F[Unit]
  ): F[Boolean] =
    effect.suspend {
      val stopChildProcesses =
        parallel.par(context.child(receiver).map(child => stopProcess(receiver, child, scope, onError).void))

      context.getProcessState(receiver) match
        case Some(processState) =>
          processState.stop().flatMap {
            case true =>
              stopChildProcesses >>
                processState.fibers.close >>
                processState.background.close >>
                Effect.observeOutcome(deliverStopEvent(sender, processState, scope)).flatMap {
                  case Outcome.Succeeded(()) => effect.pure(())
                  case Outcome.Failed(error) => onError(receiver, error)
                  case Outcome.Canceled()    => logger.debug(s"process: '$receiver' canceled its stop handler")
                } >>
                logger.debug(s"process: '$receiver' has been stopped") >>
                effect.pure(true)
            case false =>
              logger.warn(s"process: '$receiver' cannot be stopped because it is already stopped") >>
                effect.pure(false)
          }
        case None =>
          logger.warn(s"process: '$receiver' cannot be stopped because it does not exist") >>
            effect.pure(false)
    }

  private def deliverStopEvent(sender: ProcessRef.Unknown, processState: ProcessState[F], scope: Scope): F[Unit] =
    effect.suspend {
      if processState.process.canHandle(Stop) then
        processState
          .process(Stop)
          .foldMap(context.interpreter.interpret(sender, processState, scope, Recording.Off))
      else effect.pure(())
    }

object Orchestrator:

  /** Outcome of [[Orchestrator.deliver]]. */
  sealed trait SubmissionResult

  /** Accepted; delivery will happen. */
  case object Ok extends SubmissionResult

  /** Rejected: the receiver's [[ProcessRef]] is not registered. */
  case object UnknownProcess extends SubmissionResult

  /** Rejected: the event cannot be stored, because the receiver's codec cannot encode it. */
  case object UnencodableEvent extends SubmissionResult

  /** Rejected: the receiver has been terminated. */
  case object TerminatedProcess extends SubmissionResult

  /** Rejected: the receiver's mailbox is full. The sender should back off and retry. */
  case object ProcessQueueIsFull extends SubmissionResult
