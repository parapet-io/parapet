package io.parapet.runtime

import io.parapet.Event.{DeadLetter, Registered, SystemEvent}
import io.parapet.ProcessRef.{DeadLetterRef, SystemRef}
import io.parapet.dsl.Dsl.{Dsl, FlowOps}
import io.parapet.{Codec, Event, Process, ProcessRef}
import io.parapet.effect.Effect
import io.parapet.effect.Monad.*
import io.parapet.exceptions.{EventMatchException, UnknownProcessException}
import io.parapet.journal.effect.EffectKey
import io.parapet.journal.{DeliveryJournal, JournalDraft, JournalEntry, RegisteredEventCodec}
import io.parapet.runtime.BootMode.Replaying
import io.parapet.runtime.Context.ProcessState
import io.parapet.runtime.DslInterpreter.Interpreter
import io.parapet.runtime.Scheduler.SchedulerImpl.sendToDeadLetter
import io.parapet.runtime.Scheduler.{Deliver, Ok, SubmissionResult, UnknownProcess, UnmatchedEvent}

class Orchestrator[F[_]](context: Context[F])(using effect: Effect[F]) {


  def deliver(envelope: Envelope, position: Option[EffectKey]): F[SubmissionResult] = {
    context.getProcessState(envelope.receiver).fold(effect.pure(UnknownProcess)){processState=>
      val event = envelope.event
      val process = processState.process
      val eventCodec = process.eventCodec

      if (!process.canHandle(event)) {
        sendToDeadLetter(
          DeadLetter.of(envelope, EventMatchException(s"process[ref=${process.ref} cannot handle $event]")),
          context,
          envelope.causalScope // or scope ?
        ).as(UnmatchedEvent)
      } else {
        val shouldRecord = context.journalEnabled && processState.replayable && journaled(event)
        if (shouldRecord) {
          useCodec(process, codec =>
            processState.mailboxLock.withPermit(journalAdmit(envelope, codec, processState.process.version).flatMap { seq =>
              enqueue(processState, Deliver(envelope, Some(seq), position))
            }
            )).as(Ok)
        } else {
          enqueue(processState, Deliver(envelope, None, position)).as(Ok)
        }
      }
    }
    }


  private def enqueue(processState: ProcessState[F], task: Deliver[F]): F[Unit] = {
    processState.put(task) >> context.scheduler.maybeSignal(processState, task)
  }


  private def sendToDeadLetter(
                                      deadLetter: DeadLetter,
                                      context: Context[F],
                                      scope: Scope
                                    )(using effect: Effect[F], flowOps: FlowOps[F, [x] =>> Dsl[F, x]]): F[Unit] = {
    send(SystemRef, deadLetter, context.getProcessState(DeadLetterRef).get, context.interpreter, scope)
  }

  private def send(
                          sender: ProcessRef.Unknown,
                          event: Event,
                          receiver: ProcessState[F],
                          interpreter: Interpreter[F],
                          scope: Scope
                        )(using effect: Effect[F], flowOps: FlowOps[F, [x] =>> Dsl[F, x]]): F[Unit] = {
    flowOps
      .send(sender, event, receiver.process.ref.asInstanceOf[ProcessRef[Event]])
      // The program is one send, which records nothing.
      .foldMap(interpreter.interpret(sender, receiver, scope, Recording.Off))
  }

  def sendUnknownProcessError(task: Deliver[F]): F[Unit] = {
    val envelope = task.envelope
    sendErrorToSender(
      envelope,
      context,
      envelope.causalScope,
      UnknownProcessException(s"there is no such process with id=${envelope.receiver} registered in the system")
    )
  }

    private def sendErrorToSender(
                                         envelope: Envelope,
                                         context: Context[F],
                                         scope: Scope,
                                         error: Throwable
                                       )(using effect: Effect[F]): F[Unit] = {
      val failure = failureOf(envelope, error)
      val sender = context
        .getProcessState(envelope.sender)
        .filter(state => state.process.canHandle(failure))

      sender match
        case Some(state) => send(SystemRef, failure, state, context.interpreter, scope)
        case None => sendToDeadLetter(DeadLetter.of(envelope, error), context, scope)
    }


    /** Delivery Journal */


    private def recordRegistration(parent: Process[F, ?], child: ProcessRef.Unknown): F[Unit] = {
      if  (context.bootMode== Replaying) then effect.pure(())
      else
        context.deliveryJournal match
          case None => effect.pure(())
          case Some(_) =>
            effect.delay(Envelope(ProcessRef.SystemRef, Registered(child), parent.ref)).flatMap { envelope =>
              encodeEvent(Registered(child), RegisteredEventCodec).flatMap { encoded =>
                admit(
                  JournalDraft(
                    envelope.id,
                    envelope.sender,
                    envelope.receiver,
                    envelope.cause,
                    encoded,
                    parent.version,
                    io.parapet.journal.JournalEntry.Kind.Registration
                  )
                )
              }.void
            }

    }

      private[parapet] def useCodec[A <: Event, B](process: Process[F, A], use: Codec[A] => F[B]): F[B] = {
      process.eventCodec.fold(
        effect.raiseError(
          new IllegalStateException(
            s"replayable process ${process.ref} does not provide an event codec"
          )
        )
      )(use)
    }

    /** Encode lazily before the recorder can assign a delivery sequence. */
    private[parapet] def encodeEvent[A <: Event](event: A, codec: Codec[A]): F[Array[Byte]] =
      effect.suspend {
        codec.encode(event) match
          case scala.util.Success(encoded) => effect.pure(encoded)
          case scala.util.Failure(error) => effect.raiseError(error)
      }

    /** Encode lazily before the recorder can assign a delivery sequence. */
    private def journalAdmit[A <: Event](envelope: Envelope, codec: Codec[A], processVersion: Long): F[Long] = {
      encodeEvent(envelope.event.asInstanceOf[A], codec).flatMap { encoded =>
        useJournal(journal => journal.admit(
          JournalEntry.Stored(
            JournalEntry.UnknowSeq,
            envelope.id,
            envelope.sender,
            envelope.receiver,
            envelope.cause,
            encoded,
            processVersion,
            None
          )
        ))
      }
    }

    private def useJournal[A](use: DeliveryJournal[F] => F[A]): F[A] = context.deliveryJournal
      .fold(effect.raiseError(new IllegalStateException("journal is not enabled")))(use)

    private def journaled(event: Event): Boolean = !event.isInstanceOf[SystemEvent]



  /** Helpers */


  private def failureOf(envelope: Envelope, error: Throwable): Event.Failure =
    Event.Failure(envelope.sender, envelope.event, envelope.receiver, error)
}
