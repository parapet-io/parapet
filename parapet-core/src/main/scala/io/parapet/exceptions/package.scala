package io.parapet

import io.parapet.journal.effect.FailureData

import scala.concurrent.duration.FiniteDuration

/** Exceptions raised by the parapet runtime when routing or process lifecycle invariants are violated.
  *
  * An `ask` returns the error to the process that called it. For every other send it goes to the
  * [[io.parapet.DeadLetterProcess]].
  */
package object exceptions {

  /** Raised when an envelope targets a [[ProcessRef]] that is not registered. */
  case class UnknownProcessException(message: String) extends RuntimeException(message)

  object UnknownProcessException {

    /** Convenience constructor producing a standard message for `ref`. */
    def apply(ref: ProcessRef.Unknown): UnknownProcessException =
      new UnknownProcessException(s"process: '$ref' doesn't exist")
  }

  /** Wraps a throwable raised inside a process's `handle`. */
  case class EventHandlingException(message: String = "", cause: Throwable = null)
      extends RuntimeException(message, cause)

  /** Raised when an envelope cannot be delivered for reasons other than an unknown receiver (e.g. transport failure).
    */
  case class EventDeliveryException(message: String = "", cause: Throwable = null)
      extends RuntimeException(message, cause)

  /** Raised when a process's mailbox is full and the runtime cannot enqueue. */
  case class EventQueueIsFullException(message: String) extends RuntimeException(message)

  /** Raised when an event arrives at a process whose `handle` is not defined for it. */
  case class EventMatchException(message: String) extends RuntimeException(message)

  /** Raised when a replayable process runs an operation whose outcome cannot be recovered, or has to replay a delivery
    * recorded at another [[io.parapet.Process.version]]. It bypasses the process's error handling and stops the
    * application.
    *
    * @param reason
    *   why the process cannot be recovered.
    * @param cause
    *   the error that made it so, if any.
    */
  final case class RecoveryContractViolation(
      process: ProcessRef.Unknown,
      reason: String,
      cause: Option[Throwable] = None
  ) extends RuntimeException(s"replayable process '$process': $reason", cause.orNull)

  /** A failure of a recorded effect, as the journal stores it: live and at replay the runtime raises this in place of
    * the original exception, built from the same recorded data. Its cause, if any, is converted the same way.
    *
    * @param exceptionType
    *   the class name of the original exception.
    */
  final class RecordedEffectException private[parapet] (
      val exceptionType: String,
      message: Option[String],
      cause: Option[RecordedEffectException]
  ) extends RuntimeException(message.orNull, cause.orNull):

    /** The recorded frames are set after construction, so the stack of the code that builds it is not captured. */
    override def fillInStackTrace(): Throwable = this

    override def toString: String =
      s"RecordedEffectException(${message.fold(exceptionType)(text => s"$exceptionType: $text")})"

  object RecordedEffectException {

    /** The exception of a recorded failure, with its recorded frames and converted causes. Live execution and replay
      * both raise the exception this builds, so they raise the same one.
      */
    private[parapet] def toException(data: FailureData): RecordedEffectException = {
      val exception = new RecordedEffectException(data.exceptionType, data.message, data.cause.map(toException))
      exception.setStackTrace(data.stackTrace.toArray)
      exception
    }
  }

  /** An `ask` that did not get the reply it expected. */
  sealed class ChannelException(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

  /** Raised when the channel is stopped while a request is in flight. */
  final case class ChannelInterruptedException(message: String, cause: Throwable = null)
      extends ChannelException(message, cause)

  /** Raised when a second request arrives before the previous one completes. */
  final case class IllegalChannelStateException(message: String, cause: Throwable = null)
      extends ChannelException(message, cause)

  /** Raised when a request waits longer than the configured timeout. */
  final case class ChannelTimeoutException(timeout: FiniteDuration, cause: Throwable = null)
      extends ChannelException(s"channel request timed out after $timeout", cause)

  /** Raised when the reply is not of the expected type, or comes from another process. */
  final case class UnexpectedChannelResponseException(message: String, cause: Throwable = null)
      extends ChannelException(message, cause)

  /** Raised when a process is used before its [[io.parapet.Process.init]] hook ran. */
  case class UninitializedProcessException(message: String) extends RuntimeException(message)

  /** Raised when a stopped process receives further events. */
  case class ProcessStoppedException(message: String) extends RuntimeException(message)

  object ProcessStoppedException {

    /** Convenience constructor producing a standard message for `ref`. */
    def apply(ref: ProcessRef.Unknown): ProcessStoppedException =
      new ProcessStoppedException(s"process: '$ref' is already stopped")
  }

}
