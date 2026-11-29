package io.parapet.journal.effect

import io.parapet.Codec
import io.parapet.exceptions.RecordedEffectException

import java.util.{Collections, IdentityHashMap}
import scala.annotation.tailrec

final case class FailureData(
    exceptionType: String,
    message: Option[String],
    stackTrace: List[StackTraceElement],
    cause: Option[FailureData] // enum (recorded, none, omitted)
) derives Codec

object FailureData:

  /** The most causes recorded, counted from the outer exception. */
  val MaxCauses: Int = 32

  /** The failure data of `error` and its causes. The chain is cut after [[MaxCauses]] causes, or at a cause already
    * seen, which ends a cycle; the last failure kept then has no cause, as when there is none. Suppressed exceptions
    * are not recorded.
    */
  def of(error: Throwable): FailureData =
    val seen = Collections.newSetFromMap(new IdentityHashMap[Throwable, java.lang.Boolean]())

    // The chain from the outer exception inward, innermost first.
    @tailrec
    def chain(current: Throwable, kept: List[Throwable], causes: Int): List[Throwable] =
      if current == null || causes > MaxCauses || !seen.add(current) then kept
      else chain(current.getCause, current :: kept, causes + 1)

    chain(error, Nil, 0)
      .foldLeft(Option.empty[FailureData]) { (cause, throwable) =>
        val typeName = throwable match
          case recorded: RecordedEffectException => recorded.exceptionType
          case other                             => other.getClass.getName
        Some(
          FailureData(typeName, Option(throwable.getMessage), throwable.getStackTrace.toList, cause)
        )
      }
      .get
