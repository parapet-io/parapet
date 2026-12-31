package io.parapet.utils

import com.typesafe.scalalogging.Logger
import io.parapet.effect.Effect

/** A [[Logger]] whose calls are effects.
  *
  * [[Logger]] already skips the message when its level is off, but `effect.delay` would still be created and run for
  * every call. So the level is checked before that.
  */
final case class LoggerWrapper[F[_]](logger: Logger)(using effect: Effect[F]):
  def debug(message: => String): F[Unit] =
    if logger.underlying.isDebugEnabled then effect.delay(logger.debug(message)) else effect.pure(())

  def info(message: => String): F[Unit] =
    if logger.underlying.isInfoEnabled then effect.delay(logger.info(message)) else effect.pure(())

  def warn(message: => String): F[Unit] =
    if logger.underlying.isWarnEnabled then effect.delay(logger.warn(message)) else effect.pure(())

  def error(message: => String): F[Unit] =
    if logger.underlying.isErrorEnabled then effect.delay(logger.error(message)) else effect.pure(())

  def error(message: => String, cause: Throwable): F[Unit] =
    if logger.underlying.isErrorEnabled then effect.delay(logger.error(message, cause)) else effect.pure(())
