package io.parapet

import io.parapet.Event.{Kill, SystemEvent}
import io.parapet.dsl.Dsl.{DslF, WithDsl}
import io.parapet.effect.Effect
import io.parapet.runtime.{Context, Scheduler}
import io.parapet.syntax.FlowSyntax

import java.util.concurrent.atomic.{AtomicLong, AtomicReference}
import scala.concurrent.duration.FiniteDuration
import scala.reflect.ClassTag
import scala.util.Try

/** Base trait for an actor in the parapet runtime.
  *
  * A `Process` is an isolated unit of behavior identified by a [[ProcessRef]] and driven by a single mailbox.
  * Implementations override [[handle]] to declare which [[Event]]s the process can react to and what `Dsl` program to
  * run for each. Processes never share mutable state; they communicate exclusively by sending events through the
  * runtime.
  *
  * The runtime guarantees:
  *   - [[handle]] is invoked sequentially per process - no concurrent invocations on the same instance, even across
  *     worker threads.
  *   - Each event is delivered at most once, in mailbox order.
  *   - Lifecycle events ([[io.parapet.Event.Start]], [[io.parapet.Event.Stop]]) are issued automatically by the
  *     [[Scheduler]].
  *
  * A process can dynamically swap its receive function via [[switch]], compose with another process via [[and]] /
  * [[or]] (aliases [[++]] / [[or]]), and access the [[Context]] it has been registered with via the protected `context`
  * accessor (initialized by the runtime).
  *
  * @tparam F
  *   the effect type used by the surrounding runtime.
  * @tparam In
  *   the domain events this process accepts.
  */
trait Process[F[_], In <: Event](using codecAvailability: CodecAvailability[In]) extends WithDsl[F] with FlowSyntax[F]:
  self =>

  /** The codec for this process's input protocol, when available. */
  def eventCodec: Option[Codec[In]] =
    codecAvailability.toOption

  /** Convenience alias for the program type produced by [[handle]] cases. */
  type Program = DslF[F, Unit]

  /** Convenience alias for a partial function from [[Event]]s to programs - the type of value returned by [[handle]].
    */
  type Receive = PartialFunction[In | SystemEvent, DslF[F, Unit]]

  /** Human-readable label used in logs and dead-letter messages. Defaults to the simple class name; subclasses may
    * override for clarity.
    */
  val name: String = getClass.getSimpleName

  /** Stable address for this process. Override to reserve a well-known identifier (e.g. for a singleton service);
    * otherwise a fresh UUID is allocated.
    */
  val ref: ProcessRef[In] = ProcessRef.jdkUUIDRef[In]

  /** Maximum number of pending events this process will buffer, or `-1` to use the global default from [[ParConfig]].
    * Beyond the limit, new events are dropped with a warning in the log; the sender is not told.
    *
    * It does not apply to a [[Replayable]] process while the journal is on: its events are stored before they go into
    * the mailbox, and a stored event is always accepted.
    */
  val bufferSize: Int = -1

  /** Version of this process's code. Increase it when the process would handle an already recorded event differently,
    * or when the layout produced by [[io.parapet.snapshot.Snapshotable.serialize]] changes.
    *
    * Recovery fails when it has to replay a delivery recorded at another version. Deliveries covered by a snapshot are
    * not replayed, so a process can be upgraded once a snapshot covers all of them. Restoring a snapshot taken at
    * another version is up to [[io.parapet.snapshot.Snapshotable.restore]].
    */
  val version: Long = 1L

  private var currentHandler: Option[Receive] = None
  private val contextRef                      = AtomicReference[Context[F]]()
  private val askIds                          = AtomicLong()

  /** Internal hook invoked by the runtime when the process is registered with a [[Context]]. Idempotent - only the
    * first call wins.
    */
  private[parapet] def init(context: Context[F]): Unit =
    contextRef.compareAndSet(null, context)

  /** Returns the [[Context]] this process was registered with. Only valid after [[init]]. */
  private[parapet] def context: Context[F] =
    contextRef.get()

  /** The currently active receive function. Lazily initialized from [[handle]] on first dispatch; subsequently swapped
    * by [[switch]].
    */
  private[parapet] def handler: Receive =
    currentHandler match
      case Some(value) => value
      case None        =>
        val default = handle
        currentHandler = Some(default)
        default

  /** Defines the process's reaction to incoming events.
    *
    * Implementations return a partial function pairing each handled [[Event]] with a `Dsl` program.
    */
  def handle: Receive

  /** Dispatches `event` through the active [[handler]]. Used by the runtime; user code generally shouldn't invoke this
    * directly.
    */
  def apply(event: Event): Program =
    handler.asInstanceOf[PartialFunction[Event, DslF[F, Unit]]](event)

  /** True if the active [[handler]] can handle `event`. */
  def canHandle(event: Event): Boolean =
    handler.asInstanceOf[PartialFunction[Event, DslF[F, Unit]]].isDefinedAt(event)

  /** Replaces the active receive function with `newHandler` for all subsequent events.
    *
    * The swap takes effect synchronously inside the program returned by this call, so it is safe to use mid-handler to
    * express state-machine transitions.
    */
  def switch(newHandler: => Receive): Program =
    dsl.eval {
      currentHandler = Some(newHandler)
    }

  /** Sends `event` back to the sender of the message currently being handled.
    *
    * The sender is resolved from the delivery envelope at runtime, so the events it accepts are not known here and the
    * reply is not type-checked against them. A request that carries its own reply address gets that check.
    */
  final protected def reply[E <: Event](event: => E): Program =
    dsl.reply(event)

  /** Sends each event back to the current sender, preserving order. */
  final protected def reply[E <: Event](events: Seq[E]): Program =
    dsl.reply(events)

  /** Sends `event` to `receiver` and suspends until the reply arrives, or `timeout` elapses.
    *
    * The reply is awaited on a single-use [[Channel]] registered as a child of this process and removed once the call
    * completes, so concurrent asks do not contend. The expected reply type is given explicitly:
    *
    * {{{
    * ask[Response](Request(1), server.ref, 3.seconds)
    * }}}
    *
    * @return
    *   `Success(reply)` on a normal response, `Failure(error)` on error or timeout.
    */
  final protected def ask[Res <: Event](using Effect[F], ClassTag[Res]): AskOps[Res] =
    new AskOps[Res]

  /** Carries the expected reply type of an [[ask]] so the request and receiver types can be inferred. */
  final protected class AskOps[Res <: Event](using Effect[F], ClassTag[Res]):
    def apply[E <: Event](
        event: E,
        receiver: ProcessRef[? >: E],
        timeout: FiniteDuration
    ): DslF[F, Try[Res]] =
      dsl.flow {
        if context.journalEnabled && self.isInstanceOf[Replayable] then
          dsl.raiseError(exceptions.RecoveryContractViolation(ref, "ask is not supported in a replayable process"))
        else
          // A per-ask child: the ref is derived from a counter rather than a UUID so that a replayed handler
          // registers the same ref the journal recorded for it.
          val channel = new Channel[F, Res](ref.child[Event](s"ask-${askIds.incrementAndGet()}"))
          // Kill cancels the timeout of the channel and removes the channel.
          dsl.guarantee(
            dsl.register(ref, channel) ++ channel.send(event, receiver, timeout),
            dsl.send(Kill, channel.ref)
          )
      }

  /** Alias for [[and]]. */
  def ++[In2 <: In](that: Process[F, In2]): Process[F, In2] =
    and(that)

  /** Composes two processes so that an event is dispatched to *both* if both can handle it. Programs run sequentially
    * via `++`. The resulting process inherits this process's [[ref]] and [[name]].
    */
  def and[In2 <: In](that: Process[F, In2]): Process[F, In2] =
    new Process[F, In2]:
      override val ref: ProcessRef[In2] = self.ref
      override val name: String         = self.name

      override def handle: Receive =
        new Receive:
          def isDefinedAt(event: In2 | SystemEvent): Boolean =
            self.canHandle(event) && that.canHandle(event)

          def apply(event: In2 | SystemEvent): DslF[F, Unit] =
            self(event) ++ that(event)

  /** Composes two processes so that an event is dispatched to the first that can handle it. The resulting process
    * inherits this process's [[ref]] and [[name]].
    */
  def or[In2 <: In](that: Process[F, In2]): Process[F, In2] =
    new Process[F, In2]:
      override val ref: ProcessRef[In2] = self.ref
      override val name: String         = self.name

      override def handle: Receive =
        new Receive:
          def isDefinedAt(event: In2 | SystemEvent): Boolean =
            self.canHandle(event) || that.canHandle(event)

          def apply(event: In2 | SystemEvent): DslF[F, Unit] =
            if self.canHandle(event) then self(event) else that(event)

  override def toString: String =
    s"[name=$name, ref=$ref]"

/** Constructors and ad-hoc builders for [[Process]]. */
object Process:
  /** A no-op process that silently consumes any event. Useful as a placeholder or sink. */
  def unit[F[_]]: Process[F, Event] =
    new Process[F, Event]:
      override def handle: Receive = { case _ => dsl.unit }

  /** Builds a process inline from a function that, given the process's ref, returns a receive partial function. The
    * resulting process gets a fresh UUID ref and default name/buffer size - use [[builder]] for full control.
    */
  def apply[F[_]](
      receive: ProcessRef[Event] => PartialFunction[Event, DslF[F, Unit]]
  ): Process[F, Event] =
    builder(receive).build

  /** Builds a typed process inline from a function that accepts the process's typed ref. */
  def typed[F[_], In <: Event](
      receive: ProcessRef[In] => PartialFunction[In | SystemEvent, DslF[F, Unit]]
  ): Process[F, In] =
    typedBuilder(receive).build

  /** Returns a [[Builder]] for fluent inline process construction. */
  def builder[F[_]](
      receive: ProcessRef[Event] => PartialFunction[Event, DslF[F, Unit]]
  ): Builder[F, Event] =
    Builder(receive)

  /** Returns a typed [[Builder]] for fluent inline process construction. */
  def typedBuilder[F[_], In <: Event](
      receive: ProcessRef[In] => PartialFunction[In | SystemEvent, DslF[F, Unit]]
  ): Builder[F, In] =
    Builder(receive)

  /** Fluent constructor for inline processes. Configure the name, ref, and buffer size, then call [[build]] to
    * materialize a [[Process]].
    *
    * @param receive
    *   handler factory parameterized by the process's own ref so the body can reference its own address.
    * @param processName
    *   label for logs.
    * @param processRef
    *   address to assign - defaults to a fresh UUID.
    * @param processBufferSize
    *   mailbox capacity, or `-1` to use the global default.
    */
  final case class Builder[F[_], In <: Event](
      receive: ProcessRef[In] => PartialFunction[In | SystemEvent, DslF[F, Unit]],
      private val processName: String = "undefined",
      private val processRef: ProcessRef[In] = ProcessRef.jdkUUIDRef[In],
      private val processBufferSize: Int = -1
  ):
    /** Sets the process's display name. */
    def name(value: String): Builder[F, In] =
      copy(processName = value)

    /** Pins the process to a specific [[ProcessRef]]. */
    def ref(value: ProcessRef[In]): Builder[F, In] =
      copy(processRef = value)

    /** Sets the mailbox capacity. Must be positive or `-1` (use default). */
    def bufferSize(value: Int): Builder[F, In] =
      require(value > 0 || value == -1)
      copy(processBufferSize = value)

    /** Materializes the configured [[Process]]. */
    def build: Process[F, In] =
      new Process[F, In]:
        override val name: String        = processName
        override val ref: ProcessRef[In] = processRef
        override val bufferSize: Int     = processBufferSize

        override def handle: Receive =
          receive(processRef)
