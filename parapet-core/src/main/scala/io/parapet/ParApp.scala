package io.parapet

import com.typesafe.scalalogging.Logger
import io.parapet.dsl.Dsl
import io.parapet.effect.Monad.*
import io.parapet.effect.{Effect, Parallel}
import io.parapet.fault.{FaultInjector, FaultPolicy}
import io.parapet.journal.{JournalStore, JournalStoreLocal}
import io.parapet.runtime.*
import io.parapet.runtime.DslInterpreter.Interpreter
import io.parapet.snapshot.{SnapshotStorage, SnapshotStorageLocal}
import io.parapet.syntax.FlowSyntax
import org.slf4j.LoggerFactory

import java.nio.file.Path

/** Bootstraps a parapet application on top of an arbitrary effect type `F[_]`.
  *
  * `ParApp` is the user-facing entry point: subclass it, override [[processes]] to return the application's actor
  * population, and call [[main]] (or [[run]]) to start the runtime.
  *
  * The class wires together the supporting machinery - [[Context]], [[Scheduler]], [[DslInterpreter]],
  * [[EventTransformer]] pipeline, and [[DeadLetterProcess]] - so subclasses normally only need to express their domain
  * logic.
  *
  * Concrete effect implementations are exposed by backend modules. Users targeting an effect type provide the
  * [[effectInstance]] / [[parallelInstance]] capabilities, the scheduler runtime capability, and an [[unsafeRun]] entry
  * point.
  *
  * @tparam F
  *   the effect type used to express asynchronous and side-effecting computations.
  */
trait ParApp[F[_]] extends FlowSyntax[F]:
  /** The [[Effect]] type-class instance for `F`. Subclasses provide this to wire the runtime against their chosen
    * effect monad.
    */
  protected def effectInstance: Effect[F]

  /** The [[Parallel]] type-class instance for `F`, providing fork/join primitives needed by the scheduler.
    */
  protected def parallelInstance: Parallel[F]

  protected given Effect[F]                  = effectInstance
  protected given Parallel[F]                = parallelInstance
  private[parapet] given SchedulerRuntime[F] = schedulerRuntimeInstance

  /** Internal capability for running scheduler worker loops.
    *
    * Effect-specific runtimes provide this with a private scheduler-owned execution resource.
    */
  private[parapet] def schedulerRuntimeInstance: SchedulerRuntime[F]

  /** Convenience alias for a process's program type - a `Dsl` computation in `F` producing `Unit`. Lets subclasses
    * write `Program` instead of the verbose `DslF[F, Unit]`.
    */
  type Program = Dsl.DslF[F, Unit]

  /** Logger bound to the concrete app's class name; available to subclasses for startup diagnostics.
    */
  lazy val logger: Logger =
    Logger(LoggerFactory.getLogger(getClass.getCanonicalName))

  /** Scheduler / mailbox configuration. Override for tuning thread counts, queue sizes, etc. */
  val config: ParConfig = ParConfig.default

  private val eventTransformers = EventTransformers.builder

  /** Returns the set of [[Process]] instances that make up the application.
    *
    * Called once at startup. The runtime wraps each process in a mailbox, registers it with the [[Context]], and begins
    * dispatching events.
    *
    * @param args
    *   command-line arguments passed to [[main]] / [[run]].
    */
  def processes(args: Array[String]): F[Seq[Process[F, ?]]]

  /** Returns the [[DeadLetterProcess]] used for events that could not be delivered. By default a logging implementation
    * is installed; override to plug in custom behavior (metrics, alerting, persistence).
    */
  def deadLetter: F[DeadLetterProcess[F]] =
    summon[Effect[F]].pure(DeadLetterProcess.logging)

  /** The snapshot backend. Override to plug in a custom store; defaults to local files under `config.snapshot.dataDir`.
    */
  def snapshotStorage: SnapshotStorage[F] =
    new SnapshotStorageLocal[F](SnapshotStorageLocal.Config(Path.of(config.snapshot.dataDir)))

  /** The journal backend. Override to plug in a custom store; defaults to local files under `config.journal.dataDir`.
    */
  def journalStorage: JournalStore[F] =
    new JournalStoreLocal[F](
      JournalStoreLocal.Config(
        Path.of(config.journal.dataDir),
        config.journal.maxSegmentBytes,
        config.journal.maxEntryBytes,
        config.journal.durability
      )
    )

  /** When true, the runtime wraps the interpreter with a [[io.parapet.fault.FaultInjector]] that injects the faults
    * described by [[faultPolicy]]. Defaults to false, so production runs are unaffected. Override - e.g. from a system
    * property - to enable fault injection for tests or simulations.
    */
  def faultInjectionEnabled: Boolean = false

  /** The faults to inject while [[faultInjectionEnabled]] is true; ignored otherwise. Build one with
    * [[io.parapet.fault.FaultPolicy]].
    */
  def faultPolicy: FaultPolicy[F] = FaultPolicy.none

  /** Seed for fault selection. Fix it for reproducible runs. */
  def faultSeed: Long = System.nanoTime()

  /** Constructs the [[DslInterpreter]] used to translate a process's `Dsl` program into effects in `F`, wrapping it
    * with a [[io.parapet.fault.FaultInjector]] when [[faultInjectionEnabled]] is set.
    *
    * Most applications override [[faultInjectionEnabled]] / [[faultPolicy]] rather than this method; override here only
    * to substitute an entirely custom interpreter (e.g. for tracing).
    */
  def interpreter(context: Context[F]): Interpreter[F] =
    val base = DslInterpreter(context)
    if faultInjectionEnabled then new FaultInjector(base, faultPolicy, faultSeed) else base

  /** Synchronously executes the given `F`-program, blocking the calling thread until it completes. Concrete subclasses
    * bind this to the underlying effect runtime.
    */
  def unsafeRun(program: F[Unit]): Unit

  /** Convenience overload of [[run]] with no command-line arguments. */
  def run: F[Unit] =
    run(Array.empty)

  /** Registers a per-process [[EventTransformer]] that intercepts events on their way to `ref`. Multiple transformers
    * compose in registration order.
    */
  def eventTransformer(ref: ProcessRef.Unknown, transformer: EventTransformer): Unit =
    eventTransformers.add(ref, transformer)

  /** Boots the runtime end-to-end: builds the [[Context]] and [[Scheduler]], registers the user processes plus the
    * dead-letter handler, and starts dispatching.
    *
    * The returned `F[Unit]` completes when the scheduler returns control - typically once `Stop` propagates. Use
    * [[main]] for a blocking entry point.
    *
    * @throws RuntimeException
    *   if [[processes]] returns an empty sequence.
    */
  def run(args: Array[String]): F[Unit] =
    val effect   = summon[Effect[F]]
    val parallel = summon[Parallel[F]]

    for
      ps <- processes(args)
      _  <-
        if ps.isEmpty then
          effect.raiseError[Unit](new RuntimeException("Initialization error: at least one process must be provided"))
        else effect.pure(())
      context <- Context(
        config,
        eventTransformers.build,
        snapshotStorage = Option.when(config.snapshot.enabled)(snapshotStorage),
        journalStorage = Option.when(config.journal.enabled)(journalStorage)
      )
      interp       = interpreter(context)
      orchestrator = new Orchestrator(context)
      scheduler <- Scheduler(config.schedulerConfig, context)
      application =
        for
          // The journals start first: the guarantee below closes them however the application ends, and only a
          // started journal can close.
          _                 <- context.deliveryJournal.map(_.start).getOrElse(effect.pure(()))
          _                 <- context.effectJournal.map(_.start).getOrElse(effect.pure(()))
          _                 <- context.bind(interp)
          _                 <- context.bind(orchestrator)
          _                 <- context.bind(scheduler)
          deadLetterProcess <- deadLetter
          _                 <- context.boot(ps.toList :+ deadLetterProcess, interp)
          // The scheduler returns only when the application stops, so this starts before it.
          snapshots <- effect.start(orchestrator.run)
          _         <- effect.guarantee(scheduler.start)(snapshots.cancel)
        yield ()
      _ <- effect.guarantee(application)(context.stopJournal)
    yield ()

  /** Standard JVM entry point; runs [[run]] under [[unsafeRun]]. Subclasses normally do not need to override this.
    */
  def main(args: Array[String]): Unit =
    unsafeRun(run(args))
