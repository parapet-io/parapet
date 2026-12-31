package io.parapet.runtime

import io.parapet.Event.{Initialize, Start}
import io.parapet.effect.Monad.*
import io.parapet.effect.*
import io.parapet.exceptions.{RecoveryContractViolation, UnknownProcessException}
import io.parapet.journal.*
import io.parapet.journal.effect.{EffectEntry, EffectJournal, EffectKey, EffectStore}
import io.parapet.runtime.Context.*
import io.parapet.runtime.DslInterpreter.Interpreter
import io.parapet.runtime.Orchestrator.{Ok, SubmissionResult}
import io.parapet.runtime.Scheduler.{Deliver, Task, TaskQueue}
import io.parapet.snapshot.{SnapshotManager, SnapshotStorage, Snapshotable}
import io.parapet.{Event, ParConfig, Process, ProcessRef, Replayable}

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*
import java.util.concurrent.ConcurrentHashMap

/** The runtime state for a single parapet application: registry of running processes, supervision graph, event log, and
  * a handle to the [[Scheduler]] that drives them.
  *
  * Every process registered through [[register]] / [[registerAll]] gets a [[ProcessState]] holding its mailbox,
  * lifecycle flags, and synchronization primitives. The `Context` is thread-safe; [[Scheduler.Worker]]s and user code
  * may interact with it concurrently.
  *
  * Users normally do not construct a `Context` directly - [[io.parapet.ParApp.run]] does so during boot. Application
  * code receives one indirectly through `Process.context`.
  *
  * @param config
  *   runtime configuration in effect for this context.
  * @param eventTransformers
  *   per-process pipeline of [[EventTransformer]]s registered before startup.
  */
class Context[F[_]](
    val config: ParConfig,
    val eventTransformers: EventTransformers,
    private[parapet] val snapshotManager: Option[SnapshotManager[F]],
    private[parapet] val deliveryJournal: Option[DeliveryJournal[F]],
    private[parapet] val effectJournal: Option[EffectJournal[F]]
)(using effect: Effect[F]):
  self =>

  /** Enables/Disables snapshotting. */
  val snapshotEnabled: Boolean = snapshotManager.isDefined

  /** Trigger snapshot every-N. */
  val maxEventsPerSnapshot: Int = config.snapshot.maxEventsPerSnapshot

  /** Wall-clock cadence in millis. `0` disables the time trigger. */
  val maxSnapshotIntervalMillis: Long = config.snapshot.maxSnapshotIntervalMillis

  private val clock: Clock = Clock()

  /** Stops snapshotting. No-op when snapshotting is off. */
  def stopSnapshotting: F[Unit] =
    snapshotManager.fold(effect.pure(()))(_.close)

  /** Enqueues an asynchronous snapshot of `process` as of delivery `seq`. Returns `true` if it was enqueued, otherwise -
    * `false`.
    */
  def snapshotAsync(
      ref: ProcessRef.Unknown,
      processVersion: Long,
      process: Snapshotable,
      seq: Long
  ): F[Boolean] =
    snapshotManager.fold(effect.pure(false))(_.createAsync(ref, processVersion, process, seq))

  /** Whether the delivery journal is recording. */
  val journalEnabled: Boolean = deliveryJournal.isDefined

  private val bootModeRef = new AtomicReference[BootMode](BootMode.Live)

  /** Current boot mode; [[BootMode.Replaying]] while recovery re-folds recorded history, else [[BootMode.Live]]. */
  def bootMode: BootMode = bootModeRef.get

  /** True while replaying recorded history */
  def replaying: Boolean = bootMode == BootMode.Replaying

  private[parapet] def bootMode_=(mode: BootMode): Unit = bootModeRef.set(mode)

  /** Admits a recorded effect outcome of `process` to the effect journal. Only valid when journalling is on (the caller
    * reaches this only for an operation recorded under a journaled delivery). At replay a failure to record it is a
    * [[RecoveryContractViolation]], so recovery does not take it for a failure of the handler.
    */
  private[parapet] def admitEffect(process: ProcessRef.Unknown, entry: EffectEntry): F[Unit] =
    effectJournal
      .fold(effect.raiseError[Unit](new IllegalStateException("journal is not enabled")))(_.admit(process, entry))
      .handleErrorWith {
        case error if replaying =>
          effect.raiseError(
            RecoveryContractViolation(process, s"the outcome of ${entry.key} cannot be recorded: $error", Some(error))
          )
        case error => effect.raiseError(error)
      }

  /** Whether the effect log of `process`, as boot found it, holds an outcome of a delivery after `seq`. */
  private[runtime] def hasEffectsAfter(process: ProcessRef.Unknown, seq: Long): F[Boolean] =
    effectJournal.fold(effect.pure(false))(_.hasRecordsAfter(process, seq))

  /** The largest encoded effect record the effect journal accepts. */
  private[parapet] def maxEffectEntryBytes: Int = config.journal.maxEntryBytes

  /** Stops the journals, publishing any buffered tail: the effect journal first, so a crash between the two leaves
    * outcomes without their delivery, which replay never reads, and not deliveries without their outcomes. No-op when
    * the journal is off.
    */
  def stopJournal: F[Unit] =
    effect.guarantee(effectJournal.fold(effect.pure(()))(_.close()))(deliveryJournal.fold(effect.pure(()))(_.close()))

  /** Recorded deliveries with `seq > afterSeq` in ascending order, or empty when the journal is off. */
  def readJournal(afterSeq: Long): F[Vector[JournalEntry]] =
    deliveryJournal.fold(effect.pure(Vector.empty[JournalEntry]))(_.read(afterSeq))

  private val processes = java.util.concurrent.ConcurrentHashMap[ProcessRef.Unknown, ProcessState[F]]()
  private val graph     = java.util.concurrent.ConcurrentHashMap[ProcessRef.Unknown, ListBuffer[ProcessRef.Unknown]]()
  private val parents   = java.util.concurrent.ConcurrentHashMap[ProcessRef.Unknown, ProcessRef.Unknown]()
  private val pendingDeliveries = java.util.concurrent.ConcurrentLinkedQueue[Deliver[F]]()

  private[parapet] def continueSeqAfter(seq: Long): Unit =
    deliveryJournal.foreach(_.continueAfter(seq))

  private var _scheduler: Scheduler[F]       = _
  private var _interpreter: Interpreter[F]   = _
  private var _orchestrator: Orchestrator[F] = _

  /** The scheduler bound to this context via [[bind]]; `null` until then.
    */
  private[runtime] def scheduler: Scheduler[F] = _scheduler

  /** The interpreter bound to this context via [[bind]]; `null` until then. */
  private[runtime] def interpreter: Interpreter[F] = _interpreter

  /** The orchestrator bound to this context via [[bind]]; `null` until then. */
  private[runtime] def orchestrator: Orchestrator[F] = _orchestrator

  /** Binds `scheduler` to this context and creates the built-in system processes. Must run before [[Scheduler.start]].
    */
  def bind(scheduler: Scheduler[F]): F[Unit] =
    effect.delay {
      require(_scheduler == null, "the scheduler is already bound")
      _scheduler = scheduler
    } >> createSysProcesses

  /** Binds `interpreter` to this context. Must run before [[Scheduler.start]]. */
  def bind(interpreter: Interpreter[F]): F[Unit] =
    effect.delay {
      require(_interpreter == null, "the interpreter is already bound")
      _interpreter = interpreter
    }

  /** Binds `orchestrator` to this context. Must run before the first event is sent. */
  def bind(orchestrator: Orchestrator[F]): F[Unit] =
    effect.delay {
      require(_orchestrator == null, "the orchestrator is already bound")
      _orchestrator = orchestrator
    }

  private[runtime] def createSysProcesses: F[Unit] =
    for
      sysProcesses <- effect.delay(List(new SystemProcess[F], new Noop[F]))
      states       <- Monad.sequence(sysProcesses.map(ProcessState(_, config, clock)))
      _            <- effect.delay(states.foreach(state => processes.put(state.process.ref, state)))
    yield ()

  /** Sends `envelope` to its receiver. A send made while the application replays its journal waits until it is live. */
  def send(envelope: Envelope, position: Option[EffectKey]): F[SubmissionResult] =
    if replaying then effect.delay(pendingDeliveries.add(Deliver(envelope, None, position))).as(Ok)
    else orchestrator.deliver(envelope, position)

  /** Registers `child` under `parent` in the supervision graph. The child receives a fresh [[ProcessState]] (mailbox,
    * locks) and is wired into the [[Context]] but does not automatically receive lifecycle events - see
    * [[registerAndStart]].
    *
    * @return
    *   the child's [[ProcessRef]], which equals `child.ref`.
    * @throws io.parapet.exceptions.UnknownProcessException
    *   if `parent` is not registered.
    */
  def register(parent: ProcessRef.Unknown, child: Process[F, ?]): F[ProcessRef.Unknown] =
    register(parent, child, None)

  /** Registers `child` from the handler of the stored event `eventSeq`, or from anywhere else when it is None. */
  private[runtime] def register(
      parent: ProcessRef.Unknown,
      child: Process[F, ?],
      eventSeq: Option[Long]
  ): F[ProcessRef.Unknown] =
    effect.suspend {
      val parentState = processes.get(parent)
      if parentState == null then
        effect.raiseError(UnknownProcessException(s"process cannot be registered because parent $parent doesn't exist"))
      else
        validateReplayConfiguration(child) >> effect.suspend {
          child.init(self)
          ProcessState(child, config, clock).flatMap { state =>
            effect
              .delay {
                if processes.putIfAbsent(child.ref, state) != null then
                  throw new IllegalStateException(s"duplicated process. ref = ${child.ref}")
              }
              .flatMap { _ =>
                orchestrator
                  .recordRegistration(parent, child.ref, eventSeq)
                  .handleErrorWith { error =>
                    effect.delay(processes.remove(child.ref, state)).flatMap(_ => effect.raiseError(error))
                  } >> effect.delay {
                  parents.put(child.ref, parent)
                  graph.computeIfAbsent(parent, _ => ListBuffer.empty)
                  graph.computeIfPresent(parent, (_, values) => values :+ child.ref)
                  child.ref
                }
              }
          }
        }
    }

  /** Validates the recovery metadata required by a process before it can receive deliveries. */
  private def validateReplayConfiguration(process: Process[F, ?]): F[Unit] =
    if !journalEnabled || !process.isInstanceOf[Replayable] then effect.pure(())
    else
      process.eventCodec match
        case None =>
          effect.raiseError(
            new IllegalStateException(s"replayable process ${process.ref} does not provide an event codec")
          )
        case Some(_) => effect.pure(())

  /** Direct children of `parent` in the supervision graph. */
  def child(parent: ProcessRef.Unknown): Vector[ProcessRef.Unknown] =
    graph.getOrDefault(parent, ListBuffer.empty).toVector

  /** Registers a child and schedules [[io.parapet.Event.Initialize]] followed by [[io.parapet.Event.Start]].
    */
  def registerAndStart(parent: ProcessRef.Unknown, process: Process[F, ?]): F[SubmissionResult] =
    registerAndStart(parent, process, None)

  private[runtime] def registerAndStart(
      parent: ProcessRef.Unknown,
      process: Process[F, ?],
      eventSeq: Option[Long]
  ): F[SubmissionResult] =
    register(parent, process, eventSeq) >> sendLifecycleEvent(process.ref, Initialize) >> sendStartEvent(process.ref)

  private[parapet] def sendStartEvent(processRef: ProcessRef.Unknown): F[SubmissionResult] =
    sendLifecycleEvent(processRef, Start)

  private[parapet] def sendLifecycleEvent(
      processRef: ProcessRef.Unknown,
      event: Event.SystemEvent
  ): F[SubmissionResult] =
    effect.suspend(orchestrator.deliver(Envelope(ProcessRef.SystemRef, event, processRef), None))

  /** Registers a batch of root processes and schedules [[io.parapet.Event.Initialize]] followed by
    * [[io.parapet.Event.Start]].
    */
  def registerAll(processes0: List[Process[F, ?]]): F[List[ProcessRef.Unknown]] =
    registerAll(ProcessRef.SystemRef, processes0)

  /** Registers and activates a batch of processes under `parent`. */
  def registerAll(parent: ProcessRef.Unknown, processes0: List[Process[F, ?]]): F[List[ProcessRef.Unknown]] =
    for
      refs <- Monad.sequence(processes0.map(register(parent, _)))
      _    <- Monad.sequence(processes0.map(p => sendLifecycleEvent(p.ref, Initialize) >> sendStartEvent(p.ref)))
    yield refs

  /** Restores and replays the application, then schedules [[io.parapet.Event.Start]] for the live phase. */
  private[parapet] def boot(processes0: List[Process[F, ?]], interpreter: Interpreter[F]): F[Unit] =
    val recovery = new Recovery(self, interpreter)
    effect.delay {
      bootMode = BootMode.Replaying
    } >>
      recovery.seedSequencers() >>
      recovery.boot(processes0) >>
      effect.delay {
        bootMode = BootMode.Live
      } >> Monad.sequence(getProcesses.map(process => sendStartEvent(process.ref))).void >>
      recovery.deliverWaiting() >>
      Monad.sequenceDiscard(
        pendingDeliveries.asScala.toList.map(task => orchestrator.deliver(task.envelope, task.position).void)
      ) >>
      effect.delay(pendingDeliveries.clear()) >>
      recovery.recordInterrupted()

  /** Durable journal delivery-sequence high-water, if any; seeds the delivery counter at boot. */
  private[parapet] def journalMaxSeq: F[Option[Long]] = deliveryJournal.fold(effect.pure(Option.empty[Long]))(_.maxSeq)

  /** The highest delivery `seq` in any effect log, if any; it also seeds the delivery counter at boot. */
  private[parapet] def effectsMaxSeq: F[Option[Long]] = effectJournal.fold(effect.pure(Option.empty[Long]))(_.maxSeq)

  /** Durable journal envelope-id high-water, if any. */
  private[parapet] def journalMaxEnvelopeId: F[Option[Long]] =
    deliveryJournal.fold(effect.pure(Option.empty[Long]))(_.maxEnvelopeId)

  /** Snapshot of every [[Process]] currently registered (system + user). */
  def getProcesses: List[Process[F, ?]] =
    processes.values().asScala.map(_.process).toList

  /** Looks up a process by ref. */
  def getProcess(ref: ProcessRef.Unknown): Option[Process[F, ?]] =
    getProcessState(ref).map(_.process)

  /** Looks up the runtime state (mailbox + lifecycle flags) of a process. */
  def getProcessState(ref: ProcessRef.Unknown): Option[ProcessState[F]] =
    Option(processes.get(ref))

  /** Marks the process as terminated, completing its termination signal. Returns `true` if this call was the one that
    * flipped the flag (idempotent across concurrent callers).
    */
  def interrupt(ref: ProcessRef.Unknown): F[Boolean] =
    getProcessState(ref) match
      case Some(state) => state.terminate
      case None        => effect.pure(false)

  /** Removes the process and all its descendants from the registry and from the supervision graph. It does not stop
    * them. Returns `true` if the process was registered.
    */
  def remove(ref: ProcessRef.Unknown): F[Boolean] =
    effect.delay(removeWithChildren(ref))

  private def removeWithChildren(ref: ProcessRef.Unknown): Boolean =
    val children = graph.remove(ref)
    if children != null then children.toList.foreach(removeWithChildren)
    val parent = parents.remove(ref)
    if parent != null then graph.computeIfPresent(parent, (_, values) => values -= ref)
    processes.remove(ref) != null

/** Factory and inner types supporting [[Context]]. */
object Context:
  private val NanosPerMilli = 1_000_000L

  /** Allocates a new [[Context]] in `F`. `config.snapshot.enabled` / `config.journal.enabled` are the switches: when a
    * feature is on its storage must be provided, when off the storage is ignored.
    */
  def apply[F[_]](
      config: ParConfig,
      eventTransformers: EventTransformers,
      snapshotStorage: Option[SnapshotStorage[F]] = None,
      journalStorage: Option[JournalStore[F]] = None
  )(using effect: Effect[F], parallel: Parallel[F]): F[Context[F]] =
    for
      snapshots <- buildWithStorage(config.snapshot.enabled, snapshotStorage, "snapshotting")(
        SnapshotManager[F](_, Clock(), config.snapshot.queueCapacity)
      )
      // The delivery journal closes the store when it stops.
      deliveryJournal <- buildWithStorage(config.journal.enabled, journalStorage, "journal")(store =>
        store.open().map(_ => DeliveryJournal.fresh(store, config.journal))
      )
      // The effect logs are local files under the journal's data directory, whatever the delivery store is. The effect
      // journal closes its store when it stops.
      effectJournal <-
        if !config.journal.enabled then effect.pure(None)
        else
          val store = new EffectStore[F](config.journal)
          store.open().map(_ => Some(new EffectJournal[F](store, config.journal)))
    yield new Context[F](config, eventTransformers, snapshots, deliveryJournal, effectJournal)

  private def buildWithStorage[F[_], S, M](enabled: Boolean, storage: Option[S], name: String)(
      build: S => F[M]
  )(using effect: Effect[F]): F[Option[M]] =
    if !enabled then effect.pure(None)
    else
      storage match
        case Some(s) => build(s).map(Some(_))
        case None    => effect.raiseError(new IllegalStateException(s"$name is enabled but no storage was provided"))

  final class FiberTracker[F[_]](using effect: Effect[F]) {
    private val tasks  = ConcurrentHashMap[String, EffectFiber[F, ?]]()
    private val closed = new AtomicBoolean()

    def add(id: String, fiber: EffectFiber[F, ?]): F[Unit] =
      effect.delay {
        require(!closed.get())
        tasks.compute(
          id,
          (_, old) => {
            require(old == null, "duplicated id: " + id)
            fiber
          }
        )
      }

    def remove(id: String): F[Unit] =
      effect.delay(tasks.remove(id))

    def waitForCompletion: F[Unit] =
      effect.delay(tasks.values().asScala.toList).flatMap(all => Monad.sequenceDiscard(all.map(_.join.void)))

    def size: F[Int] =
      effect.delay(tasks.size)

    private def cancelAll: F[Unit] =
      effect.delay(tasks.values().asScala.toList).flatMap(all => Monad.sequenceDiscard(all.map(_.cancel)))

    def clear: F[Unit] =
      effect.delay(tasks.clear())

    def close: F[Unit] = cancelAll >> clear
  }

  /** Per-process runtime state held by the [[Context]].
    *
    * Wraps the mailbox `queue`, the user-defined [[Process]] instance, and the lifecycle flags ([[terminate]] /
    * [[stop]] / [[suspend]]) consulted by the scheduler.
    *
    * @param queue
    *   the task mailbox dedicated to this process.
    * @param process
    *   the user-defined behavior.
    * @param terminationSignal
    *   fires once when the process is fully torn down; awaited by supervision logic and external callers.
    * @param mailboxLock
    *   held while an event is stored in the journal and put into the mailbox, so both have the same order.
    */
  final class ProcessState[F[_]](
      queue: TaskQueue[F],
      val process: Process[F, ?],
      val terminationSignal: Deferred[F, Unit],
      val mailboxLock: Lock[F],
      clock: Clock
  )(using effect: Effect[F]):

    private val terminatedRef     = new AtomicBoolean(false)
    private val stoppedRef        = new AtomicBoolean(false)
    private val suspendedRef      = new AtomicBoolean(false)
    private val fiberTracker      = new FiberTracker[F]
    private val backgroundTracker = new FiberTracker[F]()
    private val processLock       = new ProcessState.ProcessLock[F]

    /** Snapshot-cadence bookkeeping.
      */
    val checkpoints: CheckpointTracker = new CheckpointTracker(clock)

    /** Whether this process opts into snapshotting. */
    val snapshotable: Boolean = process.isInstanceOf[Snapshotable]

    /** Whether this process opts into delivery and effect recovery. */
    val replayable: Boolean = process.isInstanceOf[Replayable]

    /** The forks and offloads of the current delivery. */
    def fibers: FiberTracker[F] =
      fiberTracker

    /** The background jobs of this process. */
    def background: FiberTracker[F] =
      backgroundTracker

    /** Non-blocking enqueue; returns `false` when the mailbox is full. */
    def tryPut(task: Task[F]): F[Boolean] =
      queue.tryEnqueue(task)

    /** Non-blocking dequeue; returns `None` when the mailbox is empty. */
    def tryTakeTask: F[Option[Task[F]]] =
      queue.tryDequeue

    /** Marks the process as terminated and fires [[terminationSignal]]. Idempotent - returns `true` only on the call
      * that first flipped the flag.
      */
    def terminate: F[Boolean] =
      effect.delay(terminatedRef.compareAndSet(false, true)).flatMap {
        case true  => terminationSignal.complete(()).as(true)
        case false => effect.pure(false)
      }

    /** Sets the "stopped" flag (graceful shutdown initiated). Idempotent. */
    def stop(): F[Boolean] =
      effect.delay(stoppedRef.compareAndSet(false, true))

    /** True once [[terminate]] has run. */
    def terminated: F[Boolean] =
      effect.pure(terminatedRef.get())

    /** True once [[stop]] has run. */
    def stopped: F[Boolean] =
      effect.pure(stoppedRef.get())

    /** True if the current delivery has tracked forks or offloads, ended or not. */
    def hasFibers: F[Boolean] =
      fibers.size.map(_ > 0)

    /** True if a worker currently holds the per-process lock. */
    def acquired: F[Boolean] =
      processLock.acquired

    /** Tries to acquire the per-process lock; returns `true` on success. The scheduler uses this to enforce the
      * per-process serialization guarantee.
      */
    def acquire: F[Boolean] =
      processLock.acquire

    /** Releases the per-process lock previously acquired via [[acquire]]. */
    def release: F[Boolean] =
      processLock.release

    /** True if the process is currently suspended. */
    def suspended: F[Boolean] =
      effect.pure(suspendedRef.get())

    /** Pauses dispatch for this process. Throws if already suspended. */
    def suspend: F[Unit] =
      effect.delay {
        if !suspendedRef.compareAndSet(false, true) then
          throw new IllegalStateException(s"process[${process.ref}] is already suspended")
        ()
      }

    /** Resumes a previously suspended process. Throws if not suspended. */
    def resume: F[Unit] =
      effect.delay {
        if !suspendedRef.compareAndSet(true, false) then
          throw new IllegalStateException(s"process[${process.ref}] is not suspended")
        ()
      }

  /** Per-process snapshot-cadence counters that drive snapshots creation speed.
    *
    * Changed only by the worker that holds the lock of the process. [[due]] can also be called without that lock, but
    * the answer may be old by then, so the worker checks it again.
    */
  final class CheckpointTracker(clock: Clock):
    @volatile private var eventsSinceSnapshot = 0
    private var lastSeq                       = 0L
    @volatile private var lastSnapshotNanos   = Long.MinValue

    /** Sets the snapshot boundary of a restored state, before any delivery is consumed. */
    def initLastSeq(seq: Long): Unit = {
      require(seq >= 0, "seq >= 0 ")
      if (lastSeq == 0) lastSeq = seq
    }

    /** Records that the delivery at `seq` was consumed. The first delivery anchors the time-cadence window, so the
      * earliest time-triggered snapshot is one interval after the process first did work.
      */
    def onDelivered(seq: Long): Unit =
      if seq < lastSeq then throw IllegalStateException(s"seq=$seq < lastSeq=$lastSeq")
      eventsSinceSnapshot += 1
      lastSeq = seq
      if lastSnapshotNanos == Long.MinValue then lastSnapshotNanos = clock.nanoTime

    /** Records that a delivery with no `seq`, one that is not journaled, was consumed. It counts toward the cadence,
      * and the snapshot boundary stays where it is.
      */
    def onDelivered(): Unit = onDelivered(lastSeq)

    /** Resets the cadence stats after a snapshot was taken. */
    def onSnapshot(): Unit =
      eventsSinceSnapshot = 0
      lastSnapshotNanos = clock.nanoTime

    /** True when at least one delivery has been consumed since the last snapshot. */
    def dirty: Boolean =
      eventsSinceSnapshot > 0

    /** True when a snapshot is due: either the `maxEvents` ceiling is reached, or - when `maxIntervalMillis > 0` - that
      * much wall-clock time has elapsed since the last snapshot while state is dirty.
      */
    def due(maxEvents: Int, maxIntervalMillis: Long): Boolean =
      eventsSinceSnapshot >= maxEvents ||
        (maxIntervalMillis > 0 && dirty && clock.nanoTime - lastSnapshotNanos >= maxIntervalMillis * NanosPerMilli)

    /** The snapshot boundary: the `seq` of the last journaled delivery the state includes, which a snapshot taken now
      * is stamped with. 0 when the state includes none.
      */
    def lastDeliveredSeq: Long =
      lastSeq

  /** Helpers and the lock primitive used by [[ProcessState]]. */
  object ProcessState:
    /** Cooperative lock guarding "exactly one worker handling at a time" for a process.
      *
      * The `lockSentinel` flag distinguishes between a release that races with a fresh acquire (in which case we must
      * re-notify) and a clean release. The scheduler relies on this signal to decide whether to re-enqueue a
      * notification.
      */
    final class ProcessLock[F[_]](using effect: Effect[F]):
      private val lock         = new AtomicBoolean()
      private val lockSentinel = new AtomicBoolean()

      /** Sets the sentinel and reads the lock state in a single step. The sentinel signals that someone consulted the
        * lock between an acquire and a release.
        */
      def acquired: F[Boolean] =
        effect.delay {
          lockSentinel.set(true)
          lock.get()
        }

      /** Tries to flip the lock from `false → true`. Returns `true` if we won. */
      def acquire: F[Boolean] =
        effect.delay(lock.compareAndSet(false, true))

      /** Releases the lock and clears the sentinel. Returns `true` if no concurrent `acquired`-style poll observed the
        * lock since it was acquired (i.e. it's safe to skip a re-notify).
        */
      def release: F[Boolean] =
        effect.delay {
          lock.compareAndSet(true, false)
          !lockSentinel.compareAndSet(true, false)
        }

    /** Builds a fresh [[ProcessState]], honoring the process's overridden mailbox size or falling back to the global
      * default. The mailbox of a process whose events are stored has no limit: a stored event cannot be refused.
      */
    def apply[F[_]](process: Process[F, ?], config: ParConfig, clock: Clock)(using
        effect: Effect[F]
    ): F[ProcessState[F]] =
      val processBufferSize =
        if config.journal.enabled && process.isInstanceOf[Replayable] then -1
        else if process.bufferSize != -1 then process.bufferSize
        else config.processBufferSize

      for
        queue <-
          if processBufferSize == -1 then Queue.unbounded[F, Task[F]]
          else Queue.bounded[F, Task[F]](processBufferSize)
        terminationSignal <- Deferred[F, Unit]()
        mailboxLock       <- Lock[F]()
      yield new ProcessState[F](queue, process, terminationSignal, mailboxLock, clock)
