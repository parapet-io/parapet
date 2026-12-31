package io.parapet.runtime

import com.typesafe.scalalogging.Logger
import io.parapet.effect.Monad.*
import io.parapet.effect.{Effect, Queue}
import io.parapet.journal.effect.EffectKey
import io.parapet.runtime.Context.ProcessState
import io.parapet.runtime.Scheduler.*
import io.parapet.utils.LoggerWrapper
import io.parapet.{Event, ProcessRef}
import org.slf4j.LoggerFactory

import scala.concurrent.duration.{DurationInt, FiniteDuration}

/** Drains the mailboxes of processes on a pool of worker fibers. What happens to an event on its way into a mailbox,
  * and when it is taken out, is the work of the [[Orchestrator]].
  *
  * Only one worker holds a process's lock at a time, so a process handles one event at a time.
  *
  * Implementations are expected to be thread-safe.
  */
trait Scheduler[F[_]]:
  /** Runs the worker pool. Returns only when the pool stops; the shutdown is in an [[Effect.guarantee]] inside the
    * implementation.
    */
  def start: F[Unit]

  /** Wakes a worker for `processState`, whose mailbox `task` was just put into. Does nothing while a worker drains that
    * mailbox, because it will find the task.
    */
  def maybeSignal(processState: ProcessState[F], task: Deliver[F]): F[Unit]

/** Companion holding scheduler primitives, configuration, and the default implementation. */
object Scheduler:
  /** Wakes a worker for a process, so that it looks at the process again. No handler ever gets it. */
  case object Wake extends Event

  /** A single notification placed on the scheduler's signal queue, instructing workers to pull from the addressed
    * process's mailbox.
    */
  final case class Signal(envelope: Envelope):
    override def toString: String =
      s"Signal($envelope)"

  /** Algebra of work items the scheduler accepts. Currently only [[Deliver]] but the type is sealed to allow future
    * expansion (e.g. timers, cron).
    */
  sealed trait Task[F[_]]

  /** Deliver `envelope` to its addressed process.
    *
    * @param seq
    *   the number of the event in the delivery journal, or None when it is not stored.
    * @param position
    *   the place of the send in its handler. Not recorded yet.
    */
  final case class Deliver[F[_]](envelope: Envelope, seq: Option[Long] = None, position: Option[EffectKey] = None)
      extends Task[F]

  /** A mailbox holding [[Task]]s for a single process. */
  type TaskQueue[F[_]] = Queue[F, Task[F]]

  /** Builds the default [[SchedulerImpl]] with an unbounded MPMC signal queue. */
  def apply[F[_]](
      config: SchedulerConfig,
      context: Context[F]
  )(using effect: Effect[F], schedulerRuntime: SchedulerRuntime[F]): F[Scheduler[F]] =
    SchedulerImpl.apply(config, context)

  /** @param numberOfWorkers
    *   number of worker fibers to spin up; must be positive.
    * @param numberOfSignalQueues
    *   number of signal queues the scheduler uses. With `1` every worker blocks on a single MPMC queue and every
    *   producer enqueues onto it. With `N > 1` the queue is sharded into `N` independent MPMC queues: producers
    *   round-robin their submissions across them and workers prefer their own home queue with work stealing as a
    *   fallback. The effective queue count is `min(numberOfSignalQueues, numberOfWorkers)`. The recommended ratio is
    *   `numberOfSignalQueues == numberOfWorkers` - it gives every worker its own home queue (no consumer-side
    *   contention) and spreads producer pressure across `N` shards. Values smaller than `numberOfWorkers` are also
    *   legal; multiple workers will share a home queue and contend on its head.
    * @param mailboxSlice
    *   maximum number of events a single worker may drain from one process's mailbox before yielding back to the signal
    *   queue. Bounds how long a process with a long backlog can monopolize its worker, which keeps the scheduler fair
    *   when a slow / chatty process shares a worker pool with quick ones. Set to `Int.MaxValue` to drain entire
    *   mailboxes without yielding.
    */
  final case class SchedulerConfig(
      numberOfWorkers: Int,
      numberOfSignalQueues: Int = 1,
      mailboxSlice: Int = 256
  ):
    require(numberOfWorkers > 0, s"numberOfWorkers must be positive, got $numberOfWorkers")
    require(numberOfSignalQueues > 0, s"numberOfSignalQueues must be positive, got $numberOfSignalQueues")
    require(mailboxSlice > 0, s"mailboxSlice must be positive, got $mailboxSlice")

  object SchedulerConfig:
    /** Defaults to one worker per available CPU and one signal queue per worker.
      *
      * The 1:1 worker-to-queue ratio gives every worker its own home queue (zero consumer-side contention) and lets
      * producers round-robin across `N` shards so per-queue producer pressure is `producers / N`. The work-stealing
      * fallback in [[SchedulerImpl.Worker.nextSignal]] keeps the topology correct under skew.
      */
    val default: SchedulerConfig =
      val cores = Runtime.getRuntime.availableProcessors()
      SchedulerConfig(numberOfWorkers = cores, numberOfSignalQueues = cores)

  /** Internal "wake up and check the mailbox" event the scheduler enqueues after a release if there are still pending
    * tasks.
    */
  private[runtime] case object NotifyEvent extends Event

  /** Default [[Scheduler]] implementation backed by a pool of [[SchedulerImpl.Worker]] fibers reading from one or more
    * signal queues.
    *
    * Tasks land in per-process mailboxes via [[Orchestrator.deliver]]. The mailbox is the authoritative source of
    * events; the signal queue is purely a wake-up mechanism. A worker that wins the race for a process's lock drains
    * that mailbox sequentially, guaranteeing per-process serialization while still parallelizing across processes.
    *
    * ### Signal-queue topology
    *
    * When `SchedulerConfig.numberOfSignalQueues == 1` every worker blocks on a single shared queue and every producer
    * enqueues onto it.
    *
    * When `numberOfSignalQueues > 1` the queue is sharded:
    *   - Producers select a queue round-robin via [[submitCounter]] (one atomic increment per signal).
    *   - Each worker is assigned a **home queue** via `workerIndex % signalQueueCount`. It prefers its own queue and
    *     falls back to a single-pass **work-stealing scan** across siblings before blocking on home.
    *   - Correctness is preserved regardless of topology because the per-process lock still serializes execution. A
    *     stolen signal that loses the acquire race simply falls through and the mailbox remains consistent.
    */
  final class SchedulerImpl[F[_]](
      config: SchedulerConfig,
      context: Context[F],
      signalQueues: Vector[Queue[F, Signal]]
  )(using effect: Effect[F], schedulerRuntime: SchedulerRuntime[F])
      extends Scheduler[F]:

    private val logger = LoggerWrapper(Logger(LoggerFactory.getLogger(getClass.getCanonicalName)))

    private val numberOfQueues: Int = signalQueues.length

    /** Round-robin cursor for [[selectSubmitQueue]]. Long-typed so overflow is a non-concern.
      */
    private val submitCounter: java.util.concurrent.atomic.AtomicLong =
      new java.util.concurrent.atomic.AtomicLong(0L)

    /** Chooses a signal queue for a newly submitted signal via round-robin.
      *
      * `Math.floorMod` is used (rather than `%`) so the index stays in `[0, numberOfQueues)` even after the counter
      * eventually goes negative on overflow - it never will in any realistic deployment, but the code is correct
      * without relying on that.
      *
      * Single-queue installations bypass the counter. Multi-queue installations pay exactly one atomic increment per
      * submit regardless of the producer count.
      */
    private def selectSubmitQueue(): Queue[F, Signal] =
      if numberOfQueues == 1 then signalQueues(0)
      else signalQueues(Math.floorMod(submitCounter.getAndIncrement(), numberOfQueues))

    override def start: F[Unit] =
      // TEMP FIX:
      // Refuse to go live unless this scheduler is the one bound into its context (Context.bind must have run). This
      // makes bind-before-start a checked precondition rather than a convention, so submits from Context reach us.
      effect.suspend {
        if context.scheduler ne this then
          effect.raiseError(
            new IllegalStateException("Scheduler.start called before Context.bind(scheduler); bind the scheduler first")
          )
        else startWorkers
      }

    private def startWorkers: F[Unit] =
      val runWorkers =
        effect.delay(createWorkers).flatMap(workers => schedulerRuntime.runSchedulerWorkers(workers.map(_.run)))

      effect.guarantee(runWorkers) {
        context.orchestrator.stopAll >>
          context.stopSnapshotting >>
          logger.info("scheduler has been shut down")
      }

    override def maybeSignal(processState: ProcessState[F], task: Deliver[F]): F[Unit] =
      processState.acquired.flatMap {
        case true =>
          logger.debug(
            s"Scheduler::maybeSignal(ps=${processState.process}, task=$task) - lock is already acquired. do not notify"
          )
        case false =>
          effect.suspend(selectSubmitQueue().enqueue(Signal(task.envelope))) >>
            logger.debug(
              s"Scheduler::maybeSignal(ps=${processState.process}, task=$task) - added to notification queue. id:${task.envelope.id}"
            )
      }

    private def createWorkers: List[SchedulerImpl.Worker[F]] =
      (0 until config.numberOfWorkers)
        .map(index =>
          SchedulerImpl.Worker[F](
            name = s"worker-${index + 1}",
            homeQueueIdx = index % numberOfQueues,
            mailboxSlice = config.mailboxSlice,
            context = context,
            signalQueues = signalQueues
          )
        )
        .toList

  /** Helpers and the [[Worker]] type for [[SchedulerImpl]]. */
  object SchedulerImpl:

    /** How long an idle worker waits on its home queue before waking up to re-check for work.
      */
    private val IdleWakeupInterval: FiniteDuration = 50.millis

    def apply[F[_]](
        config: SchedulerConfig,
        context: Context[F]
    )(using effect: Effect[F], schedulerRuntime: SchedulerRuntime[F]): F[Scheduler[F]] =
      // Cap the queue count at the worker count so every queue has a home worker by index. Configurations with
      // `numberOfSignalQueues > numberOfWorkers` are silently truncated; producers will still round-robin across
      // the surviving queues.
      val signalQueueCount = math.min(config.numberOfSignalQueues, config.numberOfWorkers)

      io.parapet.effect.Monad
        .sequence(List.fill(signalQueueCount)(Queue.unbounded[F, Signal]))
        .map(queues => new SchedulerImpl[F](config, context, queues.toVector))

    /** A worker fiber that pulls signals from its home queue (or steals from siblings), races for per-process locks,
      * and drains the acquired process mailbox.
      *
      * Multiple workers run in parallel; per-process exclusivity is provided by the cooperative lock in
      * [[Context.ProcessState]], independent of which signal queue surfaced the event.
      *
      * @param homeQueueIdx
      *   index of this worker's preferred signal queue within `signalQueues`.
      * @param signalQueues
      *   all signal queues registered with the scheduler. When size is 1 the worker collapses to a blocking `dequeue`
      *   on the single queue (no work-stealing scan).
      */
    final case class Worker[F[_]](
        name: String,
        homeQueueIdx: Int,
        mailboxSlice: Int,
        context: Context[F],
        signalQueues: Vector[Queue[F, Signal]]
    )(using effect: Effect[F]):
      private val logger      = LoggerWrapper(Logger(LoggerFactory.getLogger(s"parapet-scheduler.$name")))
      private val numOfQueues = signalQueues.length
      private val homeQueue   = signalQueues(homeQueueIdx)

      /** Attempts to steal a signal from any sibling queue. Does a single pass over the siblings starting immediately
        * after the home index, returning the first non-empty `tryDequeue` result.
        */
      private def trySteal: F[Option[Signal]] = {
        def attempt(cursor: Int, remaining: Int): F[Option[Signal]] =
          if remaining <= 0 then effect.pure(None)
          else
            signalQueues(cursor).tryDequeue.flatMap {
              case some @ Some(_) => effect.pure(some)
              case None           => attempt((cursor + 1) % numOfQueues, remaining - 1)
            }

        attempt((homeQueueIdx + 1) % numOfQueues, numOfQueues - 1)
      }

      /** Fetches the next signal to process: home -> steal -> bounded wait on home, then retry. */
      private def nextSignal: F[Signal] =
        if numOfQueues == 1 then homeQueue.dequeue
        else
          def loop: F[Signal] =
            homeQueue.tryDequeue.flatMap {
              case Some(signal) => effect.pure(signal)
              case None         =>
                trySteal.flatMap {
                  case Some(signal) => effect.pure(signal)
                  case None         =>
                    homeQueue.tryDequeue(SchedulerImpl.IdleWakeupInterval).flatMap {
                      case Some(signal) => effect.pure(signal)
                      case None         => loop
                    }
                }
            }
          loop

      def run: F[Unit] =
        def step: F[Unit] =
          logger.debug(s"worker[$name] waiting for a signal (home=$homeQueueIdx, queues=$numOfQueues)") >>
            nextSignal.flatMap { signal =>
              logger.debug(s"worker[$name] received signal: $signal") >>
                (context.getProcessState(signal.envelope.receiver) match
                  case Some(processState) =>
                    processState.acquire.flatMap {
                      case true =>
                        logger.debug(s"worker[$name] acquired process: ${signal.envelope.receiver} lock") >>
                          run(processState) >> step
                      case false =>
                        step
                    }
                  case None =>
                    // Benign teardown race: a process can be removed (e.g. after Stop) while leftover signals for it
                    // are still in the signal queue. The mailbox is the source of truth, signals are only wake-up
                    // tokens, so a stale signal here means "wake-up for an already-drained-and-removed process" - no
                    // event is lost. Logged at debug, because it happens after most asks: their channel is removed.
                    logger.debug(s"worker[$name] no such process. signal: $signal") >> step)
            }

        step

      /** Drains up to [[mailboxSlice]] events from `processState`'s mailbox before yielding back to the signal queue.
        * The slice provides cooperative fairness: a process with a long backlog cannot monopolize its worker while
        * sibling processes wait for service.
        *
        * `Wake` is internal to the runtime and not a user event, so it does not consume slice budget. A
        * `blocking { ... }` handoff exits the slice early via [[waitForCompletion]] regardless of how many events have
        * been processed; the completion fiber re-arms the notify pathway.
        *
        * Two distinct release/notify protocols are used:
        *
        *   - **Empty mailbox** ([[releaseWithOptNotify]]). The submit-side optimization in [[maybeSignal]] skips notify
        *     whenever it observes the lock held, on the assumption that the running drainer will drain to empty before
        *     releasing. The lock's sentinel mediates that handshake. Therefore, when the mailbox is genuinely empty,
        *     the standard release-then-maybe-notify path is correct: it notifies iff a submitter raced with us
        *     (sentinel set), and otherwise releases cleanly.
        *   - **Slice exhausted with mailbox potentially non-empty** ([[releaseAndNotify]]). We are yielding mid-drain.
        *     The submit-side optimization may have already skipped notifies (because we held the lock), and the
        *     sentinel may have been cleared by an earlier slice boundary, so we cannot rely on `release`'s return value
        *     to decide whether a wake-up is owed. We must unconditionally re-notify so that some worker resumes the
        *     remaining mailbox. The cost is at most one wasted signal per slice when the mailbox happens to be empty at
        *     the boundary - bounded by `1 / mailboxSlice`.
        *
        * Per-(submitter, receiver) FIFO is preserved across slice boundaries because the mailbox is the single source
        * of order; whichever worker wins the next acquire continues draining from where the previous left off.
        */
      private def run(processState: ProcessState[F]): F[Unit] =
        def step(remaining: Int): F[Unit] =
          if remaining <= 0 then
            logger.debug(
              s"worker[$name]::run(${processState.process}) slice exhausted; yielding back to signal queue"
            ) >> releaseAndNotify(processState)
          else
            processState.tryTakeTask.flatMap {
              case Some(task: Deliver[F]) =>
                if task.envelope.event.isInstanceOf[Scheduler.Wake.type] then step(remaining)
                else
                  context.orchestrator.handle(processState, task) >>
                    processState.hasFibers.flatMap {
                      case true  => waitForCompletion(processState, task)
                      case false =>
                        context.orchestrator.processed(processState, task) >> step(remaining - 1)
                    }
              case Some(task) =>
                effect.raiseError(new UnsupportedOperationException(s"unsupported task type: $task"))
              case None =>
                context.orchestrator.maybeSnapshot(processState) >> releaseWithOptNotify(processState)
            }

        logger.debug(s"worker[$name]::run(${processState.process}) slice=$mailboxSlice") >> step(mailboxSlice)

      private def waitForCompletion(processState: ProcessState[F], task: Deliver[F]): F[Unit] =
        for
          fiberCount <- processState.fibers.size
          _          <- logger.debug(
            s"worker[$name]::waits for $fiberCount forks and offloads to end. process: ${processState.process.ref}"
          )
          // Nothing is reported from here: a fork's outcome goes to its `join`, and an offload logs its failure.
          _ <- effect.start(
            effect.guarantee(
              processState.fibers.waitForCompletion >> context.orchestrator.processed(processState, task)
            ) {
              logger.debug(
                s"worker[$name]:: forks and offloads ended. process: ${processState.process.ref}"
              ) >> processState.fibers.clear >> releaseAndNotify(processState)
            }
          )
        yield ()

      /** Worker-local notify signals are routed back to this worker's home queue. This keeps the wake-up local
        * (cache-friendly) and avoids adding contention on another worker's queue.
        */
      private def enqueueNotify(ref: ProcessRef.Unknown): F[Unit] =
        homeQueue.enqueue(createNotifySignal(ref))

      private def releaseWithOptNotify(processState: ProcessState[F]): F[Unit] =
        processState.release.flatMap {
          case true =>
            logger.debug(s"process: ${processState.process.ref} has been released. process has no pending events.")
          case false =>
            logger.debug(
              s"process: ${processState.process.ref} has been released. process has some pending events. put notification event into the signal queue."
            ) >> enqueueNotify(processState.process.ref)
        }

      private def releaseAndNotify(processState: ProcessState[F]): F[Unit] =
        logger.debug(
          s"process: ${processState.process.ref} has been released. put notification event into the signal queue"
        ) >> processState.release.flatMap(_ => enqueueNotify(processState.process.ref))

      private def createNotifySignal(ref: ProcessRef.Unknown): Signal =
        Signal(Envelope(ProcessRef.SchedulerRef, NotifyEvent, ref))
