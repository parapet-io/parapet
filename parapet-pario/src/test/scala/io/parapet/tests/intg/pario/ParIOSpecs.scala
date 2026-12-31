package io.parapet.tests.intg.pario

import io.parapet
import io.parapet.{Channel, Event, Process}
import io.parapet.dsl.Dsl.DslF
import io.parapet.Event
import io.parapet.Event.Start
import io.parapet.exceptions.ChannelTimeoutException
import io.parapet.ParConfig
import io.parapet.runtime.Scheduler.SchedulerConfig
import io.parapet.effect.{Outcome, ParIO}
import io.parapet.testutils.EventStore
import io.parapet.tests.intg.BasicParIOSpec
import io.parapet.ProcessRef
import org.scalatest.Ignore
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*

import scala.concurrent.duration.*

class AskSpec extends io.parapet.tests.intg.AskSpec[ParIO] with BasicParIOSpec

class BlockingSpec extends io.parapet.tests.intg.BlockingSpec[ParIO] with BasicParIOSpec

class BackgroundSpec extends io.parapet.tests.intg.BackgroundSpec[ParIO] with BasicParIOSpec

class InnerForkSpec extends io.parapet.tests.intg.InnerForkSpec[ParIO] with BasicParIOSpec

@Ignore
class ChannelSpec extends io.parapet.tests.intg.ChannelSpec[ParIO] with BasicParIOSpec:
  override val config: ParConfig = ParConfig(-1, SchedulerConfig(1))

class DslSpec extends io.parapet.tests.intg.DslSpec[ParIO] with BasicParIOSpec

class DynamicProcessCreationSpec extends io.parapet.tests.intg.DynamicProcessCreationSpec[ParIO] with BasicParIOSpec

class ErrorHandlingSpec extends io.parapet.tests.intg.ErrorHandlingSpec[ParIO] with BasicParIOSpec

class EventDeliverySpec extends io.parapet.tests.intg.EventDeliverySpec[ParIO] with BasicParIOSpec

class RecoveryContractSpec extends io.parapet.tests.intg.RecoveryContractSpec[ParIO] with BasicParIOSpec

class ProcessBehaviourSpec extends io.parapet.tests.intg.ProcessBehaviourSpec[ParIO] with BasicParIOSpec

class ProcessLifecycleSpec extends io.parapet.tests.intg.ProcessLifecycleSpec[ParIO] with BasicParIOSpec

class ProcessSpec extends io.parapet.tests.intg.ProcessSpec[ParIO] with BasicParIOSpec

class ReplySpec extends io.parapet.tests.intg.ReplySpec[ParIO] with BasicParIOSpec

class SchedulerCorrectnessSpec
    extends io.parapet.tests.intg.scheduler.SchedulerCorrectnessSpec[ParIO]
    with BasicParIOSpec

// `sbt test` runs a short smoke stress (default `SCHEDULER_STRESS_ITERATIONS=5`). For long-running
// stress use the dedicated `schedulerStress` sbt task which sets iterations to `0` (infinite).
class SchedulerStressSpec extends io.parapet.tests.intg.scheduler.SchedulerStressSpec[ParIO] with BasicParIOSpec

class SchedulerSpec extends io.parapet.tests.intg.scheduler.SchedulerSpec[ParIO] with BasicParIOSpec

class SelfSendSpec extends io.parapet.tests.intg.SelfSendSpec[ParIO] with BasicParIOSpec

class SwitchBehaviorSpec extends io.parapet.tests.intg.SwitchBehaviorSpec[ParIO] with BasicParIOSpec

class AsyncSpec extends AnyFunSuite with BasicParIOSpec:
  import dsl._

  private def calc(d: Int): DslF[ParIO, Int] =
    eval(d * d)

  private def add(left: Outcome[Int], right: Outcome[Int]): Outcome[Int] =
    (left, right) match
      case (Outcome.Succeeded(a), Outcome.Succeeded(b)) => Outcome.Succeeded(a + b)
      case (failed @ Outcome.Failed(_), _)              => failed
      case (_, failed @ Outcome.Failed(_))              => failed
      case _                                            => Outcome.Canceled()

  test("parallel") {
    val eventStore = new EventStore[ParIO, Event]
    val process    = parapet.Process
      .builder[ParIO](ref => { case Event.Start =>
        for
          fibers <- par(List(1, 2, 3, 4, 5, 6, 7, 8, 9, 10).map(calc): _*)
          res    <- fibers.map(_.join).reduce((fa, fb) => fa.flatMap(a => fb.map(b => add(a, b))))
          _      <- eval(res shouldBe Outcome.Succeeded(385))
          _      <- eval(eventStore.add(ref, Event.Stop))
        yield ()
      })
      .build

    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))
  }

@Ignore
class BlockingChannelWithTimeout extends AnyFunSuite with BasicParIOSpec:
  import BlockingChannelWithTimeout.*
  import dsl._

  test("blockingChannelTimeout") {
    val eventStore = new EventStore[ParIO, Event]

    val server = new Process[ParIO, Event] {
      override val ref = ProcessRef("server")

      override def handle: Receive = { case e: ByteEvent =>
        eval(println(s"server received: $e")) ++
          delay(10.seconds) ++
          reply(ByteEvent("res".getBytes))
      }
    }

    val failover = Process
      .builder[ParIO](ref => { case e: ByteEvent =>
        eval(println(s"failover received: $e")) ++ eval(eventStore.add(ref, StringEvent("success")))
      })
      .ref(ProcessRef("failover"))
      .build

    val clientRef = ProcessRef("client")
    val ch        = new Channel[ParIO, ByteEvent](clientRef)
    val client    = Process
      .builder[ParIO](ref => { case Start =>
        register(ref, ch) ++
          blocking {
            ch.send(ByteEvent("request".getBytes()), server.ref, 3.seconds).flatMap {
              case scala.util.Failure(ChannelTimeoutException(_, _)) =>
                eval(println("channel timed out")) ++ ByteEvent("help".getBytes()) ~> failover
              case res =>
                eval(println(s"client received: $res"))
            } ++ ch.send(ByteEvent("request".getBytes()), failover.ref).void
          }
      })
      .ref(clientRef)
      .build

    unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(client, server, failover))).run))
    eventStore.get(failover.ref) shouldBe Seq(StringEvent("success"), StringEvent("success"))
  }

object BlockingChannelWithTimeout:
  final case class ByteEvent(data: Array[Byte]) extends Event:
    override def toString: String = new String(data)

  final case class StringEvent(value: String) extends Event:
    override def toString: String = value
