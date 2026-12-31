package io.parapet.tests.intg

import io.parapet.{DeadLetterProcess, Event, Process, ProcessRef}
import io.parapet.Event._
import io.parapet.exceptions.EventHandlingException
import io.parapet.runtime.Envelope
import io.parapet.tests.intg.ErrorHandlingSpec._
import io.parapet.testutils.EventStore
import org.scalatest.OptionValues._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.duration.DurationInt

abstract class ErrorHandlingSpec[F[_]] extends AnyWordSpec with IntegrationSpec[F] {

  import dsl._

  "System" when {
    "process failed to handle an event sent as a notification" should {
      "route the failure to dead letter rather than back to the sender" in {
        val eventStore = new EventStore[F, DeadLetter]
        val deadLetter = new DeadLetterProcess[F] {
          def handle: Receive = { case d: DeadLetter =>
            eval(eventStore.add(ref, d))
          }
        }

        val faultyServer = createFaultyServer[F]

        // A plain `~>` is a notification: nobody is awaiting a reply, so the handler error has no
        // waiter to return to and must surface as a dead letter.
        val client = new Process[F, Event] {
          def handle: Receive = { case Start => Request ~> faultyServer }
        }

        unsafeRun(
          eventStore.await(1, createApp(ct.pure(Seq(client, faultyServer)), Some(ct.pure(deadLetter))).run)
        )

        eventStore.size shouldBe 1
        eventStore.get(deadLetter.ref).headOption.value should matchPattern {
          case DeadLetter(client.`ref`, Request, faultyServer.`ref`, _: EventHandlingException) =>
        }
      }
    }
  }

  "System" when {
    "process doesn't have error handling" should {
      "send the error to dead letter" in {
        val eventStore = new EventStore[F, DeadLetter]
        val deadLetter = new DeadLetterProcess[F] {
          def handle: Receive = { case f: DeadLetter =>
            eval(eventStore.add(ref, f))
          }
        }
        val server = new Process[F, Event] {
          def handle: Receive = { case Request =>
            eval(throw new RuntimeException("server is down"))
          }
        }
        val client = new Process[F, Event] {
          def handle: Receive = { case Start =>
            Request ~> server
          }
        }

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(client, server)), Some(ct.pure(deadLetter))).run))

        eventStore.size shouldBe 1
        eventStore.get(deadLetter.ref).headOption.value should matchPattern {
          case DeadLetter(client.`ref`, Request, server.`ref`, _: EventHandlingException) =>
        }

      }
    }
  }

  "System" when {
    "the sender accepts every event" should {
      "send the error to dead letter and not to the sender" in {
        val eventStore   = new EventStore[F, DeadLetter]
        val clientEvents = new EventStore[F, Event]
        val deadLetter   = new DeadLetterProcess[F] {
          def handle: Receive = { case f: DeadLetter =>
            eval(eventStore.add(ref, f))
          }
        }
        val server = new Process[F, Event] {
          def handle: Receive = { case Request =>
            eval(throw new RuntimeException("server is down"))
          }
        }
        val client = new Process[F, Event] {
          def handle: Receive = {
            case Start => Request ~> server
            case event => eval(clientEvents.add(ref, event))
          }
        }

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(client, server)), Some(ct.pure(deadLetter))).run))

        eventStore.size shouldBe 1
        eventStore.get(deadLetter.ref).headOption.value should matchPattern {
          case DeadLetter(client.`ref`, Request, server.`ref`, _: EventHandlingException) =>
        }
        clientEvents.get(client.ref).collect { case failure: Failure => failure } shouldBe empty
      }
    }
  }

  "System" when {
    "a handler or a guard throws an exception directly" should {
      "send the error to dead letter and go on" in {
        val eventStore = new EventStore[F, Event]
        val deadLetter = new DeadLetterProcess[F] {
          def handle: Receive = { case f: DeadLetter => eval(eventStore.add(ref, f)) }
        }
        val server = new Process[F, Event] {
          def handle: Receive = {
            case ThrowInHandler        => throw new RuntimeException("handler")
            case ThrowInGuard if check => unit
            case Request               => eval(eventStore.add(ref, Request))
          }

          private def check: Boolean = throw new RuntimeException("guard")
        }
        val client = new Process[F, Event] {
          def handle: Receive = { case Start =>
            ThrowInHandler ~> server ++ ThrowInGuard ~> server ++ Request ~> server
          }
        }

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(client, server)), Some(ct.pure(deadLetter))).run))

        eventStore.get(server.ref) shouldBe Seq(Request)
        eventStore.get(deadLetter.ref) should matchPattern {
          case Seq(
                DeadLetter(client.`ref`, ThrowInHandler, server.`ref`, _: EventHandlingException),
                DeadLetter(client.`ref`, ThrowInGuard, server.`ref`, _: EventHandlingException)
              ) =>
        }
      }
    }
  }

  "System" when {
    "the dead letter process fails" should {
      "not send the event to it again" in {
        val eventStore = new EventStore[F, DeadLetter]
        val deadLetter = new DeadLetterProcess[F] {
          def handle: Receive = { case f: DeadLetter =>
            eval(eventStore.add(ref, f)) ++ eval(throw new RuntimeException("dead letter is down"))
          }
        }
        val faultyServer = createFaultyServer[F]
        val client       = new Process[F, Event] {
          def handle: Receive = { case Start =>
            Request ~> faultyServer ++ delay(200.millis) ++ Request ~> faultyServer
          }
        }

        unsafeRun(
          eventStore.await(2, createApp(ct.pure(Seq(client, faultyServer)), Some(ct.pure(deadLetter))).run)
        )

        eventStore.get(deadLetter.ref).map(_.event) shouldBe Seq(Request, Request)
      }
    }
  }

}

object ErrorHandlingSpec {

  def createFaultyServer[F[_]]: Process[F, Event] = new Process[F, Event] {

    import dsl._

    def handle: Receive = { case Request =>
      eval(throw new RuntimeException("server is down"))
    }
  }

  object Request extends Event

  object ThrowInHandler extends Event

  object ThrowInGuard extends Event

}
