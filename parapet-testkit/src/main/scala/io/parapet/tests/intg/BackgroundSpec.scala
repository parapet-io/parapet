package io.parapet.tests.intg

import io.parapet.Event
import io.parapet.Event.Start
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers.*
import io.parapet.Process
import io.parapet.testutils.EventStore
import org.scalatest.OptionValues._

import scala.concurrent.duration.DurationInt

abstract class BackgroundSpec[F[_]] extends AnyFunSuite with IntegrationSpec[F] {

  import dsl._
  import BackgroundSpec._

  test("test nested fiber") {
    val eventStore = new EventStore[F, Request]
    val program    = new Process[F, Event]() {

      override def handle: Receive =
        case Start =>
          background {
            fork {
              delay(10.minutes)
            }.void
          }.void ++ Request("test") ~> ref

        case r @ Request(_) => eval(eventStore.add(ref, r))
    }

    unsafeRun(
      eventStore.await(
        1,
        createApp(
          ct.pure(Seq(program))
        ).run
      )
    )
    eventStore.get(program.ref).headOption.value shouldBe Request("test")
  }

}

object BackgroundSpec {
  case class Request(data: String) extends Event
}
