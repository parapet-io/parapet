package io.parapet.tests.intg

import io.parapet.dsl.Dsl.DslF
import io.parapet.tests.intg.DslSpec.Request
import io.parapet.testutils.EventStore
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers.*
import io.parapet.{Process, ProcessRef}

import scala.concurrent.duration.DurationInt

abstract class InnerForkSpec[F[_]] extends AnyWordSpec with IntegrationSpec[F] {

  import dsl._
  // The outer fork starts the inner one after a delay, so the scheduler is already waiting for the outer fork.
  "keep the process from its next event until the inner fork ends, when the inner fork starts later" in {
    val eventStore = new EventStore[F, Request]

    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    val innerFork = fork(delay(150.millis) ++ record(eventStore, ProcessRef("1"), "inner"))
    val outFork   = fork(
      delay(200.millis) ++ innerFork.void
    )

    val process = Process
      .builder[F](ref => {
        case Request("first") =>
          outFork.void ++
            record(eventStore, ref, "first")
        case Request("second") => record(eventStore, ref, "second")
      })
      .ref(ProcessRef("1"))
      .build

    val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

    unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process, driver))).run))
    eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("inner"), Request("second"))
  }
}
