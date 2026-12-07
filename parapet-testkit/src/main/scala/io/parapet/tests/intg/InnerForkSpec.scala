package io.parapet.tests.intg

import io.parapet.Event.{Kill, Start, Stop}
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

  // The offload starts the fork after a delay, so the scheduler is already waiting for the offload.
  "keep the process from its next event until a fork started in an offload ends" in {
    val eventStore = new EventStore[F, Request]

    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    val process = Process[F](ref => {
      case Request("first") =>
        offload(delay(100.millis) ++ fork(delay(150.millis) ++ record(eventStore, ref, "inner")).void) ++
          record(eventStore, ref, "first")
      case Request("second") => record(eventStore, ref, "second")
    })
    val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

    unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process, driver))).run))
    eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("inner"), Request("second"))
  }

  "cancel the inner fork when the outer fork is cancelled" in {
    val eventStore = new EventStore[F, Request]

    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    val process = Process[F](ref => { case Start =>
      for
        outer <- fork(fork(dsl.guarantee(delay(1.hour), record(eventStore, ref, "inner cancelled"))).void)
        _     <- delay(200.millis)
        _     <- outer.cancel
      yield ()
    })

    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))
    eventStore.get(process.ref) shouldBe Seq(Request("inner cancelled"))
  }

  "cancel the inner fork when the process stops" in {
    val eventStore = new EventStore[F, Request]

    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    val process = Process[F](ref => {
      case Start => fork(fork(dsl.guarantee(delay(1.hour), record(eventStore, ref, "inner cancelled"))).void).void
      case Stop  => record(eventStore, ref, "stopped")
    })
    val driver = onStart(delay(200.millis) ++ Kill ~> process.ref)

    unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(process, driver))).run))
    eventStore.get(process.ref) shouldBe Seq(Request("inner cancelled"), Request("stopped"))
  }
}
