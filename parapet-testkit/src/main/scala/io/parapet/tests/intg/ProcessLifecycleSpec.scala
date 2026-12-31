package io.parapet.tests.intg

import io.parapet.Event._
import io.parapet.{ParConfig, Process}
import io.parapet.tests.intg.ProcessLifecycleSpec._
import io.parapet.testutils.EventStore
import io.parapet.{Event, ProcessRef}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers._

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration.DurationInt

abstract class ProcessLifecycleSpec[F[_]] extends AnyFlatSpec with IntegrationSpec[F] {

  import dsl._

  "Start event" should "be delivered before client events" in {
    val expectedEventsCount = 2
    val eventStore          = new EventStore[F, Event]
    val process             = new Process[F, Event] {
      def handle: Receive = {
        case Start     => eval(eventStore.add(ref, Start))
        case TestEvent => eval(eventStore.add(ref, TestEvent))
      }
    }

    val init = onStart(TestEvent ~> process)

    unsafeRun(eventStore.await(expectedEventsCount, createApp(ct.pure(Seq(init, process))).run))

    eventStore.size shouldBe expectedEventsCount
    eventStore.get(process.ref) shouldBe Seq(Start, TestEvent)

  }

  "Stop" should "be delivered last" in {
    val domainEventsCount = 1
    val totalEventsCount  = 2 // domainEventsCount + Stop
    val eventStore        = new EventStore[F, Event]
    val process           = new Process[F, Event] {
      def handle: Receive = {
        case TestEvent => eval(eventStore.add(ref, TestEvent))
        case Stop      => eval(eventStore.add(ref, Stop))
      }
    }

    val init = onStart(TestEvent ~> process)

    unsafeRun(eventStore.await(domainEventsCount, createApp(ct.pure(Seq(init, process))).run))
    eventStore.size shouldBe totalEventsCount
    eventStore.get(process.ref) shouldBe Seq(TestEvent, Stop)
  }

  "System shutdown" should "stop child processes first" in {
    val eventStore = new EventStore[F, Event]
    val trace      = ProcessRef("trace")

    val lastProcessCreated = new AtomicBoolean()

    val parent = new Process[F, Event] {
      override val ref: ProcessRef[Event] = ProcessRef("a")

      override def handle: Receive = {
        case Start =>
          register(
            ref,
            new Process[F, Event] {
              override val ref: ProcessRef[Event] = ProcessRef("b")

              override def handle: Receive = {
                case Start =>
                  register(
                    ref,
                    new Process[F, Event] {
                      override val ref: ProcessRef[Event] = ProcessRef("c")

                      override def handle: Receive = {
                        case Start =>
                          register(
                            ref,
                            new Process[F, Event] {
                              override val ref: ProcessRef[Event] = ProcessRef("d")

                              override def handle: Receive = {
                                case Start => eval(lastProcessCreated.set(true))
                                case Stop  => eval(eventStore.add(trace, Stopped(ref.toString))) // ++
                                // reply(sender => eval(println(s"process: $selfRef received Stop from $sender")))
                              }
                            }
                          )
                        case Stop => eval(eventStore.add(trace, Stopped(ref.toString))) // ++
                        // reply(sender => eval(println(s"process: $selfRef received Stop from $sender")))
                      }
                    }
                  )
                case Stop => eval(eventStore.add(trace, Stopped(ref.toString))) // ++
                // reply(sender => eval(println(s"process: $selfRef received Stop from $sender")))
              }
            }
          )
        case Stop => eval(eventStore.add(trace, Stopped(ref.toString))) // ++
        // reply(sender => eval(println(s"process: $selfRef received Stop from $sender")))
      }
    }

    val program = for {
      fiber <- ct.start(createApp(ct.pure(Seq(parent))).run)
      _     <- ct.delay(while (!lastProcessCreated.get()) {}) >> fiber.cancel

    } yield ()
    unsafeRun(program)

    eventStore.get(trace) shouldBe Seq(Stopped("d"), Stopped("c"), Stopped("b"), Stopped("a"))

  }

  "Send an event to the registered process within the same flow" should "deliver" in {
    val eventStore = new EventStore[F, Event]

    val child = Process
      .builder[F](r => { case TestEvent =>
        eval(eventStore.add(r, TestEvent))
      })
      .build

    val process: Process[F, Event] = Process[F](ref => { case Start =>
      register(ref, child) ++ TestEvent ~> child
    })
    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))

    eventStore.size shouldBe 1
    eventStore.get(child.ref) shouldBe Seq(TestEvent)

  }

  // todo freezing
//  "Kill process" should "immediately terminates process and delivers Stop event" in {
//    val eventStore = new EventStore[F, Event]
//    val longRunningProcess: Process[F, Event] = new Process[F, Event] {
//      override val ref: ProcessRef = ProcessRef("longRunningProcess")
//
//      override def handle: Receive = {
//        case Start => unit
//        case Pause => delay(5.seconds)
//        case Stop => eval(eventStore.add(ref, Stop))
//        case e => eval(eventStore.add(ref, e))
//      }
//    }
//
//    val init = onStart(Seq(Pause, TestEvent, TestEvent, TestEvent) ~> longRunningProcess.ref ++
//      delay(1.second) ++ Kill ~> longRunningProcess.ref)
//
//
//    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(init, longRunningProcess))).run))
//    eventStore.get(longRunningProcess.ref) shouldBe Seq(Stop)
//    eventStore.size shouldBe 1
//  }

  "Stop" should "deliver Stop event and remove process" in {
    val eventStore                 = new EventStore[F, Event]
    val process: Process[F, Event] = new Process[F, Event] {
      override val ref: ProcessRef[Event] = ProcessRef("process")

      override def handle: Receive = { case e =>
        eval(eventStore.add(ref, e))
      }
    }

    val init   = onStart(Seq(DataEvent(1), DataEvent(2), Stop) ~> process.ref)
    val config = ParConfig.default.withWorkerCount(1)

    unsafeRun(eventStore.await(5, createApp(ct.pure(Seq(init, process)), config0 = config).run))

    eventStore.size shouldBe 5
    eventStore.get(process.ref) shouldBe Seq(Initialize, Start, DataEvent(1), DataEvent(2), Stop)

  }

  "Kill" should "deliver Stop event and remove process" in {
    val killedRef: ProcessRef[Event] = ProcessRef("killed")
    val eventStore                   = new EventStore[F, Event]

    val first = new Process[F, Event] {
      override val ref: ProcessRef[Event] = killedRef

      override def handle: Receive = { case Stop => eval(eventStore.add(ref, Stop)) }
    }
    // It has the ref of the first one, so it can be registered only after the first one is removed.
    val second = new Process[F, Event] {
      override val ref: ProcessRef[Event] = killedRef

      override def handle: Receive = { case event: DataEvent => eval(eventStore.add(ref, event)) }
    }
    val parent = new Process[F, Event] {
      override def handle: Receive = { case Start =>
        register(ref, first) ++ delay(100.millis) ++ Kill ~> killedRef ++
          register(ref, second) ++ DataEvent(1) ~> killedRef
      }
    }

    unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(parent))).run))

    eventStore.get(killedRef) shouldBe Seq(Stop, DataEvent(1))
  }

  Seq[(String, Event)]("Stop" -> Stop, "Kill" -> Kill).foreach { (name, stop) =>
    name should "remove the children of the process too" in {
      val childRef: ProcessRef[Event] = ProcessRef("child")
      val eventStore                  = new EventStore[F, Event]

      def child: Process[F, Event] = new Process[F, Event] {
        override val ref: ProcessRef[Event] = childRef

        override def handle: Receive = { case event: DataEvent => eval(eventStore.add(ref, event)) }
      }
      val stopped = new Process[F, Event] {
        override def handle: Receive = { case Start => register(ref, child) }
      }
      // It registers a child with the same ref, so the first one must be gone.
      val parent = new Process[F, Event] {
        override def handle: Receive = { case Start =>
          register(ref, stopped) ++ delay(100.millis) ++ stop ~> stopped.ref ++ delay(100.millis) ++
            register(ref, child) ++ DataEvent(1) ~> childRef
        }
      }

      unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(parent))).run, timeout = 5.seconds))

      eventStore.get(childRef) shouldBe Seq(DataEvent(1))
    }
  }

  "Parent" should "be stopped when the Stop handler of its child throws an exception" in {
    val eventStore = new EventStore[F, Event]
    val child      = new Process[F, Event] {
      override def handle: Receive = { case Stop => throw new RuntimeException("child") }
    }
    val parent = new Process[F, Event] {
      override def handle: Receive = {
        case Start => register(ref, child) ++ Stop ~> ref
        case Stop  => eval(eventStore.add(ref, Stop))
      }
    }

    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(parent))).run))

    eventStore.get(parent.ref) shouldBe Seq(Stop)
  }

  //  todo revisit
  //  "An attempt to kill a process more than once" should "return error" in {
  //    val eventStore = new EventStore[F, DeadLetter]
  //    val deadLetter = new DeadLetterProcess[F] {
  //      def handle: Receive = {
  //        case DeadLetter(Envelope(_, Start, _), _) =>
  //          // Start event can be interrupted concurrently. ignore
  //          unit
  //        case f@DeadLetter(Envelope(_, Kill, _), _) =>
  //          eval(eventStore.add(ref, f))
  //        case f@DeadLetter(Envelope(_, Stop, _), _) =>
  //          // in the case of interleaving (Kill->Stop) events.
  //          eval(eventStore.add(ref, f))
  //        case e => eval(println(e))
  //      }
  //    }
  //
  //    val process: Process[F, Event] = new Process[F, Event] {
  //      override val ref: ProcessRef = ProcessRef("process")
  //
  //      override def handle: Receive = {
  //        case _ => unit
  //      }
  //    }
  //
  //    val init = onStart(Seq(Kill, Kill) ~> process)
  //    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(init, process)), Some(ct.pure(deadLetter))).run))
  //
  //  }

  // todo revisit
  //  "An attempt to send Stop event more than once" should "return error" in {
  //    val eventStore = new EventStore[F, DeadLetter]
  //    val deadLetter = new DeadLetterProcess[F] {
  //      def handle: Receive = {
  //        case f: DeadLetter => eval(eventStore.add(ref, f))
  //      }
  //    }
  //
  //    val process: Process[F, Event] = new Process[F, Event] {
  //      override def handle: Receive = {
  //        case _ => unit
  //      }
  //    }
  //
  //    val init = onStart(Seq(Stop, Stop) ~> process)
  //
  //    unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(init, process)), Some(ct.pure(deadLetter))).run))
  //
  //    eventStore.get(deadLetter.ref).headOption.value should matchPattern {
  //      case DeadLetter(Envelope(TestSystemRef, Stop, process.`ref`), _) =>
  //    }
  //  }

}

object ProcessLifecycleSpec {

  object TestEvent extends Event

  case class DataEvent(value: Int) extends Event

  object Pause extends Event

  case class Stopped(name: String) extends Event

}
