package io.parapet.tests.intg

import io.parapet.dsl.Dsl.DslF
import io.parapet.Event.{Kill, Start, Stop}
import io.parapet.tests.intg.DslSpec._
import io.parapet.testutils.EventStore
import io.parapet.{Event, Process, ProcessRef}
import org.scalatest.OptionValues._
import org.scalatest.matchers.should.Matchers._
import org.scalatest.wordspec.AnyWordSpec

import scala.concurrent.duration._

abstract class DslSpec[F[_]] extends AnyWordSpec with IntegrationSpec[F] {

  import dsl._

  "Event" when {
    "send" should {
      "be delivered to the receiver" in {

        val eventStore = new EventStore[F, Request]

        val consumer = Process[F](ref => { case req: Request =>
          eval(eventStore.add(ref, req))
        })

        val producer = Process[F](_ => { case Start =>
          Request("data") ~> consumer.ref
        })

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(consumer, producer))).run))
        eventStore.get(consumer.ref).headOption.value shouldBe Request("data")

      }
    }
  }

  "Events" when {
    "send" should {
      "be delivered to the receiver in send order" in {

        val eventStore = new EventStore[F, Request]

        val consumer = Process
          .builder[F](ref => { case req: Request =>
            eval(eventStore.add(ref, req))
          })
          .ref(ProcessRef("consumer"))
          .build

        val producer = Process
          .builder[F](_ => { case Start =>
            Request("1") ~> consumer.ref ++
              Request("2") ~> consumer.ref ++
              Request("3") ~> consumer.ref
          })
          .ref(ProcessRef("producer"))
          .build
        unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(consumer, producer))).run))
        eventStore.get(consumer.ref) shouldBe Seq(Request("1"), Request("2"), Request("3"))
      }
    }
  }

  "Event" when {
    "send to many receivers" should {
      "be delivered to all receivers in specified order" in {
        val eventStore = new EventStore[F, Request]

        def createServer(addr: String): Process[F, Event] = Process[F](ref => { case req: Request =>
          eval(eventStore.add(ref, Request(s"$addr-${req.body}")))
        })

        val serverA = createServer("A")
        val serverB = createServer("B")
        val serverC = createServer("C")

        val init = onStart(send(Request("ping"), serverA.ref, serverB.ref, serverC.ref))

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(init, serverA, serverB, serverC))).run))
        eventStore.get(serverA.ref).headOption.value shouldBe Request("A-ping")
        eventStore.get(serverB.ref).headOption.value shouldBe Request("B-ping")
        eventStore.get(serverC.ref).headOption.value shouldBe Request("C-ping")

      }
    }
  }

  "reply operator" when {
    "event received" should {
      "send the event back to the sender" in {

        val eventStore = new EventStore[F, Response]

        val server = new Process[F, Event] {
          override def handle: Receive = { case Request(data) =>
            reply(Response(s"echo-$data"))
          }
        }

        val client: Process[F, Event] = Process[F](ref => {
          case Start         => Request("hello") ~> server
          case res: Response => eval(eventStore.add(ref, res))
        })

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(server, client))).run))
        eventStore.get(client.ref).headOption.value shouldBe Response("echo-hello")

      }
    }
  }

  "reply operator" when {
    "used with a single event" should {
      "send the event back to the sender" in {

        val eventStore = new EventStore[F, Response]

        val server = new Process[F, Event] {
          override def handle: Receive = { case Request(data) =>
            reply(Response(s"echo-$data"))
          }
        }

        val client: Process[F, Event] = Process[F](ref => {
          case Start         => Request("hello") ~> server
          case res: Response => eval(eventStore.add(ref, res))
        })

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(server, client))).run))
        eventStore.get(client.ref).headOption.value shouldBe Response("echo-hello")

      }
    }
  }

  "reply operator" when {
    "used with a sequence of events" should {
      "send each event back to the sender in order" in {

        val eventStore = new EventStore[F, Response]

        val server = new Process[F, Event] {
          override def handle: Receive = { case Request(data) =>
            reply(Seq(Response(s"1-$data"), Response(s"2-$data"), Response(s"3-$data")))
          }
        }

        val client: Process[F, Event] = Process
          .builder[F](ref => {
            case Start         => Request("x") ~> server
            case res: Response => eval(eventStore.add(ref, res))
          })
          .ref(ProcessRef("client"))
          .build

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(server, client))).run))
        eventStore.get(client.ref) shouldBe Seq(
          Response("1-x"),
          Response("2-x"),
          Response("3-x")
        )

      }
    }
  }

  "Par operator" when {
    "applied to a flow" should {
      "execute operations in parallel" in {
        val eventStore = new EventStore[F, Request]

        val consumerRef = ProcessRef("consumer")
        val producerRef = ProcessRef("producer")

        val consumer = Process
          .builder[F](ref => { case req: Request =>
            eval(eventStore.add(ref, req))
          })
          .ref(consumerRef)
          .build

        val producer = Process
          .builder[F](_ => { case Start =>
            par(
              delay(4.seconds) ++ Request("1") ~> consumerRef,
              delay(3.seconds) ++ Request("2") ~> consumerRef,
              delay(2.seconds) ++ Request("3") ~> consumerRef
            ).map(_ => ())
          })
          .ref(producerRef)
          .build

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(consumer, producer))).run))
        eventStore.get(consumer.ref) shouldBe Seq(Request("3"), Request("2"), Request("1"))

      }
    }
  }

  "Delay operator" when {
    "followed by a single operation" should {
      "delay that operation for the given duration" in {

        val eventStore       = new EventStore[F, Delayed]
        val durationInMillis = 1000
        val process          = Process[F](ref => { case Start =>
          delay(durationInMillis.millis) ++
            eval(eventStore.add(ref, Delayed(System.currentTimeMillis())))
        })

        val start = System.currentTimeMillis()
        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))
        eventStore.get(process.ref).headOption.value.ts shouldBe >=(start + durationInMillis)

      }
    }
  }

  // todo not supported
  //  "Delay operator" when {
  //    "applied to a sequential flow" should {
  //      "delay every operation inside that flow for the given duration" in {
  //        val eventStore = new EventStore[F, Delayed]
  //        val durationInMillis = 1000
  //        val process = Process[F](ref => {
  //          case Start => delay(durationInMillis.millis,
  //            eval(eventStore.add(ref, Delayed(System.currentTimeMillis()))) ++
  //              eval(eventStore.add(ref, Delayed(System.currentTimeMillis()))) ++
  //              eval(eventStore.add(ref, Delayed(System.currentTimeMillis())))
  //          )
  //        })
  //
  //        val start = System.currentTimeMillis()
  //        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process))).run))
  //        eventStore.get(process.ref).foreach { e =>
  //          e.ts shouldBe >=(start + durationInMillis)
  //        }
  //      }
  //    }
  //  }

  "Event" when {
    "send using forward" should {
      "be delivered to a receiver with original sender reference" in {
        val eventStore = new EventStore[F, Response]

        val server: Process[F, Event] = new Process[F, Event] {
          override def handle: Receive = { case Request(body) =>
            reply(Response(s"echo-$body"))
          }
        }

        val proxy: Process[F, Event] = Process[F](_ => { case Request(body) =>
          forward(Request(s"proxy-$body"), server.ref)
        })

        val client: Process[F, Event] = Process
          .builder[F](ref => {
            case Start         => Request("ping") ~> proxy
            case res: Response => eval(eventStore.add(ref, res))
          })
          .ref(ProcessRef("client"))
          .build

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(client, server, proxy))).run))

        eventStore.get(client.ref).headOption.value shouldBe Response("echo-proxy-ping")
      }
    }
  }

  "A flow" when {
    "called recursively" should {
      "be evaluated lazily" in {

        val eventStore = new EventStore[F, IntEvent]

        val process: Process[F, Event] = Process[F] { ref =>
          def times(n: Int): DslF[F, Unit] = {
            def step(remaining: Int): DslF[F, Unit] = flow {
              if (remaining == 0) unit
              else eval(eventStore.add(ref, IntEvent(remaining))) ++ step(remaining - 1)
            }

            step(n)
          }

          { case Start =>
            times(5)
          }
        }
        unsafeRun(eventStore.await(5, createApp(ct.pure(Seq(process))).run))

        eventStore.get(process.ref) shouldBe (5 to 1 by -1).map(IntEvent.apply)

      }
    }
  }

  "A flow" when {
    "forked" should {
      "should be executed concurrently" in {

        val eventStore = new EventStore[F, Request]

        val longRunningTask = delay(1.minute)

        val process: Process[F, Event] = Process[F](ref => { case Start =>
          fork(longRunningTask) ++ eval(eventStore.add(ref, Request("end")))
        })

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))

      }
    }
  }

  "A fork" when {
    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    "the handler does not join it" should {
      "keep the process from its next event until the fork ends" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Request("first") =>
            fork(delay(300.millis) ++ record(eventStore, ref, "fork")).void ++ record(eventStore, ref, "first")
          case Request("second") => record(eventStore, ref, "second")
        })
        val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("fork"), Request("second"))
      }
    }

    "it starts a fork of its own" should {
      "keep the process from its next event until the inner fork ends too" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Request("first") =>
            fork(fork(delay(300.millis) ++ record(eventStore, ref, "inner")).void).void ++
              record(eventStore, ref, "first")
          case Request("second") => record(eventStore, ref, "second")
        })
        val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("inner"), Request("second"))
      }
    }

    "cancelled right after it starts" should {
      "let the process take its next event" in {
        val eventStore = new EventStore[F, Request]

        // Some of the cancels land before the fork starts, which then runs no finalizer.
        val process = Process[F](ref => {
          case Request("first") =>
            (1 to 20).map(_ => fork(delay(1.hour)).flatMap(_.cancel)).reduce(_ ++ _) ++
              record(eventStore, ref, "first")
          case Request("second") => record(eventStore, ref, "second")
        })
        val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

        unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("second"))
      }
    }

    "its process stops" should {
      "be cancelled" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Start => fork(dsl.guarantee(delay(1.hour), record(eventStore, ref, "fork cancelled"))).void
          case Stop  => record(eventStore, ref, "stopped")
        })
        val driver = onStart(delay(200.millis) ++ Kill ~> process.ref)

        unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("fork cancelled"), Request("stopped"))
      }
    }
  }

  "A background job" when {
    def record(eventStore: EventStore[F, Request], ref: ProcessRef[?], what: String): DslF[F, Unit] =
      eval(eventStore.add(ref, Request(what)))

    "running" should {
      "let the process take its next event" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Request("first") =>
            background(delay(300.millis) ++ record(eventStore, ref, "job")).void ++ record(eventStore, ref, "first")
          case Request("second") => record(eventStore, ref, "second")
        })
        val driver = onStart(Request("first") ~> process.ref ++ Request("second") ~> process.ref)

        unsafeRun(eventStore.await(3, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("second"), Request("job"))
      }
    }

    "cancelled" should {
      "end without finishing" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => { case Start =>
          for
            job <- background(delay(300.millis) ++ record(eventStore, ref, "job"))
            _   <- job.cancel
            _   <- delay(600.millis)
            _   <- record(eventStore, ref, "done")
          yield ()
        })

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("done"))
      }
    }

    "it fails" should {
      "leave its process running" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Request("first") =>
            background(raiseError(new RuntimeException("job failed"))).void ++ record(eventStore, ref, "first")
          case Request("second") => record(eventStore, ref, "second")
        })
        val driver =
          onStart(Request("first") ~> process.ref ++ delay(200.millis) ++ Request("second") ~> process.ref)

        unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("first"), Request("second"))
      }
    }

    "its process stops" should {
      "be cancelled" in {
        val eventStore = new EventStore[F, Request]

        val process = Process[F](ref => {
          case Start => background(dsl.guarantee(delay(1.hour), record(eventStore, ref, "job cancelled"))).void
          case Stop  => record(eventStore, ref, "stopped")
        })
        val driver = onStart(delay(200.millis) ++ Kill ~> process.ref)

        unsafeRun(eventStore.await(2, createApp(ct.pure(Seq(process, driver))).run))
        eventStore.get(process.ref) shouldBe Seq(Request("job cancelled"), Request("stopped"))
      }
    }
  }

  "A two flows" when {
    "race" should {
      "cancel a loser" in {

        val eventStore = new EventStore[F, Request]

        val longRunningTask = delay(10.minutes)

        val process: Process[F, Event] = Process[F](ref => { case Start =>
          for {
            res <- race(longRunningTask, eval("now"))
            _   <- res match {
              case Left(_)  => suspend[Unit](ct.raiseError(new RuntimeException("longRunningTask should be canceled")))
              case Right(_) => eval(eventStore.add(ref, Request("end")))
            }
          } yield ()
        })
        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))
      }
    }
  }

  "A flow with error handler" when {
    "fails" should {
      "recover" in {
        val eventStore = new EventStore[F, Response]

        val failure = eval(throw new RuntimeException("server failed"))

        val process: Process[F, Event] = Process[F](ref => { case Start =>
          failure.handleError((err: Throwable) => eval(eventStore.add(ref, Response(err))))
        })
        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))

        eventStore.get(process.ref).headOption.value should matchPattern {
          case Response(err: RuntimeException) if err.getMessage == "server failed" =>
        }
      }
    }
  }

  "A flow with async loop" when {
    "unrecoverable error occurred" should {
      "fail" in {
        val ref        = ProcessRef()
        val eventStore = new EventStore[F, Response]

        def step: DslF[F, Unit] =
          eval(throw new RuntimeException("failure"))
            .handleError(err =>
              eval {
                eventStore.add(ref, Response(err))
                throw err
              }
            )

        def loop: DslF[F, Unit] = flow {
          step ++ loop
        }

        val process: Process[F, Event] = Process
          .builder[F](_ => { case Start =>
            fork(loop).map(_ => ())
          })
          .ref(ref)
          .build

        unsafeRun(eventStore.await(1, createApp(ct.pure(Seq(process))).run))

      }
    }
  }

}

object DslSpec {

  case class Delayed(ts: Long) extends Event

  case class Request(body: Any) extends Event

  case class Response(body: Any) extends Event

  case class IntEvent(i: Int) extends Event

}
