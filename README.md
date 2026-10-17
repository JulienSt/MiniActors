# MiniActors

MiniActors is a compact typed actor runtime for Scala 3. The portable core
defines behaviors, bounded and growable mailboxes, demand-aware dispatch,
timers, supervision, and lifecycle. Runtime artifacts provide the platform
execution model.

This repository contains:

| Directory           | Artifact            | Platforms         |
|---------------------|---------------------|-------------------|
| `core`              | `miniactors-core`   | JVM, Scala.js, Scala Native |
| `platform-native`   | `miniactors-native` | Scala Native      |
| `platform-threaded` | (part of `miniactors-native`) | shared threaded runtime sources |

`platform-threaded` holds the threaded worker, mailbox, scheduler and pool
implementation. It is not an artifact of its own; `platform-native` compiles
it together with its own sources.

## Coordinates

```scala
libraryDependencies ++= Seq(
  "com.julienstengel" %%% "miniactors-core"   % "0.6.0",
  "com.julienstengel" %%% "miniactors-native" % "0.6.0",
)
```

Each worker runs initialization, behavior transitions, supervision, and PostStop
serially on pool batches. Workers may move between pool threads; pool sizing
does not establish thread affinity. RejectNew uses a bounded mailbox whose ring
capacity rounds up to a power of two. `SendResult.Enqueued` reports admission;
applications own acknowledgements and terminal receipt accounting. The admin
lane remains intentionally unbounded and should carry rare control messages.

`shutdown(GracefulDrain)` closes admission and processes admitted data/admin
queues before PostStop. `shutdown(Immediate)` discards queued work after an
active handler returns. Both initiate shutdown; `hasTerminated(timeoutMs)`
waits for workers, timer thread, pools, and the shutdown coordinator. A false
result means completion is pending.

## Growable ordinary FIFO

`system.spawnGrowableSingle(name, behavior)` creates one worker whose ordinary
data lane grows with its backlog. Unlike `spawnSingle` it has no configured
capacity, overflow policy or eviction. Successful `ref.send` calls publish to
the same FIFO. This does not make memory unlimited or allocation infallible.

## Requests and replies

`ReplyRef.request[A](send)` returns `Future[Try[A]]`. The supplied delivery
function has type `ReplyRef[A] => Try[SendResult]`: it reports successful
admission, refusal, or the exact admission failure. Its one-shot reply address
accepts `succeed(value)` or `fail(cause)`; later completions return
`SendResult.RejectedStopped`.

## Building

The build needs only sbt and public plugins. MiniActors is built from source; no artifacts are published to Maven
Central, so consumers run `sbt publishLocal` here first.

```sh
sbt test          # core on JVM, Scala.js and Scala Native, then platform-native
sbt publishLocal  # local Ivy
```

`sbt test` runs the module suites one after another, so Scala Native test
binaries are not linked concurrently.

## Publishing

The build names no repository. `publish` reads its target from the environment:

- `MINIACTORS_PUBLISH_URL` — the Maven repository to publish to.
- `MINIACTORS_PUBLISH_CREDENTIALS` — optional path of an sbt credentials file
  for that repository.

Without `MINIACTORS_PUBLISH_URL`, only `publishLocal` has a target.

## License

MiniActors is licensed under the GNU General Public License version 3 only,
with the Classpath Exception (`GPL-3.0-only WITH Classpath-exception-2.0`, see
`LICENSE`). The exception lets you link MiniActors, statically or dynamically,
into software under any license; changes to MiniActors itself stay under the
GPL when you distribute them. Contributions are accepted under the contributor
agreement described in `CONTRIBUTING.md`.

"MiniActors" is a trademark of Julien Stengel. The license covers the code, not
the name.
