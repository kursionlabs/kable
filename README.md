# Kable

Kable is a small HTTP server written in Kursal. Request handlers are
straight-line code: each connection is a task on a single-threaded runner, and
a handler waits with `runner.run(...)` while the other connections carry on.
It uses libuv for sockets and the event loop and llhttp for incremental HTTP
request parsing.

## Build and run

Use Kursal revision `91158c7` to reproduce the integration build.
Build the adjacent `../kursal` checkout with `scripts/bootstrap.sh` and
install the libuv and llhttp development packages. Rebuild the compiler
after updating Kursal so format strings use the same standard-library
paths as Kable. From this repository, run these commands.

```sh
pkg-config --modversion libuv libllhttp
mkdir -p bin
../kursal/bin/kursal build kable -o bin/kable
bin/kable 8080
```

Kable listens on `127.0.0.1`. The port defaults to 8080. Pass `0` to have the
OS choose a port. Kable prints the listening address at startup.

```sh
curl http://127.0.0.1:8080/
curl -I http://127.0.0.1:8080/health
curl --data-binary 'hello' http://127.0.0.1:8080/echo
curl http://127.0.0.1:8080/delay
```

`GET` and `HEAD` are available at `/`, `/health`, and `/delay`.
`/delay` waits one second on the event loop while other requests can proceed.
`POST /echo` reads the request body and returns it as `application/octet-stream`.
Kable accepts HTTP/1.0 and HTTP/1.1 origin-form requests, including
content-length and chunked bodies, and serves one request per connection.
An `Expect` header receives a 417. The limits are 128 live tasks (connections
past that are closed unread), 16 KiB for the request line and headers, and
1 MiB for a body read with `body`. A handler that streams its body with
`chunk` sets its own limit, up to 1 GiB.

## The pieces

Kable is a few small libraries, each usable on its own.

- `async` owns the event loop. `with_runner` gives a handler a `Runner!`.
  `runner.spawn(task)` starts a task and returns a linear `Job!` that must be
  collected (`job.collect(&mut runner)`) or cancelled (`job.cancel()`).
  `runner.within(budget, ...)` bounds everything a task waits for, and
  `runner.shielded(...)` lets a response finish during shutdown.
- `socket` has `Listener!` and `Socket!`. `listener.accept()`,
  `socket.next_within(duration)`, `socket.send_within(bytes, duration)` and
  `socket.linger()` are plans, and `runner.run(plan)` waits for one.
- `async::lock` shares state between tasks. `State!::open(value)` returns the
  owner and a copyable `Shared` reference. A task takes the write capability
  with `lock`, which parks the task while another holds it and serves waiters
  in order, and returns it with `unlock`. `update` needs the capability, so
  two accesses cannot overlap, and a nested update is a compile error.
- `httpd` is the server. A handler takes the `Request!` and returns a
  `Response!`. `serve_until_terminated` stops accepting on SIGINT or SIGTERM,
  cancels connections that are still reading or waiting, and lets a response
  that is already being written finish. A cancelled handler's answer is not sent.
- `httpd::router` maps method and path to handlers, answers 404 and 405 with
  `Allow`, serves HEAD from GET, and passes every handler one copyable context.

```kursal
fn hello(&mut runner: Runner!, nothing: (), &mut request: Request!) -> Response! {
    Response!::text(200, "Hello from Kable!\n")
}

fn delay(&mut runner: Runner!, nothing: (), &mut request: Request!) -> Response! {
    &mut runner.run(sleep(Duration::from_secs(1)));
    Response!::text(200, "done\n")
}

let router = Router!::new().get("/", hello).get("/delay", delay).post("/echo", echo);
serve_routes(&mut runner, listener, (), router);
```

## Connection lifetimes

Each connection is a task. Reading the head and a buffered body shares one
ten-second budget, so a client that trickles bytes cannot hold a connection.
A streaming body (`chunk`) gives each read ten seconds, because it judges
progress and not total time. A response gets five seconds to write, and a
streamed one restarts that timer with every completed write.

After the response, the server ends its write side and discards what the
peer still sends, for at most one second or 64 KiB, before it closes. Without
that, a request refused with its body in flight (a 413, say) would be answered
with a connection reset the client could not read past.

A handler reads its body one of two ways, and should not mix them:

- `request.body(&mut runner, limit)` reads the whole body up to `limit` bytes.
  A declared length over the limit is refused with 413 before anything is read.
- `request.chunk(&mut runner, limit)` returns the next piece, `Some(bytes)` while
  the body goes on and `None` at the end, so an upload need not fit in memory.
  The error in either case is the status to send: 413 over the limit, 408 when
  the peer stalls, 400 when it hangs up early.

`request.json(&mut runner, decode)` checks the media type, reads at most 4096
bytes and hands the buffer to the decoder. It is the first thing the todo
handlers do, so a wrong media type is refused with 415 before any body is read.

On SIGINT or SIGTERM the server stops accepting, cancels the tasks that are
reading or waiting, and gives a response that is being written its write limit.

## A todo application

The [todo API](examples/httpd-todos/lib.kur) serves `GET /todos`, `POST /todos`,
`GET /todos/:id` and `PATCH /todos/:id` from an in-memory store that every
connection shares through `State!` and `Shared`. A handler reads like the
steps it takes:

```kursal
forall 'k.
fn create(&mut runner: Runner!, todos: Shared[Todos!, 'k], &mut request: Request!) -> Response! {
    match &mut request.json(&mut runner, decode_as[NewTodo!]) {
        Ok(todo) => {
            let id = todos.with(&mut runner, |&mut todos| insert(&mut todos, todo));
            Response!::buffered(201, "application/json", Object!::new().field("id", id).encode())
        },
        Err(status) => Response!::rejected(status),
    }
}
```

`todos.with` holds the lock for one call that cannot wait. A handler that must
wait while it holds the store takes the capability itself with `todos.lock`,
reads and writes with `todos.update(&mut token, ...)`, and returns it with
`todos.unlock(token)`. A task that is waiting for the lock is cancelled with the
rest on shutdown, and it still takes its turn, so the lock never stays held.

Route parameters come from `&mut request.path_param("id", |&bytes| parse_usize(&bytes))`,
which lends the captured bytes to the parser and returns an optional integer.
A named segment matches one nonempty path segment. Matching excludes the query
string and keeps percent escapes. Routes are tried in the order they were added.

New todos start with `done` set to `false`. PATCH takes a JSON object with a
boolean `done` field and returns the updated todo.

The app uses Kable's synchronous Kursal JSON codec in [lib/json](lib/json/lib.kur).
`decode` consumes a buffer and returns an owned value or an error with a byte offset.
The `Deserialize[NewTodo!]` instance takes the `title` field as decoded UTF-8
text and checks that it is nonempty. `decode_as[NewTodo!]` combines parsing and
that schema check into the decoder callback. For responses, `Serialize[Todo!]`
defines how one todo becomes a JSON value, and `.encode()` writes compact JSON.
The decoder accepts up to 128 nested arrays and objects and rejects duplicate
keys, including escaped equivalents.

```sh
../kursal/bin/kursal build examples/httpd-todos -o bin/todos
bin/todos
# In another terminal, set URL to the printed address.
curl -i -H 'Content-Type: application/json' -d '{"title":"Try Kable"}' "$URL/todos"
curl -X PATCH -H 'Content-Type: application/json' -d '{"done":true}' "$URL/todos/1"
curl "$URL/todos/1"
curl "$URL/todos"
```

## Serve a directory

```sh
../kursal/bin/kursal build examples/httpd-static -o bin/static-files
bin/static-files path/to/directory 8080
```

Pass the directory to serve as the first argument. The port defaults to 8080.
The server listens on loopback, accepts `GET` and `HEAD`, and serves
`index.html` for paths ending in a slash.

A response streams the file: the headers go out with the exact `Content-Length`,
then the body is pulled and written 64 KiB at a time, each write after the last
one finishes. `HEAD` uses the declared length and sends no body. Every completed
write restarts the five-second idle timer, so a transfer can continue while writes
make progress. A short file or an over-long chunk ends the response early.

`GET` accepts a single byte range such as `Range: bytes=0-31`, `bytes=32-`,
or `bytes=-32`. A satisfiable range returns `206 Partial Content` with
`Content-Range`, and an unsatisfiable one returns `416` with the file size in
`Content-Range`. The server ignores multipart ranges and requests with
`If-Range`. `HEAD` reports the full file length.

The server sets the content type for common web files. Path resolution uses
Linux’s `openat2` to stay below the document root and reject symlinks.
This executable requires Linux 5.6 or later. [Linux `openat2` manual](https://man7.org/linux/man-pages/man2/openat2.2.html)

Other examples show the task model on its own. [socket-session](examples/socket-session/lib.kur)
keeps a line-based session in one function with a retry after an idle read.
[task-cancel](examples/task-cancel/lib.kur) cancels tasks that are parked in
reads, timers and locks, and [task-lock](examples/task-lock/lib.kur) shows 50
tasks taking turns on one counter and the lock handing itself to the longest waiter.

## Delayed and suspended computations

`thunk::delay(state, evaluate)` stores an owned call. `force()` passes its
state to `evaluate` and returns the result. `discard()` releases the state
through `Discard`. Use `delay_with(state, evaluate, cleanup)` to supply
a cleanup function.

`thunk::defer(state, evaluate, cleanup)` stores a one-shot call that takes
input on `resume(input)`. For an abandoned call, `discard_with(context)`
passes the state and context to cleanup. Task sequences use the context to
return any prior result to the skipped handoff's cleanup callback.

Import `thunk::Resume` to call `resume(input)`. Each resume consumes the
current state and returns `Step::Done(output)` or `Step::Suspended(next)`.
Import `thunk::Discard` to release abandoned state with `discard()`. A
named state can implement both traits directly.

`thunk::suspend(state, step)` builds a `Suspension!` that implements
`Resume` and `Discard`. Each step can return updated state, which the
library packages with the same step and cleanup functions. Use
`suspend_with(state, step, cleanup)` to supply a cleanup function.
Put owned values in `state` and capture copyable configuration in
`evaluate` or `step`.

The message example reads one line per resume until it sees a line containing
only `.`. EOF before the dot discards the partial message. `--check` validates
the message and discards the delayed formatter.

```sh
../kursal/bin/kursal build examples/thunk-message -o bin/thunk-message
printf 'hello\nworld\n.\n' | bin/thunk-message
printf 'hello\n.\n' | bin/thunk-message --check
```

## Scoped task plans

`lib/task/` defines owned task plans, typed outcomes, and scope policy in
Kursal. A driver provides primitive operations and reports logical completion
and resource retirement separately. The scope chooses winners, tracks
cancellation, and exposes results once its root resolves and all resources
retire.
Plans collect results by the node IDs they registered during staging.

`lib/async/` drives plans with libuv and provides bounded file reads.
`lib/virtual_clock/` drives timer plans by advancing directly to the next
event. A parent deadline wins when a timer is due at the same time. The
virtual clock builds and links without libuv. The integration suite builds
the same timer program against both drivers and compares its outcomes.

Import plans, combinators, and outcome types from `task`. For standalone
execution, import `run`, `run_with_deadline`, or `run_sequence` from the
runner. TCP and HTTP handlers submit plans through their listener.

Timers, deadlines, and sequence budgets take `std::time::Duration`.
The libuv runner uses a millisecond clock. It rounds positive timer
durations up to whole milliseconds and preserves zero. The virtual clock
advances in nanoseconds.

`PlanOutput[Task -> Output]` determines the outcome type from the plan alone
for adapters such as `.map` and `.within`. The runners and `prepare_hosted`
use `Plan[Task, Driver -> Output]` to determine the outcome on their selected
driver. A file plan has a known outcome even when the selected driver cannot
execute file reads.

`run(sleep(duration))` returns a `Completion[()]`. To carry an owned value
through the wait, capture it with `sleep(duration).map(|status| (value, status))`.
The mapping runs even if the timer is cancelled or fails to start.
`run(join(first, second))` returns `(first_output, second_output, status)`
after both children join. The outputs are in input order and each carries
its own result. The join status is a `Completion[()]`.

`select` takes the first child to complete, which may report an error, then
cancels and joins the loser. It returns `(first_output, second_output, status)`
in input order. On selection, `Completion::Ready(side)` identifies the winner
as `Side::First` or `Side::Second`. Cancellation and failure also return both
outputs. Both combinators accept nested plans and operations supported by the driver.

`run_with_deadline(plan, duration)` adds a parent deadline that cancels every
pending child, including children of nested joins. In the libuv runner, the
budget starts before staging the plan and includes loop startup. If the budget
has expired when setup succeeds, the scope cancels the plan before its
operations start. The scope closes all timer handles before returning.
The outcome hands ownership of the values back to the caller on readiness,
cancellation, or startup failure. A cancelled join preserves the individual
outcomes of children that already completed.

`Completion::Failed` and `DeadlineStatus::Failed` carry a `task::Failure`.
A driver reports `Startup(code)` if it cannot prepare or start the scope. An operation that
runs and fails reports `Operation(code)`. Both preserve the backend code.
`NotStarted` covers plans collected without starting their scope.
`InvalidPlan` reports rejected scope structure and `InvalidResult` reports
a missing or unexpected driver result.

`completion.and_then(next)` passes the owned value of `Ready` to `next`,
which returns another `Completion`. Timeout, cancellation, and failure pass through
with the callback skipped, so its captures must be copyable.

`task::Discard` re-exports the trait from `thunk`. `Buffer!` releases its
allocation. An `Option`, `Completion`, or `StreamOutcome` discards any value
it contains, and pairs and triples discard their members in order.
Use `task::discard` as a cleanup callback, or `outcome.discard_with(release)`
when the caller supplies the release function.

```sh
../kursal/bin/kursal build examples/timer-race -o bin/timer-race
bin/timer-race
```

The example reclaims an owned `Buffer!` from the losing timer, then joins
a timer race with another wait. It also shows a parent deadline and a
winning branch preserving completed child results while cancelling pending
nested waits.

### Plan adapters

`plan.map(transform)` converts the plan's joined outcome. Its closure can
capture owned state and runs once, including on cancellation or failure.

`plan.and_then(next)` builds a `ChainPlan![Completion[Output], Scope!]`
from two plans that return `Completion` values. It composes with `run`,
`join`, and `.within` on libuv and the virtual clock. Give the resulting
plan a type annotation to select its driver. For a libuv completion chain,
`async::Task![T]` names `ChainPlan![Completion[T], Scope!]`. A libuv chain can use a
request body if its first child registers the connection host during staging.

For plans producing `Completion[T]`, `plan.within(duration)` returns the
same completion type. If the local timer wins, it discards any late value
and returns `TimedOut` after join. `T` must implement `Discard`.

`plan.observe_deadline(duration)` races any plan against a local timer and returns
`(output, deadline)` after both join. `DeadlineStatus::Completed` means the
plan finished first, including when the operation reported an error.
`TimedOut` means the local timer fired first. `Cancelled` means the enclosing
scope cancelled the race. `Failed(failure)` reports an error from the scope or
the winning timer. Every case gives the caller the inner output to reclaim.
A local timeout leaves unrelated sibling plans running.

Import `task::PlanOutput` to use the plan adapters. Driver implementations use
`task::driver` for staging, collection, and scope policy.

### Implementing a driver

The virtual clock is a reference driver for timer plans. It uses the same
`ScopeState!` policy as libuv. [Virtual clock implementation](lib/virtual_clock/lib.kur)

1. Implement `DrivePlan[Scope]` to register timers and pairs and report
   joined results. Register nodes with `ScopeState!`'s `.add_leaf()` and
   `.add_pair(pair)` and use the IDs they return. Register a pair's children
   before the pair. Both bundled drivers reject further registrations for an
   invalid plan. Implement `Plan` to stage and collect each engine-specific
   operation. `PlanOutput` exposes the outcome type for composition and
   callback inference.
2. Use `prepare(task, scope).drive(run, close)` for a standalone run. The
   `run` callback receives the scope and optional root. Pass the optional
   root to `begin` to validate the tree. Report `started(resource)` for each
   scheduled leaf or parent timer. Report `complete(id)` when an operation
   finishes. A true return means the root resolved and the driver can cancel
   the parent timer. Report `retired(resource)` when a resource is safe to
   release. Drain `take_cancel` to stop leaves the policy cancelled. A
   cancelled operation can still be in flight. Each resource transitions
   from unstarted to active to retired once.
3. Check `joined()` after the root resolves or a resource retires. Once
   `run` returns, `.drive(...)` collects the owned outcome and closes the
   scope. Hosted drivers can use `&prepared.with_scope(...)` to access the
   scope and root, then call `prepared.collect(close)` after the scope joins
   or when staging or submission fails.

An engine that supports sequences also implements `ReadClock` and
`DriveStage`. Pass an optional absolute deadline in the engine's clock to
`drive_sequence_until`. Each stage uses that deadline and reports parent
deadline expiry alongside its joined output. [Driver interfaces](lib/task/driver.kur) · [Sequence interfaces](lib/task/sequence.kur)

### Pull-based streams

Import `task::Pull` to call `source.next()`. It moves the source into a
one-shot plan. After the plan joins it returns the source alongside
`StreamOutcome[Item]`. `Item(value)` transfers ownership of the item, and
`Eof` marks the end of input. `TimedOut`, `Cancelled` and `Failed(failure)`
report how the pull stopped. The caller decides when to request another item.
File chunks and TCP connections both use this interface. TCP EOF ends the read
side and the returned connection can still write. A file stream's `remaining()`
reports any requested bytes left unread at EOF.

`source.map_items(transform)` passes each owned item to the transform as it
is pulled. It forwards EOF, timeout, cancellation, and failure. The HTTP
stream test fixture uses it to uppercase relay data one chunk at a time.

`source.next_within(duration)` races a read against a local timer. It returns
the source and a `StreamOutcome` after both plans join. The item type's
`Discard` instance releases any item from an interrupted read.

### Sequential writes

Import `task::WriteItem` to call `writer.write(bytes)` on an output file or a TCP
connection. The plan owns both values until it joins and returns
`(writer, bytes, status)`. A `Completion::Ready` status means the writer
accepted the full buffer. The caller can release or reuse the buffer on
every path.

`writer.send(item)` uses the item's `Discard` instance after join on every
outcome and returns `(writer, status)`. File output advances its position by
the bytes written, including during a partial write.
`writer.send_within(item, duration)` uses the same result shape and reports
`Completion::TimedOut` if its local timer wins. Enclosing cancellation still
reports `Completion::Cancelled`.

### Standalone sequencing

Import `task::PlanOutput` to start a chain with `first.then(resume)` in the style
of Kursal’s iterator chaining. The previous plan determines the closure’s
input type. The closure consumes the previous outcome
and returns `Some(next)` to start another stage or `None` to stop. Both
the closure captures and the previous outcome must be copyable because
the handoff can be skipped.

Use `.then_owned(state, resume)` for a handoff with owned values that
implement `Discard`. The closure takes ownership of the state and the
outcome after the previous stage joins. If the handoff is skipped, it
discards the state and any available prior outcome. Use
`.then_owned_with(state, resume, cancel)` to supply a cleanup function that
receives the state and an optional outcome. The `resume` closure’s captures
must be copyable.

`chain.into_plan()` lets `run` and `run_with_deadline` drive the sequence on
either engine. It preserves `Stopped` and the cleanup for skipped handoffs.
`run_sequence(chain, budget)` also drives a standalone chain on either engine.
Inside a libuv `with_runner` callback, `&runner.run_sequence(chain, budget)`
drives the chain on the same loop as other runs in the callback.
The budget is an `Option[Duration]` that applies to the whole chain and starts
when `run_sequence` is called. A standalone libuv run includes loop setup.
For a single plan, use `run` or `run_with_deadline`.
Match the sequence result using `task::sequence::SequenceOutcome`.

- `Finished(output)` returns the final stage's joined output, including any
  cancellation or failure reported by that stage.
- `Stopped` means a continuation returned `None`.
- `Cancelled` means the shared deadline prevented a handoff. Each skipped
  handoff releases its owned state through `Discard` or its cleanup function.

A stage's local `.within()` timeout is part of the output passed to the next
continuation while the shared budget remains.

```sh
../kursal/bin/kursal build examples/task-chain -o bin/task-chain
bin/task-chain
```

### Bounded file reads

`read_file(&(), "example.txt", limit)` plans a regular-file read. After the plan
joins, match `Completion::Ready(bytes)`, `Completion::Cancelled`, or
`Completion::Failed(failure)`. The same cases apply to `open_file` and
`create_file`, whose ready values are owned file handles. The work runs
on libuv's worker pool. Cancellation skips queued work when possible and
asks a running worker to stop between reads. The scope waits for the worker
to return and close its descriptor before handing back the result.
When reads are joined, each child reports its own result.

```sh
../kursal/bin/kursal build examples/async-read -o bin/async-read
bin/async-read kur.toml README.md
```

The example joins two reads under a common deadline and writes their contents
in argument order. Each file is limited to 64 KiB.

### Copy a file with bounded reads and writes

```sh
../kursal/bin/kursal build examples/file-copy -o bin/file-copy
bin/file-copy README.md README.copy.md
```

The example uses `async::with_runner` to share one libuv loop across the
open, create, read, and write operations. Inside the callback,
`&runner.run(plan)` runs and joins one plan at a time. Use
`&runner.run_with_deadline(plan, duration)` to set a parent deadline for that operation.

The copy uses `source.forward_next(destination)` to prepare a read followed
by a send. After a read joins, the step returns the source alongside
`TransferStep::Send(plan)` or `TransferStep::End(writer, status)`. Drive
the send plan to recover the writer and release the item before pulling
another chunk. An end returns the writer with a ready status for EOF or the
read's timeout, cancellation, or failure status.

Each sequential write starts at the file's current position.
The worker continues through short writes. `&destination.position()` reports
the total accepted even after cancellation or failure. For random access,
`write_chunk(offset, bytes)` returns `(file, bytes, count, status)`. The count
includes any bytes accepted before cancellation or failure, and the
sequential position stays the same. [Linux positioned I/O manual](https://man7.org/linux/man-pages/man2/pwrite.2.html)

The destination must be a new path. Pass an optional third argument to set
a parent deadline in milliseconds for each write. A zero budget expires before
the write starts. If a copy fails or times out, the destination contains the
bytes written so far.

## Code and checks

- `kable/` — command-line program and built-in routes
- `lib/async/` — the runner, tasks, jobs, the lock, and bounded file reads
- `lib/socket/` — listeners and sockets as plans on the runner's loop
- `lib/httpd/` — the HTTP server, the router, streamed bodies and responses, and static files
- `lib/http/` — owned request and response types, path matching, and response encoding
- `lib/json/` — the JSON codec
- `lib/task/` — portable task plans and scope policy
- `lib/thunk/` — delayed calls and explicit suspension
- `lib/virtual_clock/` — deterministic timer driver
- `examples/httpd-hello/` — routes, a request body echo, and a streaming upload
- `examples/httpd-todos/` — a JSON API over shared state
- `examples/httpd-static/` — streams files from a document root
- `examples/socket-session/` — a line session with a retry after an idle read
- `examples/task-cancel/`, `task-stress/`, `task-lock/` — cancellation, many tasks, and exclusion
- `examples/async-read/` — two bounded reads under a shared deadline
- `examples/timer-race/` — timer races, joins, and nested cancellation with linear payloads
- `examples/task-chain/` — explicit sequential adapters and owned state on both engines
- `examples/thunk-message/` — a message parser that resumes one line at a time

```sh
python3 tests/integration.py --check-timeout
```

The integration suite builds Kable and the examples with the adjacent Kursal
compiler. It checks timer races and file reads, HTTP framing and request limits,
bodies streamed past a megabyte, a refused request answered instead of reset,
the connection cap, the route table, shared state under 50 competing tasks,
cancellation and shutdown with connections in every state, and static files
with ranges. Omit `--check-timeout` to skip the longer request deadline checks.

## License

Kable is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in Kable by
you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or
conditions.
