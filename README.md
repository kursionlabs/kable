# Kable

Kable is a small HTTP server written in Kursal. It uses libuv for TCP and
connection lifetimes and llhttp for incremental HTTP request parsing.

## Build and run

Use Kursal revision `e61cff4` to reproduce the integration build.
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
`POST /echo` collects the request body and returns it as `application/octet-stream`.
Kable accepts HTTP/1.0 and
HTTP/1.1 origin-form requests, including content-length and chunked bodies,
and serves one request per connection. An `Expect` header receives a 417.
The limits are 128 active connections, 16 KiB for the request line and
headers, 1 MiB for the decoded body, and 1088 KiB for the full request on the
wire.

## A todo application

The [todo API](examples/todos/lib.kur) serves `GET /todos`, `POST /todos`, `GET /todos/:id`, and `PATCH /todos/:id`
from an in-memory store shared by the listener. A create handler returns a request-scoped
pipeline when the headers arrive:

```kursal
fn create(request: Request!) -> AppAction![Todos!] {
    request.json(decode_as[NewTodo!])
        .update(insert)
        .reply_with(created)
}
```

`json` checks the media type, collects at most 4096 bytes, and gives the owned
buffer to the application's decoder. The decoder returns an optional typed value.
For a route with different limits, use
`request.json_with_options(decode_as[NewTodo!], JsonOptions.{ max_bytes: 8192, read_size: 1024 })`.
`max_bytes` bounds the whole payload. `read_size` caps each subsequent socket read
after headers and defaults to the transport's buffer size. The decoder receives the
assembled body once, including bytes already read with the headers.

Only a successful decode enables `update`. It lends the current store for one
synchronous call, then `reply_with` renders its output. Independent requests can
finish in any order. A reset before handoff skips the update. A reset after an
update can lose the response to that update.

Register an item route with `.get("/todos/:id", show)`. In the handler,
`&mut request.path_param("id", parse_usize)` (using `http::path::parse_usize`) reads the captured bytes and returns
an optional integer. Each named segment matches one nonempty path segment.
Matching excludes the query string and preserves percent escapes. If multiple
routes match the same method and path, the first registered handler runs.

New todos start with `done` set to `false`. PATCH takes a JSON object with a
boolean `done` field and returns the updated todo. The handler parses the ID at
the headers and carries it through the body read with `.update_with(id, set_done)`.
A GET during a partial upload sees the previous value.

The Todo app uses Kable's synchronous Kursal JSON codec in [lib/json](lib/json/lib.kur).
`decode` consumes a buffer and returns an owned value or an error with a byte offset.
The `Deserializable[NewTodo!]` instance takes the `title` field as decoded UTF-8
text and checks that it is nonempty. `decode_as[NewTodo!]` combines parsing and
that schema check into the decoder callback. For responses, `Serializable[Todo!]`
defines how one todo becomes a JSON value. Object fields and array items accept
serializable values directly, and `.encode()` writes compact JSON. The decoder accepts up to 128
nested arrays and objects and rejects duplicate keys, including escaped equivalents.

Build and start the example, then use the printed loopback address.

```sh
../kursal/bin/kursal build examples/todos -o bin/todos
bin/todos
# In another terminal, set URL to the printed address.
curl -i -H 'Content-Type: application/json' -d '{"title":"Try Kable"}' "$URL/todos"
curl -X PATCH -H 'Content-Type: application/json' -d '{"done":true}' "$URL/todos/1"
curl "$URL/todos/1"
curl "$URL/todos"
```

## Serve a directory

```sh
../kursal/bin/kursal build examples/static-files -o bin/static-files
bin/static-files examples/http-file 8080
```

From another terminal, run `curl http://127.0.0.1:8080/example.txt`. Pass the
directory you want to serve as the first argument. The port defaults to 8080.
The server listens on loopback, accepts `GET` and `HEAD`, and serves
`index.html` for paths ending in a slash.

Opening the file and checking its length use the worker pool with a two-second
deadline. `GET` sends `Content-Length` and reads one 64 KiB chunk after
each socket write completes. `file.chunks(offset, length)` creates an
owned `FileChunks!` stream. Its `Stream.next()` plans one read and returns
the stream with a chunk, EOF, cancellation, or an error after the read
joins. Only a nonempty chunk advances the cursor. The server uses the same
response writer as `reply(response_stream::stream(status, content_type, length, source))`,
where `length` is an `Option[u64]`.
It sends the headers, then pulls and sends one body chunk at a time. The
writer releases the source after the final write joins or when a read or
write is interrupted. Early EOF or a chunk that exceeds the declared length
ends the response with fewer bytes than its declared length. `HEAD`
uses the declared length and discards the source without pulling it.
Each completed nonempty write restarts the five-second idle timer, so a
transfer can continue while writes make progress.

`GET` accepts a single byte range such as `Range: bytes=0-31`,
`bytes=32-`, or `bytes=-32`. A satisfiable range returns `206 Partial
Content` with `Content-Range`, and an unsatisfiable range returns `416`
with the file size in `Content-Range`. The server ignores multipart ranges
and requests with `If-Range`. `HEAD` reports the full file length.

The server sets the content type for common web files. Path resolution uses
Linux’s `openat2` to stay below the document root and reject symlinks.
This executable requires Linux 5.6 or later. [Linux `openat2` manual](https://man7.org/linux/man-pages/man2/openat2.2.html)

## A small async server

`Server!::bind` accepts handlers returning a `Response!` or an `Action!`. The hello server
uses `reply(response)` to send one response immediately and `after(response, duration)` to delay another.
Both functions accept buffered and streamed `Response!` values. A buffered
reply sends its headers and body in one write.

```kursal
use http::{Request!, Response!};
use server::{Action!, after, reply};
use std::time::Duration;

fn hello(request: Request!) -> Action! {
    let mut request = request;
    let delayed = &mut request.path_is("/delay");
    request.destroy();

    if delayed {
        after(Response!::text(200, "done\n"), Duration::from_secs(1))
    } else {
        reply(Response!::text(200, "Hello from Kable!\n"))
    }
}
```

```sh
../kursal/bin/kursal build examples/hello-server -o bin/hello-server
bin/hello-server
```

Request `/delay` in one terminal, then request `/` from another while the
timer is still pending. The hello reply can arrive first. The timer belongs
to the delayed request and is cancelled when that request ends.

## Connection lifetimes

The linear `Server!` in `lib/server/` owns the handler and its TCP listener
scope. The same transport runs HTTP and the TCP echo example. Each HTTP
connection attaches its own parser and request buffers to the transport.
Each request read runs in a TCP scope under the same ten-second deadline.
After the read joins, TCP lends the fragment to the HTTP parser. The parser
keeps its state across fragments and accepts the same input from memory.
After queuing a response, the connection has five seconds to write it,
half-close, and drain peer input.

Handlers run after the headers are validated. `Request!` owns a `Body!` that
implements `task::Stream` and yields decoded byte chunks. After routing,
`request.into_body()` releases the target and returns the owned stream. Use
`request.into_body().collect(limit)` to collect directly in the request parser, as in `/echo`, or
`body.destroy()` to discard it. Body pulls and collection use the original
request deadline. A reply can finish the request before the peer sends the
rest of the body.

For mapped bodies and other byte streams, import `async::CollectBytes` to call `source.collect(limit)` on an owned
byte stream. The plan produces a buffer at EOF, including an empty buffer
for empty input. It reports `Failure::LimitExceeded` if the yielded bytes
exceed the limit. After a transform, the limit applies to the transformed
bytes. The HTTP handler translates that failure to 413. The HTTP parser
also enforces its own input cap and request deadline.

The [collect-file example](examples/collect-file/lib.kur) uses the same
operation on file chunks. It accepts a path, byte limit, and optional
collection deadline in milliseconds.

```sh
../kursal/bin/kursal build examples/collect-file -o bin/collect-file
bin/collect-file examples/http-file/example.txt 65536
```

`&body.content_length()` exposes the original declared length as an option.
The HTTP stream test fixture passes the body and that option straight to
`reply(response_stream::stream(...))`. A known length sets `Content-Length`.
An unknown length uses chunked encoding for HTTP/1.1 and ends at connection
close for HTTP/1.0. The connection alternates one pull with one joined write.
The client reads as it uploads. For a chunked response, the terminal chunk
is sent only after a clean EOF from the body stream.

On SIGINT or SIGTERM the server stops accepting, cancels connections still
reading or waiting on a timer, and lets connections with queued responses
finish within their existing deadlines. Shutdown releases any response held
by a cancelled timer. The loop drains pending callbacks and closes all handles
before `Server!.run()` releases the Kursal handler.

Handlers run on the event loop and should return promptly. Import
`task::PlanOutput` and build a deferred reply with `plan.respond(...)`.
A transport error, the request deadline, or shutdown cancels unfinished
plans. A client can half-close its sending side and still receive the response.

### A file response with a deadline

```sh
../kursal/bin/kursal build examples/http-file -o bin/http-file
(cd examples/http-file && ../../bin/http-file)
```

Request `/file-with-timeout` on the printed address to read the bundled
`example.txt` with a 64 KiB limit and a one-second deadline.

```kursal
use async::read_file;
use std::str::StaticRead;
use std::time::Duration;
use task::PlanOutput;

let access = StaticRead::new();
read_file(&access, "example.txt", FILE_LIMIT)
    .within(Duration::from_secs(1))
    .respond(|outcome| file_response(outcome))
```

The terminal `respond` hands the plan to the request. Its callback consumes the
joined output and can return a response or another action. When the request
ends before the callback can run, the host releases the output through
`Discard`. Use `respond_with` to supply a cleanup function. A local timeout
on an active request delivers `TimedOut` to the callback after join. Here
`file_response` turns that outcome into HTTP 504.

### Two independent file reads

`/file-join` starts reads of `example.txt` and `footer.txt` together using
`zip(first, second)`. Both reads have a
64 KiB limit and share the one-second deadline.
The response appends the footer after the first file’s bytes regardless of
which read finishes first.
A timeout returns 504 after both workers retire, and the plan releases
any partial results. [Parallel file handler](examples/http-file/file_join.kur)

### Dependent file reads

`/file-sequence` reads `example.txt`, then chooses the footer from its contents.
`plan.and_then(next)` calls `next` with the successful result and uses the
plan it returns to finish the computation. Both stages share the enclosing
deadline. A failure skips `next`, and cancellation releases any joined value
that cannot be handed over. `/file-sequence-with-timeout` puts a one-second
deadline around both reads. The CLI uses the same plan with `run` and `join`.
[Dependent file computation](examples/http-file/file_sequence.kur)

```sh
(cd examples/http-file && ../../bin/http-file --read-page)
(cd examples/http-file && ../../bin/http-file --join-pages)
```

### Close without a reply

Return `Action!::Close` from a handler or a reply callback to close the
connection without sending an HTTP response. In the file example, `/close`
closes immediately and `/close-after-read` closes after the read joins and
the callback releases its outcome.

## Delayed and suspended computations

`thunk::delay(state, evaluate)` stores an owned call. `force()` passes its
state to `evaluate` and returns the result. `discard()` releases the state
through `Discard`. Use `delay_with(state, evaluate, cleanup)` to supply
a cleanup function.

`thunk::defer(state, evaluate, cleanup)` stores a one-shot call that takes
input on `resume(input)`. For an abandoned call, `discard_with(context)`
passes the state and context to cleanup. Task sequences use the context to
return any prior result to the skipped handoff's cleanup callback.

Import `thunk::Resumable` to call `resume(input)`. Each resume consumes the
current state and returns `Step::Done(output)` or `Step::Suspended(next)`.
Import `thunk::Discard` to release abandoned state with `discard()`. A
named state can implement both traits directly.

`thunk::suspend(state, step)` builds a `Suspension!` that implements
`Resumable` and `Discard`. Each step can return updated state, which the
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

1. Implement `PlanDriver[Scope]` to register timers and pairs and report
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

An engine that supports sequences also implements `Clock` and
`StageDriver`. Pass an optional absolute deadline in the engine's clock to
`drive_sequence_until`. Each stage uses that deadline and reports parent
deadline expiry alongside its joined output. [Driver interfaces](lib/task/driver.kur) · [Sequence interfaces](lib/task/sequence.kur)

### Pull-based streams

Import `task::Stream` to call `source.next()`. It moves the source into a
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

Import `task::Sink` to call `writer.write(bytes)` on an output file or a TCP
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

`read_file(&access, path, limit)` plans a regular-file read. After the plan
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

## Scoped TCP reads and writes

`lib/tcp/` runs a loopback listener with one in-flight operation per
connection. `Listener!::bind_connections(port, read_next)` calls
`read_next(connection)` once per accepted connection. Import `task::PlanOutput`
to use `.defer_tcp(...)` on a plan and `task::Sink` to use `.send(...)`. The
echo handler uses them to run both
`connection.next_within(Duration::from_secs(1))` and
`connection.send_within(bytes, Duration::from_secs(1))` on the listener loop.
`next_within` reports `StreamOutcome::TimedOut` so the session can retry an
idle read.
`send` releases the buffer after the write joins and hands back the connection
and completion. The echo resumes reading after a send succeeds within its deadline.

Use `.send(bytes)` to give the write the connection's lifetime. The
continuation can hand the connection back to `read_next` after the write joins.

```kursal
connection.send(bytes).defer_tcp(|result| {
    let (connection, status) = result;
    match status {
        Completion::Ready => read_next(connection),
        _ => connection.close(),
    }
})
```

Use `connection.write(bytes)` when the continuation needs ownership of the
buffer back along with the connection and completion. Cancelling an in-flight
write closes the socket and waits for the write callback. Delivery progress
is unspecified on failure or cancellation. On SIGINT or SIGTERM the listener
stops accepting and waits for pending scopes to join.

```sh
../kursal/bin/kursal build examples/tcp-echo -o bin/tcp-echo
bin/tcp-echo
```

Connect to the printed address with a TCP client such as `nc 127.0.0.1 PORT`.
The example echoes binary data and gives each read and write one second.
Other connections can continue while either operation is pending.

### Connection-local state

The session example gives each connection a `Session!` that owns its
pending bytes and tracks whether it has retried an idle read. The read
continuation uses `Resumable` to feed each chunk into the session. A chunk
resets the retry flag. When the session returns complete lines, the write
continuation holds the trailing bytes in a fresh session until the write
joins. The read uses `.defer_tcp_owned_with(state, resume, discard)` to log
a discarded read. The write uses `.defer_tcp_owned(state, resume)` to clean up
its state and outcome through `Discard`. An active continuation receives the
state and the `(connection, outcome)` pair, including after a local timeout.
On shutdown, socket closure, or submission rejection, the listener closes
the socket and the continuation's cleanup runs after collection.

```sh
../kursal/bin/kursal build examples/tcp-session -o bin/tcp-session
bin/tcp-session
```

## Code and checks

- `kable/` — command-line program and built-in routes
- `lib/thunk/` — delayed calls and explicit suspension
- `lib/task/` — portable task plans and scope policy
- `lib/async/` — libuv driver and bounded file reads
- `lib/virtual_clock/` — deterministic timer driver
- `lib/http/` — owned request and response types and response encoding
- `lib/server/` — server lifecycle and the native libuv and llhttp adapter
- `lib/tcp/` — scoped TCP reads, deadlines, and writes
- `examples/hello-server/` — immediate and delayed replies in one handler
- `examples/static-files/` — streams files from a document root
- `examples/http-file/` — bounded file replies, parallel reads, and an owned continuation
- `examples/async-read/` — two bounded reads under a shared deadline
- `examples/timer-race/` — timer races, joins, and nested cancellation with linear payloads
- `examples/task-chain/` — explicit sequential adapters and owned state on both engines
- `examples/thunk-message/` — a message parser that resumes one line at a time
- `examples/tcp-echo/` — TCP echo with an idle read deadline
- `examples/tcp-session/` — owned connection state across a read retry

```sh
python3 tests/integration.py --check-timeout
```

The integration suite builds Kable and the examples with the adjacent Kursal
compiler. It checks timer races, file reads, HTTP framing and request limits,
and TCP state across read deadlines and shutdown. The hosted file check holds
a worker inside a read so it can verify that `/health` stays responsive,
sequential plans join in order, and shutdown waits for the active stage.
It also checks cancellation after a TCP reset and delivery after a half-close.
Omit `--check-timeout` to skip the longer request and streaming deadline checks.

## License

Kable is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in Kable by
you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or
conditions.
