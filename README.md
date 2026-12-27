# Kable

Kable is a set of small libraries that let async work happen in Kursal, in Kursal's own style:
capabilities, linear values, no hidden global state. You choose how a task suspends, as straight-line
code on its own stack (a fiber) or as a state machine with no stack (a plan), and which event source
sits underneath (libuv, or a deterministic simulator). Services such as TCP, files and signals are
written once, as plans, and work with either.

The flagship application is an HTTP server whose handlers are straight-line code: each connection is a
fiber on a single-threaded runner, and a handler waits with `run(@runner, plan)` while the other
connections carry on. It uses libuv for sockets and the event loop, and llhttp for incremental HTTP
request parsing.

## Build and run

Kable needs the adjacent `../kursal` checkout, built with `scripts/bootstrap.sh`, and the libuv and
llhttp development packages. `tests/integration.py` builds with `../kursal/bin/kursal`; set `KURSAL` to
use another compiler. Rebuild the compiler after updating Kursal so format strings use the same
standard-library paths as Kable. From this repository:

```sh
pkg-config --modversion libuv libllhttp
mkdir -p bin
../kursal/bin/kursal build kable -o bin/kable
bin/kable 8080
```

Kable listens on `127.0.0.1`. The port defaults to 8080; pass `0` to have the OS choose one. Kable
prints the listening address at startup.

```sh
curl http://127.0.0.1:8080/
curl -I http://127.0.0.1:8080/health
curl --data-binary 'hello' http://127.0.0.1:8080/echo
curl http://127.0.0.1:8080/delay
```

`GET` and `HEAD` are available at `/`, `/health`, and `/delay`. `/delay` waits one second on the event
loop while other requests can proceed. `POST /echo` reads the request body and returns it as
`application/octet-stream`. Kable accepts HTTP/1.0 and HTTP/1.1 origin-form requests, including
content-length and chunked bodies. An `Expect` header receives a 417. Connections are kept alive: a
connection serves up to 100 requests and closes after 5 seconds without one. The other defaults are 128
connections (more are closed unread), 16 KiB for the request line and headers, 1 MiB for a body read
with `body`, and up to 1 GiB for a body a handler streams with `chunk`. Every number is an option; see
[Configuring the server](#configuring-the-server).

## The libraries

Each package is one word and usable on its own. The design, with the reasoning behind each choice, is in
[docs/DESIGN.md](docs/DESIGN.md); the obligations of the few `unsafe` kernel calls are in
[lib/runtime/CONTRACTS.md](lib/runtime/CONTRACTS.md).

| Package | What it is |
| --- | --- |
| `runtime` | `Runner!`, the `Plan` contract and its driver `run`, `select`, `Sleep!`, scopes and jobs, cancellation, budgets and shields. The `Backend` trait that event sources implement. No I/O. |
| `fiber` | Stackful tasks: `spawn`, `spawn_detached`. The one native piece is the stack switch. |
| `tcp` | `listen`, `accept`, `connect`, `read`, `write`, `shutdown`, `close` as plans. |
| `fsio` | `open`, `size`, `read_at`, `write_at`, `close` as plans. `Mode::ReadBeneath` refuses paths that leave the working directory. |
| `signal` | `termination()`: a plan that completes on SIGINT or SIGTERM with the signal number. |
| `sync` | `State!` and `Shared`: a fair lock whose capability token is a linear value, and a condition (`wait`, `notify_one`, `notify_all`). |
| `uvio` | The libuv backend. The C shim only records completions. |
| `sim` | A deterministic backend: virtual clock, in-process network, in-memory files. |
| `http`, `httpd`, `json` | HTTP types and parsing, the server and router, and the JSON codec. |
| `slot` | A value on the heap that C callbacks and tasks reach through one copyable handle. |

### Plans

A plan is a value that describes waiting for something. Every service builds one, and both task models
drive it through the same five methods:

```kursal
forall Task -> Output.
trait Plan {
    fn stage(@task: Task, @rt: Runner!);               // submit its ops
    fn watch(@task: Task, @rt: Runner!, who: Waiter);   // name the task to wake when they complete
    fn ready(@task: Task, @rt: Runner!) -> bool;       // can collect finish without waiting?
    fn cancel(@task: Task, @rt: Runner!);              // end it early
    fn collect(task: Task, @rt: Runner!) -> Output;        // consume it, releasing its ops
}
```

Cancelling a plan asks it to stop and does not collect it: a stopping plan may need more events before
it can return its buffers and sockets, so the driver polls again and collects only once `ready` is true.
`select(a, b)` follows the same rule for the loser of the race, so it returns once the loser has unwound,
which can be a little after the winner finished. See
[lib/runtime/CONTRACTS.md](lib/runtime/CONTRACTS.md) for the full lifecycle.

`tcp::read(&socket, buffer)` is a plan, `runtime::sleep(ms)` is a plan, and `select(a, b)` is a plan
made of two. Plans hold plain op ids, never handles of the runtime, so they are easy to write by hand:
[tests/runtime-control](tests/runtime-control/lib.kur) wraps `Sleep!` in a plan with no result, and
[lib/tcp](lib/tcp/lib.kur) is a leaf for every socket operation.

### Two ways to suspend

**Stackful.** A fiber is straight-line code with its own stack. Inside one, `run(@rt, plan)` parks
the fiber until the plan completes and then returns its value, so a task reads like the steps it takes.
A fiber is started in a scope, which gives back a `Job!` that must be collected:

```kursal
var exists 's. scope = open_scope();
let job = spawn(@scope, @rt, |@lane| -> u32 {
    let (count, bytes) = run(@lane, read(&socket, Buffer!::with_capacity(4096usize)));
    ...
});
let value = scope.@collect(@rt, job);
scope.close();
```

`Scope!['s]` and `Job![Out, 's]` share a brand and `Job!` is linear, so a job cannot outlive its scope
or be forgotten. `spawn_detached` starts a fiber nobody collects, which the runtime frees when it
returns; `rt.run_until_idle()` and `rt.drain(grace_ms)` wait for those.

**Stackless.** A plan can be a task of its own, written as a state machine with no stack. `scope.spawn_plan`
returns a `Job!` and `spawn_plan_detached` returns nothing; the loop polls the plan when one of the ops it
watches completes. A connection becomes an enum whose variants own the plan they are waiting on, and
`ready` moves it forward. The cost is the boilerplate of the states; the gain is no stack per task, and
a program that uses only plans does not link the fiber shim at all (`tests/integration.py` checks the
symbol table).

The models mix freely: a fiber `run`s any plan, including a state machine written by hand, and a plan
task can wait on a fiber's job (`job_done`). Code on the runner's own stack, outside any task, can `run`
plans too: waiting there is a step of the event loop.

### Outcomes

Every plan that can fail or be cut short answers with `Outcome[T]`: `Done(value)`, `Failed(errno)` or
`Cancelled`. A cancellation is its own variant, so it can never be mistaken for an errno (the backend
status for it is -125, `ECANCELED`). Services whose buffer must come back answer `(Outcome[n], Buffer!)`.
Code that does not care about the difference writes `.result()`, which folds `Cancelled` into `Err(-125)`.

### Cancellation, budgets and shields

`job.cancel(@rt)` asks a task to stop. Its parked wait ends at once, reading as `Cancelled`, and each later wait it starts is cancelled too, so a cancelled task unwinds through ordinary
control flow. Cancelling a task parked in `collect` cancels the task it waits for. `rt.cancelled()` says
whether the task was asked to stop.

- `rt.within(ms, |@lane| ...)` gives every wait inside it one shared budget; a wait that starts after
  it has run out is cancelled at once. Inside another bound it can only tighten it.
- `rt.shielded(|@lane| ...)` lets the plans it starts finish although the task is cancelled. Use it
  for the one thing that must complete, such as sending a response. It also clears an outer deadline,
  while a `within` inside it still applies.
- A closure cannot lend what it captured, so code holding a `&socket` uses the guard forms instead:
  `shield()`/`unshield(guard)` and `bound(ms)`/`unbound(guard)`. The guards are linear, so one cannot be
  forgotten.

### Shared state

`State!::open(value)` returns an owner and a copyable `Shared` reference under a fresh brand. A task
takes the write capability with `lock`, which parks while another task holds it and serves waiters in the
order they asked, and returns it with `unlock`. `update` needs the capability, so two accesses cannot
overlap, and a nested update is a compile error. `with(@rt, @|@value| ...)` holds the lock for one
call that cannot wait. `acquire()` is the same wait as a plan, for a task that is a state machine. The
wait of `lock` can be cancelled (a deadline or a stop request): it then answers `Cancelled`, the task leaves the
line, and a token `unlock` had already reserved for it is not lost. `with` shields its wait, since its
closure must run exactly once; `try_with` is the cancellable form (its closure may go uncalled, and is lent like `with`'s), and answers
`Cancelled` if the wait was cut short; use it or `lock` where a stuck lock must not hang the task.

Each state also has one condition. `shared.wait(@rt, token)` lets go of the lock, parks until
`notify_one(@rt, &token)` or `notify_all` (which take the token by lend, so the notifier holds the lock),
then takes the lock again and returns the token with an `Outcome[()]`: `Done` if notified, `Cancelled` if a
deadline or stop cut the wait first. The token always comes back, so a cut wait unwinds with the lock held.
Waiters wake in order and must recheck their condition in a loop. `examples/bounded-channel` and
`examples/connection-pool` are built on it.

### Backends and testing without a network

A backend is a type with `Backend`: `submit`, `cancel`, `poll`, `turn`, `now` and `close`. It takes plain
`Op` values and only ever records `Completion { id, status }`, so nothing in it calls into runtime state.
The runtime erases it behind a table of function pointers, so plans and services never name one.

`Uvio` serves the op kinds on libuv; file work runs on libuv's thread pool and never touches the
caller's buffer after a cancel. `Sim` serves the same kinds with no outside world: time jumps to the
next timer, a write reaches its peer when it is submitted, and files are in memory. A run is a function
of the order its tasks run in, so it is instant and repeatable.

```kursal
let sim = Sim::new();
let world = sim.world();                          // a copyable name for the simulator's state
world.add_file("note.txt", "served from memory\n");
with_runner(sim, |@rt| -> u32 { ... world.raise(15i32); ... })   // deliver SIGTERM
```

[tests/tcp](tests/tcp/lib.kur) and [tests/fsio](tests/fsio/lib.kur) run each scenario on libuv and on
`Sim`, [tests/sim](tests/sim/lib.kur) covers what only the simulator offers (injected signals, exact
timing, a closed peer, a refused port), and [tests/httpd-sim](tests/httpd-sim/lib.kur) runs the whole
HTTP server in virtual time: a 408 lands at exactly the read budget and an idle connection closes at
exactly the idle limit. Writing another backend means implementing `Backend`; `lib/sim` is the smallest
complete example.

## The HTTP server

`httpd` is the server. A handler takes the runner and the `Request!` and returns a `Response!`;
`serve_until_terminated` stops accepting on SIGINT or SIGTERM, cancels connections that are still reading
or waiting, and lets a response that is already being written finish. A cancelled handler's answer is not
sent. `httpd::router` maps method and path to handlers, answers 404 and 405 with `Allow`, serves HEAD from
GET, and passes every handler one copyable context.

```kursal
fn hello(@runner: Runner!, nothing: (), @request: Request!) -> Response! {
    Response!::text(200, "Hello from Kable!\n")
}

fn delay(@runner: Runner!, nothing: (), @request: Request!) -> Response! {
    run(@runner, sleep(1000u64));
    Response!::text(200, "done\n")
}

let router = Router!::new().get("/", hello).get("/delay", delay).post("/echo", echo);
serve_routes(@runner, listener, (), router);
```

[examples/httpd-hello](examples/httpd-hello/lib.kur) is the complete program, including a request body
echo and a streaming upload.

### Connection lifetimes

Each connection is a fiber that serves requests one after another. Reading the head and a buffered body
of one request shares a single budget (`read_ms`, 10 seconds), so a client that trickles bytes cannot
hold a connection. A streaming body (`chunk`) gives each read that long instead, because it judges
progress and not total time. Between requests a connection waits `idle_ms` (5 seconds) for the next one
and then closes quietly. A response gets `write_ms` (5 seconds) to write, and a streamed one restarts
that timer with every completed write. The budgets run on the runner's clock, so under `Sim` they are
spent exactly.

A connection stays open after a response only if all of these hold: the client allows it (HTTP/1.1
without `Connection: close`, or HTTP/1.0 with `Connection: keep-alive`), the request was read to its end,
the response went out whole and did not end by closing the connection, fewer than `max_requests` have
been served, and the server is not shutting down. Every response says which, with a `Connection` header.
A request refused with a status (400, 413, 417 and so on) always ends the connection, since its body may
still be on the wire. Bytes that arrive after one request, such as a pipelined next request, are kept for
the next turn.

When a connection ends, the server half-closes it (`tcp::shutdown`) and discards what the peer still
sends, for at most `linger_ms` (one second), before it closes. Without that, a request refused with its
body in flight (a 413, say) would be answered with a connection reset the client could not read past.

A handler reads its body one of two ways, and should not mix them:

- `request.body(@runner, limit)` reads the whole body up to `limit` bytes. A declared length over
  the limit is refused with 413 before anything is read.
- `request.chunk(@runner, limit)` returns the next piece, `Some(bytes)` while the body goes on and
  `None` at the end, so an upload need not fit in memory. The error in either case is the status to send:
  413 over the limit, 408 when the peer stalls, 400 when it hangs up early.

`request.json(@runner, decode)` checks the media type, reads at most 4096 bytes and hands the buffer
to the decoder. It is the first thing the todo handlers do, so a wrong media type is refused with 415
before any body is read.

### Streamed responses

A response body can be pulled from a source as it is sent. A source implements `ByteSource`:

```kursal
instance ByteSource[Chunks!] {
    fn pull(@source: Chunks!, @rt: Runner!) -> Pulled!;    // Bytes(buffer), Eof or Failed
    fn discard(source: Chunks!, @rt: Runner!);                  // let go of it, finished or not
}

stream::stream(head, Option::Some.(length), source)                 // a Response!
```

The connection pulls a chunk and writes it, one at a time, on its own stack, so each pull and each write
is a plain wait. A length gives the body `Content-Length`; none sends it chunked (or until close, for
HTTP/1.0). [lib/httpd/static_files.kur](lib/httpd/static_files.kur) is the example: a file read in 64 KiB
pieces with `fsio::read_at`.

### Configuring the server

`Config` holds every timeout and limit. Start from `Config::default()` and change what differs with the
`with_` methods, then pass it to `serve_with`, `serve_until_terminated_with` or `serve_routes_with`:

```kursal
let config = Config::default().with_idle_ms(2000).with_max_connections(512);
serve_routes_with(@runner, listener, config, (), router);
```

| Field | Default | Meaning |
| --- | --- | --- |
| `read_ms` | 10000 | budget for a request's head and a buffered body |
| `idle_ms` | 5000 | wait for the next request on a kept-open connection |
| `write_ms` | 5000 | budget for a buffered response |
| `stream_ms` | 5000 | one streamed write, or one read of a streamed body |
| `linger_ms` | 1000 | how long a closing connection is drained |
| `max_connections` | 128 | connections at once; past it, new ones are closed unread |
| `max_requests` | 100 | requests per connection; 1 turns keep-alive off |
| `max_head` | 16384 | bytes for the request line and headers |
| `max_body` | 1 GiB | the most body any request may declare |
| `access_log` | off | one line per request on standard error |
| `metrics` | none | where the server counts what it does |

`tcp::listen_at(address, port)` listens on an IPv4 address other than loopback (`a.b.c.d` packed as
`a<<24 | b<<16 | c<<8 | d`). The `kable` program takes the same settings as options: `--host` (a dotted
IPv4 address), `--read-ms`, `--idle-ms`, `--write-ms`, `--max-connections`, `--max-requests`,
`--max-head`, `--access-log` and `--metrics`, then the port.

### Access log and metrics

With `access_log` on, each request writes one line to standard error when its response has been sent:
`METHOD TARGET STATUS BYTESB MSms`, for example `GET /health 200 142B 0ms`. `BYTES` counts everything
written for the response, headers included, and the time runs from the request's first byte. A request
that could not be parsed logs `OTHER - 400 ...`, and a request cancelled by shutdown logs nothing,
because nothing is sent for it.

`Metrics::open()` makes a set of counters that is copied freely, so a handler can take it as its context
and show it:

```kursal
let metrics = Metrics::open();
let config = Config::default().with_metrics(metrics);
// in a handler:
Response!::buffered(200, "text/plain; version=0.0.4", metrics.render())
```

`render()` gives lines of `name value` in the Prometheus text format:
`kable_connections_accepted_total`, `_refused_total` (over the cap), `_idle_closed_total`, and the gauge
`kable_connections_active`; `kable_requests_total`, `kable_requests_reused_connection_total` (keep-alive
reuse) and `kable_requests_cancelled_total` (dropped at shutdown); `kable_responses_total{class="2xx"}`
and the other classes; and `kable_response_bytes_total`. `kable --metrics` serves them at
`GET /metrics`. Close the handle with `metrics.close()` after the server has stopped. `get` reads one
counter from code that wants a number instead of text.

## A todo application

The [todo API](examples/httpd-todos/lib.kur) serves `GET /todos`, `POST /todos`, `GET /todos/:id` and
`PATCH /todos/:id` from an in-memory store that every connection shares through `State!` and `Shared`. A
handler reads like the steps it takes:

```kursal
forall 'k.
fn create(@runner: Runner!, todos: Shared[Todos!, 'k], @request: Request!) -> Response! {
    match request.@json(@runner, decode_as[NewTodo!]) {
        Ok(todo) => {
            var todo = todo;
            let id = todos.with(@runner, @|@todos| insert(@todos, &todo));
            todo.title.destroy();
            Response!::buffered(201, "application/json", Object!::new().field("id", id).encode())
        },
        Err(status) => Response!::rejected(status),
    }
}
```

`todos.with` holds the lock for one call that cannot wait. A handler that must wait while it holds the
store takes the capability itself with `todos.lock(@runner)`, reads and writes with
`todos.update(@token, @|@value| ...)`, and returns it with `todos.unlock(@runner, token)`. A task that is
waiting for the lock is cancelled with the rest on shutdown, and it still takes its turn, so the lock
never stays held.

Route parameters come from `request.@path_param("id", |&bytes| parse_usize(&bytes))`, which lends the
captured bytes to the parser and returns an optional integer. A named segment matches one nonempty path
segment. Matching excludes the query string and keeps percent escapes. Routes are tried in the order they
were added.

New todos start with `done` set to `false`. PATCH takes a JSON object with a boolean `done` field and
returns the updated todo.

The app uses Kable's synchronous Kursal JSON codec in [lib/json](lib/json/lib.kur). `decode` consumes a
buffer and returns an owned value or an error with a byte offset. The `Deserialize[NewTodo!]` instance
takes the `title` field as decoded UTF-8 text and checks that it is nonempty. `decode_as[NewTodo!]`
combines parsing and that schema check into the decoder callback. For responses, `Serialize[Todo!]`
defines how one todo becomes a JSON value, and `.encode()` writes compact JSON. The decoder accepts up to
128 nested arrays and objects and rejects duplicate keys, including escaped equivalents.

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

Pass the directory to serve as the first argument. The port defaults to 8080. The server listens on
loopback, accepts `GET` and `HEAD`, and serves `index.html` for paths ending in a slash.

A response streams the file: the headers go out with the exact `Content-Length`, then the body is pulled
and written 64 KiB at a time, each write after the last one finishes. `HEAD` uses the declared length and
sends no body. Every completed write restarts the five-second idle timer, so a transfer can continue while
writes make progress. A short file or an over-long chunk ends the response early.

`GET` accepts a single byte range such as `Range: bytes=0-31`, `bytes=32-`, or `bytes=-32`. A satisfiable
range returns `206 Partial Content` with `Content-Range`, and an unsatisfiable one returns `416` with the
file size in `Content-Range`. The server ignores multipart ranges and requests with `If-Range`. `HEAD`
reports the full file length.

The server sets the content type for common web files. Path resolution uses Linux's `openat2` to stay
below the document root and reject symlinks. This executable requires Linux 5.6 or later.
[Linux `openat2` manual](https://man7.org/linux/man-pages/man2/openat2.2.html)

## More examples

Each shows one part of the task model on its own:

- [socket-session](examples/socket-session/lib.kur): a line echo as one function per connection, with a
  retry after an idle read (`select` of a read and a timer).
- [task-cancel](examples/task-cancel/lib.kur): cancelling parked tasks, a cancelled task cancelled again by
  each wait, cancellation propagating through `collect`, and one budget over many waits.
- [task-stress](examples/task-stress/lib.kur): a chain of 20 000 fibers, each parked collecting the next.
- [task-lock](examples/task-lock/lib.kur): 50 tasks taking turns on one counter, and the lock handing
  itself to the longest waiter.
- [file-copy](examples/file-copy/lib.kur): copying with `fsio`, with an optional budget for each write.
  A write is whole or an error to the caller, so a failure reports only the bytes written whole.

Written to test the design, each on the simulator with exact output (their headers say where the design
hurts as well as where it reads well):

- [retry-budget](examples/retry-budget/lib.kur): retry inside per-try and overall budgets, with injected refusals and latency.
- [fan-out](examples/fan-out/lib.kur): the first failure cancels the other workers; `select` being binary shows.
- [tcp-proxy](examples/tcp-proxy/lib.kur): a half-closing proxy as one task; a socket cannot be split into halves.
- [bounded-channel](examples/bounded-channel/lib.kur) and [connection-pool](examples/connection-pool/lib.kur): built on the `sync` condition.
- [custom-backend](examples/custom-backend/lib.kur): a clock and a mailbox as a `Backend` of your own, about 60 lines.
- [echo-pair](examples/echo-pair/lib.kur): one echo server as a fiber and as a hand-written plan, side by side.

## Code and checks

- `kable/`: command-line program and built-in routes
- `lib/runtime/`, `lib/fiber/`: the runtime and the stackful model
- `lib/tcp/`, `lib/fsio/`, `lib/signal/`, `lib/sync/`: services written as plans
- `lib/uvio/`, `lib/sim/`: the libuv and simulated backends
- `lib/httpd/`: the HTTP server, the router, streamed bodies and responses, and static files
- `lib/http/`, `lib/json/`, `lib/slot/`: request and response types, the JSON codec, and heap slots
- `examples/`: the programs above, plus `httpd-hello` (routes, an echo, a streaming upload)
- `docs/DESIGN.md`: the design; `lib/runtime/CONTRACTS.md`: the `unsafe` kernel calls and what each requires

```sh
python3 tests/integration.py --check-timeout
```

The integration suite builds Kable and the examples with the adjacent Kursal compiler. It runs the runtime
tests (stackless only, stackful, cancellation and shields, the lock, `uvio`, `tcp`, `fsio`, signals, and the
simulator) and checks that code which breaks the runtime's boundary does not compile. It then checks HTTP
framing and request limits, bodies streamed past a megabyte, a refused request answered instead of reset,
the connection cap, the route table, shared state under 50 competing tasks, cancellation and shutdown with
connections in every state, static files with ranges, and file copies that fail or are cut short. Omit
`--check-timeout` to skip the longer request deadline checks.

## License

Kable is licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in Kable by
you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or
conditions.
