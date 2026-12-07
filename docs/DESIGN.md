# Kable whiteboard: async in Kursal as a set of libraries

Status: proposal (revision 2, after review by the kursal session). Nothing here is built
except two spikes in the kursal session's scratchpad (see section 10).

## 1. Goal

Kable is not one runtime. It is a set of small libraries that together let async
work happen in Kursal, in Kursal's own style (capabilities, domains, linear
receipts, no hidden global state). A program picks a *suspension model* (stackless
or stackful) and a *backend*; services (net, fs, time, http) are written once.

Anything that proves generally useful moves into `std` (section 8).

## 2. What everything shares

**The plan value is the contract.** A direct-style "park here, resume with the
completion" needs a frame to come back to; a stackless driver has none, so no single
trait can offer it to both models. The narrow waist is therefore a value:

- Services build *plans*: an op description (a Copy op plus linear `prepare`/`finish`
  state, today's `OperationPlan!`) or a combinator tree (select, join, zip, within).
- The stackless model *drives* plans: `Plan[Task, Driver -> Out]`, one instance per shape.
- The stackful model is a plan driver that can also park a stack:
  `fiber_runner.run(plan) -> Out`.
Services are generic over neither model nor backend-specific. There is no `Suspend`
trait and no `as_plan` / `await_in_fiber` pair: the op is a plan, and the fiber's
adapter is `run`.

**A completion-based backend.** Operations are plain Copy values; `submit` returns an
`OpId` (index + generation); the backend only appends `Completion { id, status, len }`
records, never calling back into runtime state; cancel is by `OpId` and a completion
for a stale id is dropped.

**One domain.** All runtime state (tasks, wait queues, scope nodes, timers) lives in
one capability domain `'k`. Its root is inside the one `Runner!` value, which moves
by value across fiber switches. `Runner!` holds the brand as an existential field, so
user types stay brandless and `with_runner(|&mut runner| ..)` keeps its shape.
Handles are Copy `Ref[_, 'k]` / arena indices. A plan driver is code running with
`&mut Runner!` lent; it never holds nodes of `'k` itself. With one holder, passing
the token through a switch has no soundness problem.

## 3. Layers

```
  apps        httpd, clients, tools
  --------------------------------------------------------------------
  services    net  fs  time  signal  sync            plans, written once
  --------------------------------------------------------------------
  models      [ plan: stackless driver ]   [ fiber: stackful runner ]   user chooses
  --------------------------------------------------------------------
  runtime     Runner! (domain 'k, arena, timer heap), Scope!['s], Job![T, 's],
              completion queue, cancellation, deadlines
  --------------------------------------------------------------------
  backend     ops + Completion queue:  uv | sim | (epoll/io_uring later)
              one thread-safe call: post
```

## 4. The two models

Stackless (`plan`): a task is a linear state machine. Zero extra stacks, fully static,
good for many small ops and for embedding in another loop.

Stackful (`fiber`): a task is straight-line code on its own stack. The only native
code is the ucontext shim (`context.c`, 64 lines); the one unsafe switch is a single
Kursal function (spike: `switch`). Rules: only values cross a park (no lend live
across it, enforced because closures cannot capture a lend); each context runs to
completion with cancellation observed as a value; guard pages and
`-fstack-clash-protection`; the runner value is handed to the waking stack through a
hand-off slot, taken before touching the runtime and given back before switching away.

**Thread confinement is checked at every switch, not static.** A `&mut` lend's value
can be moved out and put back before the lend ends, including via another thread, so
the runner records its home thread and the switch traps elsewhere: one comparison.
(Whether lent places should be movable across threads is a language question kursal
is taking to its user; the check stays meanwhile.)

Interop is a plan: a fiber drives plans with `run`; waiting on a fiber is an ordinary
plan leaf, because a job's end is delivered as a Completion like any other op.

## 5. Services

`Net`, `Files`, `Clock` are capability traits whose operations return plans. They are
independent of the model and of the backend. `socket.next_within(d)` is one
definition used by both models.

## 6. Structured concurrency from brand plus linearity

No per-spawn `Split!` tree is needed, and dynamic fan-out (an accept loop) works:

- `Scope!['s]` and `Job![T, 's]` share the brand; `collect` needs `&mut Scope!['s]`;
  `close` consumes the scope; `Job!` has no `Dispose`.
- A program that compiles collected every job before its scope closed: a leftover
  `Job![_, 's]` can never be consumed, which is a linearity error. A closure cannot
  capture a `Job![_, 's]`, so a job cannot ride a detached task out of its scope.
- Open the scope in straight-line code: `let exists 's. (scope, ..) = runner.scope();`
  (like `Mutex::new`). A closure form `runner.scope(|.., &mut s: Scope!['s]| ..)` is not
  expressible (no higher-rank closure brands; language gap, not planned, not needed).
  Child bodies never mention `'s`, so `spawn(&mut scope, |&mut runner| ..)` is fine.
- Early exit is the caller's: a scope's `close` only asserts that every job was collected (a leftover
  `Job!` is already a compile error), so cancel with `Job::cancel` and collect. `spawn_detached`
  is the explicit escape, owned by the runner's own drain.

## 7. Backends

- `sim`: deterministic virtual clock and network; determinism comes from completion
  order plus the virtual clock, so it needs no hooks into the suspension models.
- `uv`: thin C shim, marshalling only; one `CONTRACTS.md` line per extern.
- later: epoll/io_uring in Kursal (the completion queue is already their shape).
- Timers: a runtime-side timer heap in domain `'k` over one backend timer (fewer FFI
  ops; sim gets determinism for free).
- Cross-thread: only `post`. Foreign-thread handle counts use atomics until std has Arc.

## 8. std candidates (kursal proposes to its user)

- a safe Arc-like box: `clone`, drop reports whether last, payload freed by the last
- a thread-identity call in `std::thread` (the spike used a 4-line C shim)
- Arena/Ref ergonomics: collect concrete pain during the port, no speculative API
- NOT in std: completion ring (until a second user exists), coroutines, a `Slot` cell

## 9. Packages

Dependency aliases are identifiers (`use ops::..`), so names are single words like
kursal's own libraries. `c_sources` and `link_flags` are per package.

| package | contents | native |
|---|---|---|
| `runtime` | Op, Completion, `Backend` trait (erased behind a vtable), `Runner!`, domain, op table with generations, ready queue, the `Plan` driver and combinators, `Scope!`/`Job!`, cancellation | none |
| `fiber` | stackful tasks: `spawn`, the one switch | `context.c` only here |
| `sim` | deterministic backend serving the same op kinds as `uvio`: a virtual clock, an in-process network (listeners by port, paired streams, half-close) and in-memory files, plus `Sim!::add_file` before a run and the plans `raise`, `open_sockets` and `file_is` during one | none (libc `memcpy`) |
| `uvio` | libuv backend for the runtime: timers and TCP ops; the shim only records completions | `uvio.c`, `-luv` |
| `tcp` | listen (`listen_at` for an address), accept, connect, read, write, shutdown, close as plans over the runtime | none |
| `uv` | libuv backend | `-luv` only here |
| `sync` | `State!`/`Shared` lock with fair hand-off: `acquire` is a plan, `lock` waits in a fiber or on the runner's stack; a waiter is one `new_flight` op that `unlock` completes. The state's cell is kept in the runner's cell table, so a `Shared` used on another runner or after `into_inner` traps before any read. Channels to come | none |
| `net`, `fs` | capability traits returning plans | none |
| `http`, `httpd` | Kursal HTTP/1.1 parser, server | none after the parser lands |

No facade depending on everything (it would force libuv on everyone). A facade per
backend (`kable_uv`, `kable_sim`) re-exporting the common pieces is fine.
`scope` is merged into `runtime` (one fewer edge).

## 10. Status and next steps

Done (kursal scratchpad, not Kable code): D2 spike. Two stackful tasks over the
unchanged `context.c`, runner token passed by value through the switch, task state in
`Arena!['k]`, brand hidden in `Runner!`, valgrind clean, thread-smuggling traps,
parking inside a user `update` closure is rejected by the compiler.

Next spike (both models over one domain): a fake backend appending Completions; a
stackless driver running a plan (timer leaf plus select); a fiber that `run`s the same
plan; a scope with two jobs, one per model, collected by brand and linearity; a job's
end delivered as a Completion.

Then port, each step deleting C or unsafe: completion queue and ids, domain and
Runner!, scopes, event counts as atomics, Kursal HTTP parser.

## 10b. Ported (branch runtime-port)

`runtime`, `fiber` and `sim` exist in Kable. Tasks are erased records (`step`, `park`,
`drop`), so the runtime knows no model: a plan task is polled, a fiber task is resumed by the
`fiber` package, which keeps its hand-off slot and home thread in the runner's `ext`. A
stackless-only program links no `context.c` (checked by the integration test). Timers are a
backend op for now (the runtime-side heap is deferred).

## 11. Answers from the two-model spike

Checked by rebuilding it here (output as reported, valgrind clean). Package: kursal
scratchpad `kable-two-model` (674 lines, 42 containing `unsafe`).

1. A service adds a leaf without touching the driver: yes. `Sleep!` and `JobDone!` are
   written only against the runner's op calls; `run`, `loop_step`, `plan_step` are generic
   over `Plan[P -> Out]`. One trait with one instance per shape is enough. A new op kind
   needs a new `submit_*` on the backend contract, not a driver change.
2. Combinators do not thread the core. Plans hold plain op ids (generational index), never
   `Ref[_, 'k]`: the domain proves access to the op table, the id only names a row. Rule:
   every handle outside the runtime is Copy, unbranded, validated by lookup. Brand
   open/repack (about 6 lines per accessor) lives only in `Runner!`'s methods.
3. A function pointer type can take a lend (`unsafe fn(*u8, &mut _: Runner!) -> bool`), which
   is how the loop polls a type-erased plan job. `&mut rt as *Runner!` is rejected by design.

Simplified in the spike, to do for real: per-op waiters instead of wake-all; generations
on op ids; a timer heap; a node graph with parent propagation instead of polling from the
root; free a fiber's stack when its job is collected.

## 12. Open questions

1. Migration: keep the current `async` crate as the plan-plus-fiber union until the split
   lands, then split with no behaviour change (kursal: fine).
2. How does the existing `Plan` trait (`task::driver`, with `Scope!` as its driver
   context) map onto the spike's `Plan[Task -> Output]` with `stage/ready/cancel/collect`?
   Port by renaming, or does `Kable`'s current Scope-owned timers/operations become ops?
