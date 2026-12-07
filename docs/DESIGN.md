# Kable whiteboard: async in Kursal as a set of libraries

Status: proposal, nothing here is built. Replaces the "one runtime" framing.

## 1. Goal

Kable is not one runtime. It is a set of small libraries that together let async
work happen in Kursal, in Kursal's own style (capabilities, domains, linear
receipts, no hidden global state). A program picks a *suspension model* and a
*backend*; the rest (net, fs, time, http) is written once.

Anything that proves generally useful moves into `std` (candidates in section 8).

## 2. The one idea everything shares

A completion-based event source and a one-shot wake-up.

```
   op (plain value)  --submit-->  Backend  --complete-->  Completion { id, status, len }
                                                              |
                                              wakes whoever waits on `id`
```

- Operations (timer, read, write, accept, connect, file read, post) are plain
  Copy values. `submit` returns an `OpId` (index + generation).
- A backend only ever *appends* Completion records. No callback reaches user or
  runtime state, so there is no re-entry.
- Cancel is by `OpId`; a completion for a stale id is dropped. This is the one
  rule that makes deferral safe.
- Runtime state lives in one domain `'k`; the loop holds `Exclusive!['k]`.
  Handles are Copy `Ref[_, 'k]` / arena indices. The token is passed, never shared.

## 3. Layers

```
  apps        httpd, clients, tools
  ----------------------------------------------------------------
  services    net  fs  time  signal  sync(lock, channel)      <- written once,
              (capability traits: Net, Files, Clock, ...)        over `Ops`
  ----------------------------------------------------------------
  suspension  [ stackless: plan ]      [ stackful: fiber ]    <- user chooses
              both implement `Suspend['k]`: park on an OpId, be woken with a value
  ----------------------------------------------------------------
  scope       branded structured concurrency  Scope!['s], Job!['s, T]
              (shared by both models; the spawn primitive is the model's)
  ----------------------------------------------------------------
  backend     ops + completion queue:  uv | sim | (io_uring/epoll later)
              one thread-safe call: post
```

## 4. Two suspension models, one contract

`Suspend['k]` is the narrow waist: "register interest in OpId, give up control,
resume with its Completion". Services only use it, so they work in both.

Stackless (`plan`): a task is a linear state machine (`Plan[Task, Ctx -> Out]`).
Combinators (select, join, zip, within, map) are values. Zero extra stacks,
fully static, good for many small ops and for embedding in another loop.

Stackful (`fiber`): a task is straight-line code on its own stack (ucontext, a
64-line C shim, the only native part). `park` switches out, resume switches in.
Good for deep call chains and for code that cannot be restructured as plans.
Soundness rules (from kursal): only values cross a park (no lend live), every
fiber runs to completion with cancellation observed as a value, a fiber is
resumed only on its creating thread, guard pages, `-fstack-clash-protection`.
The runner is lend-only in user code, so closures cannot carry it to another
thread: confinement is static, no Send trait.

Interop: a fiber can `run(plan)` (park until the plan finishes); a plan can
wrap a fiber as one step (`fiber_step`). Mixing is explicit, never implicit.

## 5. Capabilities are the user-facing API

`Net`, `Files`, `Clock` are traits over operations, independent of both the
suspension model and the backend. Each service exposes:
- an *op builder* (the plain value), and
- two thin adapters: `as_plan(op)` and `await_in_fiber(op)`.
So `socket.next_within(d)` is one definition, usable as a plan or as a call.

## 6. Structured concurrency from brands

`runner.scope(|&mut runner, &mut s: Scope!['s]| ..)`; `s.spawn(..) -> Job!['s, T]`
carries a node of `'s` split off the scope root; `job.collect` returns it; the
scope ends by discharging its `Split!` receipts. A child outliving its scope is a
type error. `spawn_detached` is the explicit, runner-owned escape.
Cancellation, deadlines and shielding are runtime state read as values.

## 7. Backends

- `sim`: deterministic virtual clock and network, same ops, used for tests.
- `uv`: thin C shim, marshalling only; one `CONTRACTS.md` line per extern.
- later: epoll/io_uring in Kursal (completion queue is already their shape).
Cross-thread: only `post`. Refcounts for foreign-thread handles use atomics (or
std Arc once it exists).

## 8. Candidates for std

- safe atomic counter / Arc (foreign-thread handles)
- `Arena!['k]` / `Ref` ergonomics for linked queues
- a completion ring type if it proves general
- NOT: coroutines, a `Slot` cell (domains are the cell)

## 9. Packages (proposed split)

| package | contents | depends on |
|---|---|---|
| `kable-ops` | Op, OpId, Completion, `Backend` trait | std |
| `kable-sim`, `kable-uv` | backends | ops |
| `kable-scope` | branded scopes, cancellation, deadlines | ops |
| `kable-plan` | stackless Plan driver and combinators | scope |
| `kable-fiber` | stackful runner over context shim | scope |
| `kable-sync` | lock, channel (both models) | plan/fiber via `Suspend` |
| `kable-net`, `kable-fs` | capability traits + adapters | ops |
| `kable-http`, `kable-httpd` | parser (Kursal), server | net |

## 10. Open questions

1. Is `Suspend['k]` expressible as a Kursal premise without making every
   service generic over the model, or do services take the model as a parameter?
2. Does a branded scope compose across plan and fiber (a fiber spawning plans)?
3. Where do timers live: backend op, or a runtime-side wheel over one backend timer?
4. Does `sim` need its own suspension model hooks for deterministic scheduling?
5. Migration: keep the current `async` crate as the fiber+plan union until the
   split lands, then split without behaviour change?
