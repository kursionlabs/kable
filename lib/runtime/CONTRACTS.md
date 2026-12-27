# runtime contracts

The runtime's safe surface is what a program needs: `with_runner`, `run`, `open_scope`,
`Scope::spawn_plan`, `Scope::collect`, `Scope::close`, `Runner::now`, the plan constructors
(`sleep`, `select`, `job_done`), `Runner::submit_timer`, `Runner::cancel`/`release` (which need
the owning `Flight!`), and the observers (`op_done`, `op_status`, `watch`). Every type whose
fields carry an invariant is restricted (see kursal `lib/std/CONTRACTS.md` section 4); only
`Op`, `Completion` and `Turn` are exposed, because they are plain data a backend builds.

The kernel is `unsafe fn`. A task model (the `fiber` package) and a service that submits
buffers are its callers. One row per function.

| Function | Caller obligation |
|---|---|
| `Runner::submit(op)` | every pointer in `op` stays valid and unaliased until the op's completion has been taken or its cancel acknowledged; a service owns its buffers until `collect` |
| `Runner::reserve_task()` | none: it takes a slot that counts as finished until `start_task` fills it |
| `Runner::start_task(i, task)` | `i` is the slot `reserve_task` gave, used once; `task.boxed` is what `task.step`, `task.park` and `task.drop` expect |
| `Runner::free_task(i)` | the task in slot `i` has finished, owns nothing any more, and is not collected again |
| `Runner::put_task(i, task)` | as `start_task`; `i` is an existing task |
| `Runner::end_task()` | only `finish_task` calls it, once per task |
| `Runner::set_current(c)` | only the loop calls it, around one `step`, restoring the previous value |
| `Runner::finish_task(i)` | only the loop calls it, once a `step` has reported the task ended (it is idempotent) |
| `Runner::complete(id)` | `id` is an op from `new_flight` that has not been completed or released: the runtime ends a job op at `finish_task`; `sync` ends a waiter's op once, at `unlock` |
| `Runner::set_ext(p, f)` | one task model owns `ext`: it reads `p` only as its own type, `f` frees `p`, and the slot is empty (checked) |
| `Scope::install(ticket, boxed, step, park, drop)` | `ticket` came from `reserve` on this runner (checked: its serial must be the runner's) and is used once; `boxed` is what `step`, `park` and `drop` expect; `drop` frees `boxed` once the task has finished |
| `leave(out, value)` | `out` is the `JobResult` of the ticket the calling task was installed with, and is written once |

Names and the runner that owns them. Ops, tasks and cells are named by a slot and a generation, so a
name that outlives its object reads as stale and is refused, never reaches a successor. A name from
another runner is refused too: a `Job!`, `JobDone!` and `Ticket!` carry their runner's serial (checked
in `collect`, `cancel`, `stage` and `install`), and a `CellRef` is checked against the runner's serial
before its pointer is read. A plan is woken through a `Waiter` that only the runtime mints.

Task callbacks (installed by a model):

| Callback | Obligation on the runtime that calls it | Obligation on the model that wrote it |
|---|---|---|
| `step(boxed, rt)` | `boxed` is the value installed with it; `current` is the task's index | runs until the task waits or ends; true once it has ended |
| `park(boxed, rt)` | called only from inside a running `step` of that task | waits for a wake-up, then returns with the runner the caller lent |
| `drop(boxed)` | the task has finished and is collected, once | frees what `boxed` holds |

Invariants the safe API relies on: an op id is its slot index plus a generation, and a stale id
reads as done; a `Flight!` is the only way to cancel or release an op; a `Job!` owns its job's
`Flight!`, so a job cannot be collected twice; a task's stack is freed only after it has finished.

## Backend contract (what a service relies on)

`Backend` is a safe trait, so a backend's own code is trusted with the pointers in `Op`: dereferencing
`Op.buffer` is the step that carries the obligation. `Runner::submit` is the unsafe call that promises
those pointers stay valid and unaliased until the completion is taken or the cancel returns, and
`Backend::cancel` must not touch them once it has returned.

`Backend::cancel` is synchronous: when it returns, the backend no longer reads or writes the
op's pointers. A completion recorded before the cancel may still be polled; the runtime drops it
because the op is already done. A backend that cannot cancel (a write already in the kernel)
must copy what it reads at `submit`, as `uvio` does for writes. Backend handles are serial numbers,
never pointers, so a stale handle finds nothing.

## Task controls

Every task (and the runner's own stack) has a `Ctl`: a request to stop, a shield count and a
deadline. `run` cuts a wait short by cancelling the plan once the task is asked to stop and is not
shielded, or its deadline has passed; leaves then read as `Cancelled` (status -125, `Outcome::Cancelled`) and `collect`
returns them. `within` can only tighten a bound; `shielded` holds a stop request off for its body
only (the task still reads as cancelled afterwards). `Job::cancel` and `JobDone` (waiting for a task
that is stopped asks that task to stop too) are safe: cancelling frees nothing. A detached task
(`fiber::spawn_detached`) has no job; the runtime frees its stack and result when it finishes, and
`run_until_idle` / `drain` wait for it.

## The plan lifecycle

Cancellation requests a stop; readiness permits collection. A cancelled plan may still need polls or
events before it can return its resources, and that holds for every child of a combinator, including
the loser of a race.

| Method | Driver obligation | Implementor obligation |
|---|---|---|
| `stage` | once, on a fresh plan | start work and take responsibility for its resources |
| `ready` | on an active or stopping plan | may advance a state machine; true only when `collect` can finish without waiting |
| `watch` | after a false `ready`, for a task that will suspend | arrange a wake for progress; registering the same waiter again works |
| `cancel` | once for each unfinished plan | begin stopping; keep completed results and resources; cleanup may need more polls |
| `collect` | once, after `ready` was true | return the output and relinquish owned ops, without parking or stepping the loop |

Once `ready` has returned true the outcome is fixed until `collect`: a plan that observes shared state
(`JobDone!` records the job's status when it first sees it finished) must not read it again later. An
operation that finishes while a plan advances, by failing as it is submitted or by a cancel, gives no
backend event, so the runner's own stack counts finished ops and advances again before it waits.

After `cancel` the driver polls again before sleeping. After `ready` returns true that is latched and
the only call left is `collect`. `Backend::cancel` stays synchronous on the op's buffers; the plan's
own protocol may still need to reclaim a buffer or close a resource afterwards.

One private `Driver!` advances a plan for `run` (on the runner's stack or in a fiber) and for spawned
plan tasks, so they cancel on a stop request and on a deadline the same way, honour shields the same
way, and each hold at most one deadline timer, retired on every exit. They differ only in how they
wait: the runner steps the loop, a fiber parks, a spawned plan returns to the scheduler.

`both` polls each child independently and watches and cancels only unfinished ones. `select` records
its winner as soon as a child is ready (the left one on a tie), asks the other to stop once, and is
ready only when both can be collected, so its result can arrive later than the winning event: a
deadline starts cancellation, it does not promise cleanup is already done. `Winner` is the order in
which the children were seen ready and says nothing about success. `drain(grace)` arms a timer for the
grace period, so it ends then even when every task is asleep for much longer; shielded cleanup still
runs to its end.

## Fibers (the `fiber` package)

A fiber runs on its own stack of 256 KiB by default (`spawn_sized` for more), with a 64 KiB guard
below it that faults on overflow. A single frame larger than the guard can step over it, so code with
big locals gets a bigger stack and keeps frames small. Neither compiler passes
`-fstack-clash-protection` yet, which would close that gap.
