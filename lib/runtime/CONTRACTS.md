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
| `Runner::add_task(task)` | `task.boxed` is what `task.step`, `task.park` and `task.drop` expect |
| `Runner::put_task(i, task)` | as `add_task`; `i` is an existing task |
| `Runner::set_current(c)` | only the loop calls it, around one `step`, restoring the previous value |
| `Runner::finish_task(i)` | only the loop calls it, once a `step` has reported the task ended (it is idempotent) |
| `Runner::complete(id)` | `id` is an op from `new_flight` that has not been completed or released: the runtime ends a job op at `finish_task`; `sync` ends a waiter's op once, at `unlock` |
| `Runner::set_ext(p, f)` | one task model owns `ext`: it reads `p` only as its own type, `f` frees `p`, and the slot is empty (checked) |
| `Scope::install(ticket, boxed, step, park, drop)` | `ticket` came from `reserve` on this runner and is used once; `boxed` is what `step`, `park` and `drop` expect; `drop` frees `boxed` once the task has finished |
| `leave(out, value)` | `out` is the `JobResult` of the ticket the calling task was installed with, and is written once |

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

`Backend::cancel` is synchronous: when it returns, the backend no longer reads or writes the
op's pointers. A completion recorded before the cancel may still be polled; the runtime drops it
because the op is already done. A backend that cannot cancel (a write already in the kernel)
must copy what it reads at `submit`, as `uvio` does for writes. Backend handles are serial numbers,
never pointers, so a stale handle finds nothing.

## Task controls

Every task (and the runner's own stack) has a `Ctl`: a request to stop, a shield count and a
deadline. `run` cuts a wait short by cancelling the plan once the task is asked to stop and is not
shielded, or its deadline has passed; leaves then read as cancelled (status -1) and `collect`
returns them. `within` can only tighten a bound; `shielded` holds a stop request off for its body
only (the task still reads as cancelled afterwards). `Job::cancel` and `JobDone` (waiting for a task
that is stopped asks that task to stop too) are safe: cancelling frees nothing. A detached task
(`fiber::spawn_detached`) has no job; the runtime frees its stack and result when it finishes, and
`wait` / `drain` wait for it.
