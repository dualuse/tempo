# Benchmarks

The JMH benchmarks live in `src/jmh/java/io/github/dualuse/tempo/TempoBenchmark.java`.
CI runs the cost gate, `./gradlew jmhGate` (`CostGate.java`), on JDK 11, 17 and 21. It runs the
gated benchmarks once with `-prof gc` and checks two things:

- **Allocation** per operation (`gc.alloc.rate.norm`), which is deterministic.
- **Time**, only for the cost promises, and only as a ratio to `baselineNanoTime` (one
  `System.nanoTime()`) measured in the same run; and for blocks called many times, as the ratio
  of the time per call at 500 calls per trace to the time at 100. Absolute times differ from machine to
  machine; the ratio much less. Each time is the median of the measurement iterations, so one
  slow iteration on a busy machine does not decide the gate.

Other times are a local check before a release; they are recorded here with the machine they
were taken on.

```
./gradlew jmhGate                                         # the cost gate, about four minutes
./gradlew jmh -Pjmh.args="TempoBenchmark -f 1 -prof gc"   # everything, with times
```

## The four cost promises

From one `./gradlew jmhGate` run on the machine below, 2026-11-21, `baselineNanoTime` 10.1 ns:

| Promise | Benchmarks | Measured | Gate |
|---|---|---|---|
| 1. 0 B per recorded span, steady state | `span`, `spanStatic`, `spanNotInlined`, `run`, `phase`, `done`, `setLong` | 0.0000 to 0.0003 B/op | 0.01 B/op |
| 2. One object per task, plus a one-time lane setup of at most 256 B for each trace and worker thread (248 B measured), gated like `traceLifecycle` | `task`, `supplierInline` | 48.0001, 48.0004 B/op | 48.01 B/op: a `Task` or `SupplierTask` |
| | `taskInline`, `callableInline`, `taskFolded` | 56.0004 to 56.0005 B/op | 56.01 B/op: a `RunnableTask` or `CallableTask`, also its future |
| | `executorSubmit`, `executorCall`, `executorCallableTask` (through `Tempo.executor`) | 56.0004, 56.0005 B/op | 56.01 B/op: the task, which is the future returned |
| | `across` (a `Task` begun on another thread), per op of either side | 24.0021 B/op, setup 631 B per trace | 24.01 B/op, setup 1,024 B |
| 3. A span past the budget, through the static API, allocates nothing and costs at most 6.4 clock reads | `spanFolded` | 0.0002 B/op; 32.4 ns = 3.22 x `baselineNanoTime` | 0.01 B/op; 6.4 x |
| 4. A recorded static span costs at most 6.4 clock reads | `spanStatic` | 36.6 ns = 3.64 x `baselineNanoTime` | 6.4 x |

## Self-contained blocks

A trace started inside another one is a self-contained block (README, "Self-contained blocks").
The four promises hold with a block open, and the gate checks the block paths in a group of
their own (the same run):

| Path | Benchmark | Measured | Gate |
|---|---|---|---|
| A recorded span inside an open block, static API | `spanInBlock` | 0.0002 B/op (512 B per trace: the trace and its block); 36.4 ns = 3.61 x | 0.01 B/op; time reported |
| A drawn task run inline in an open block | `taskInBlock` | 56.0005 B/op | 56.01 B/op: the one `RunnableTask` |
| A nested trace, opened and closed | `nestedTrace` | 112.0003 B/op | 112.01 B/op: the one `Trace` |
| A block called 100 and 500 times per trace, each call with a drawn task | `blockCallWithTask` | 168.0009 B/op; 130.6 ns at 500 calls = 1.01 x 128.9 ns at 100 | 168.01 B/op: the `Trace` and the task; 1.5 x |
| The same, each call with an `add` | `addInBlock` | 112.0005 B/op | 112.01 B/op: the `Trace` |
| The same, each call reading its block's total when it ends | `blockTotal` | 512 B/op; 141.1 ns at 500 calls = 0.98 x 144.1 ns at 100 | 1.5 x; bytes reported |

A block is its `Trace`: the block's span handle and its scope (sub-budget, strictness, CPU
setting, lane-less totals and output settings) in one object of 112 B. The lane
carries the innermost open block and switches it where a block opens or a task of another block
begins; without blocks nothing switches, so a span in a block costs what one outside does
(`spanInBlock` beside `spanStatic`). The first block on a thread sets up two small arrays of its
lane's kit (the scopes from before each switch), which the thread's later lanes reuse. A task
carries its nested Trace Block in one field, so tasks stay 48 and 56 B.

What only a nested Trace Block's totals read (its spans and tasks cut off, and its `add`s) is an
event on its lane, in the lane's pooled event chunks, attached to the row of the nested Trace
Block it counts in, so a nested Trace Block called many times allocates nothing for it. The
`blockCallWithTask` and `addInBlock` calls allocate nothing besides their `Trace` and task; the
gate holds them to it at 100 and 500 calls per trace, and their time to at most 1.5 times the
100-call figure at 500 calls. A lane writes such an event while it holds fewer events of any kind
(attributes, labels and CPU readings included) than four per row and 4,096 besides, and fewer than
three quarters of its event cap, which stay for the events that draw tasks and CPU. Past that an
occurrence goes to lane-less totals, which a scope allocates once (about 470 B) and threads update
with atomics, so all totals stay exact; a nested Trace Block called so often that its lane runs out
of that room allocates them with each call. So does an `add` to a nested Trace Block from a task of a
nested Trace Block inside it on another thread, whose lane never entered the outer one.

A block's `total` reads the block, not the trace: its rows and events on its own
lane from its start to its end, and the lanes its tasks ran on, with one bit per row read
(`blockTotal`: 512 B per call with the read, the `Trace` included, at any count). Read after
each of 1,000 and 4,000 calls of a block of three spans, it took 0.7 and 0.6 µs per call,
against 6.6 and 24.4 µs when it read every lane of the trace.

Promise 1 holds because a recorded span takes its handle from its thread's pool, which a
released trace refills. A handle allocated per span, in one trace or in every trace, would grow
with the cycle length and show in the per-op figure (see below).

Promise 2: sizes are for a 64-bit JVM with compressed oops. A task carries its lane, name,
submit time, state, queue wait and its scope, 48 B; a supplier task adds its body within the same 48 B. A
runnable or callable task also holds its body, its outcome and the thread that runs it, as a
`FutureTask` does, 56 B. Running a task allocates nothing, drawn or cut off, on the submitting
thread or on another one. The `across` groups run the task on a thread of their own,
as a pool thread would; a group op is one of either side, so the gate is half the task's size.
That thread sets up its lane of each trace once, at its first task of the trace: the lane
object and a weak reference to it for the thread's slot (248 B). Its arrays come from the
thread's lanes of earlier traces, which hand them back when their trace is released. The gate
solves this per-trace setup out of the per-task figure, from two cycle lengths, and holds the
setup of both threads (the submitter's trace and the worker's lane) to 1,024 B per trace.

Promise 3: a span past the budget is timed like any other, so it costs its two clock reads and an
event for the totals of its name on its lane, in the lane's pooled event chunks: no row, no
allocation. Past the lane's room for such events (see above) it updates the trace's lane-less
totals instead, which exist after the first such span. `spanFolded` measures it through the static API in a trace whose budget is spent;
`folded` does the same through a span handle (allocation gated, time reported below).

Promise 4: `span` (through a span handle) is reported beside `spanStatic`; the `ThreadLocal`
read of the static form is within the noise.

## Allocation gate

`gc.alloc.rate.norm` per operation, from the `./gradlew jmhGate` run above. The
cycling benchmarks start a new trace every `cycle` operations; the gate solves the
per-operation bytes from two cycle lengths and reports the per-trace setup apart. A trace's
setup is its `Trace`, its context and its root lane; the lane's arrays come from the thread's
lanes of earlier traces.

| Benchmark | Measured | Gate |
|---|---|---|
| `span`, `spanStatic`, `spanNotInlined`, `run` | 0.0002 to 0.0003 B/op (400 B per trace) | 0.01 B/op |
| `spanFolded` | 0.0002 B/op | 0.01 B/op |
| `phase` | 0.0002 B/op (400 B per trace) | 0.01 B/op |
| `done` | 0.0001 B/op (400 B per trace) | 0.01 B/op |
| `setLong` | 0.0000 B/op (400 B per trace) | 0.01 B/op |
| `folded` | 0.0002 B/op | 0.01 B/op |
| `add` | 0.0000 B/op | 0.01 B/op |
| `task` | 48.0001 B/op (400 B per trace) | 48.01 B/op: the one `Task` |
| `supplierInline` | 48.0004 B/op (400 B per trace) | 48.01 B/op: the one `SupplierTask` |
| `taskInline` | 56.0005 B/op (400 B per trace) | 56.01 B/op: the one `RunnableTask` |
| `callableInline` | 56.0005 B/op (400 B per trace) | 56.01 B/op: the one `CallableTask` |
| `taskFolded` | 56.0004 B/op | 56.01 B/op |
| `executorSubmit` | 56.0004 B/op (400 B per trace) | 56.01 B/op |
| `executorCall` | 56.0005 B/op (400 B per trace) | 56.01 B/op |
| `executorCallableTask` | 56.0005 B/op (400 B per trace) | 56.01 B/op: the `CallableTask` itself |
| `across` | 24.0021 B/op (631 B per trace, both threads) | 24.01 B/op; 1,024 B per trace |
| `traceLifecycle` | 400 B per trace (the root `Trace` holds the trace's scope, the context its block counts) | 1,024 B |
| `spanInBlock` | 0.0002 B/op (512 B per trace) | 0.01 B/op |
| `nestedTrace` | 112.0003 B/op (400 B per trace) | 112.01 B/op: the one `Trace` |
| `taskInBlock` | 56.0005 B/op (512 B per trace) | 56.01 B/op: the one `RunnableTask` |
| `blockCallWithTask` | 168.0009 B/op (400 B per trace) | 168.01 B/op: the `Trace` and the `RunnableTask` |
| `addInBlock` | 112.0005 B/op (400 B per trace) | 112.01 B/op: the `Trace` |
| `blockTotal` | 512.0010 B/op (400 B per trace) | reported |
| `snapshotToHeader` (300 spans) | 5,312 B per render | 6,144 B |
| `toHeader` (300 spans) | 22,688 B per render | 24,576 B |
| `snapshotToHeaderLadder` (300 spans, 1,000 bytes) | 57,745 B per render | reported |

The 300-span render writes a value of about 3,440 characters (its times vary by run). The encoder alone
(`snapshotToHeader`) allocates the output `String` (about 3.5 KB) and about 1.8 KB of
tables sized to the trace's own names and threads, plus walk state; its builder is reused
per thread. `toHeader` also takes the snapshot, which copies the trace's rows, events and
aggregates (about 17 KB here), so it is above "one output String". Rendering straight from
the live lanes would avoid that copy, at the cost of a second walker that repeats the
snapshot's consistency handling, including its race with `release()`.

This is an accepted deviation (2026-11-14): a render happens once per request, not per span,
and its ceiling is the 24,576 B gate above. The recording path stays at 0 B per span.

A value over its limit goes down the ladder of FORMAT.md §7.1, which reads the whole value
back into per-record arrays (about 40 KB for 300 records) and re-encodes after every step
into the same builder. It is not gated: only a value over its limit pays.

## Times

Apple M3 Max, macOS, Amazon Corretto 24.0.2, JMH 1.37, one fork, 3 × 1 s warm-up,
5 × 1 s measurement, `cycle=1000`, 2026-11-19. The rows `baselineNanoTime`, `span`,
`spanStatic`, `phase`, `done`, `setLong`, `executorCall`, `executorCallableTask`, `across` and
`traceLifecycle` are from a later run of the same day, after the review fixes; `spanFolded` and
`folded` from a run on 2026-11-21. The ratios in the promise table above come from the
`./gradlew jmhGate` run of 2026-11-21.

| Benchmark | ns/op | Note |
|---|---|---|
| `baselineNanoTime` | 9.8 ± 0.8 | one `System.nanoTime()` |
| `span` | 36.4 ± 1.6 | open + close through a span handle, two clock reads |
| `spanStatic` | 37.4 ± 2.6 | `Tempo.span(name).close()`: the same, parent found through the `ThreadLocal` |
| `spanNotInlined` | 36.4 ± 3.3 | `span` with the open call kept out of line |
| `run` | 36.4 ± 5.6 | `Tempo.run(name, body)` around an empty body |
| `spanFolded` | 29.3 ± 0.4 | `Tempo.span(name).close()` past the budget: two clock reads and a totals update in the lane |
| `folded` | 28.3 ± 0.9 | the same through a span handle |
| `phase` | 23.1 ± 1.2 | one boundary: the open phase ends and the next starts at one clock read |
| `done` | 17.5 ± 0.3 | a phase named after the fact, from the last boundary to now |
| `setLong` | 3.9 ± 0.3 | a long attribute |
| `add` | 3.7 ± 0.1 | `s.add(name, nanos)`: a duration into the totals |
| `task` | 22.1 ± 1.7 | submit side of a drawn task: its record and the one `Task` |
| `taskInline` | 67.7 ± 19.7 | a drawn `RunnableTask` run on the submitting thread: submit, begin, close |
| `callableInline` | 68.1 ± 3.7 | the same for a `CallableTask` |
| `supplierInline` | 66.2 ± 7.2 | the same for a `SupplierTask` |
| `taskFolded` | 65.5 ± 15.0 | the same past the budget: no row, the task cut off |
| `executorSubmit` | 68.9 ± 4.7 | `submit(Runnable)` to `Tempo.executor` over a pool that runs it at once |
| `executorCall` | 71.6 ± 3.2 | `submit(Callable)` to the same |
| `executorCallableTask` | 69.9 ± 7.1 | `submit` of a `Tempo.callable` task to the same: the task itself goes to the pool |
| `across` | 156 ± 40 | a drawn task submitted on one thread and begun and closed on another, through a ring; per op of either side |
| `cpuTime` | 474 ± 47 | one read of the thread's CPU time, as taken at lane roots and by `Span.cpu()` |
| `traceLifecycle` | 99 ± 7 | start, close, release; the root starts as `trace` is entered, so its time includes this setup |
| `snapshotToHeader` | 14,829 ± 1,761 | encoder alone, 300 spans |
| `snapshotToHeaderLadder` | 47,118 ± 894 | the same under 1,000 bytes: the value read back, the largest group (the root's 30 children) folded, re-encoded |
| `toHeader` | 16,691 ± 1,055 | snapshot and encoder, 300 spans |

The load average of the machine was high during these runs (other builds ran beside them), so
the errors are wider than on an idle machine; the gated ratios use medians for that reason.
