# Benchmarks

The JMH benchmarks live in `src/jmh/java/io/github/dualuse/tempo/TempoBenchmark.java`.
CI runs the cost gate, `./gradlew jmhGate` (`CostGate.java`), on JDK 11, 17 and 21. It runs the
gated benchmarks once with `-prof gc` and checks two things:

- **Allocation** per operation (`gc.alloc.rate.norm`), which is deterministic.
- **Time**, only for the cost promises, and only as a ratio to `baselineNanoTime` (one
  `System.nanoTime()`) measured in the same run; for nested Trace Blocks called many times, as the ratio
  of the time per call at 500 calls per trace to the time at 100; and for the render of a large trace, as
  the ratio of its time at 100,000 rows to its time at 10,000. Absolute times differ from machine to
  machine; the ratio much less. Each time is the median of the measurement iterations, so one
  slow iteration on a busy machine does not decide the gate.

Other times are a local check before a release; they are recorded here with the machine they
were taken on.

```
./gradlew jmhGate                                         # the cost gate, about four minutes
./gradlew jmh -Pjmh.args="TempoBenchmark -f 1 -prof gc"   # everything, with times
```

## The four cost promises

From one `./gradlew jmhGate` run on an Apple M2 Ultra (macOS, Amazon Corretto 21.0.3), 2026-12-01,
`baselineNanoTime` 9.6 ns:

| Promise | Benchmarks | Measured | Gate |
|---|---|---|---|
| 1. 0 B per recorded span, steady state | `span`, `spanStatic`, `spanNotInlined`, `run`, `phase`, `done`, `setLong`, `spanLarge` | 0.0000 to 0.0003 B/op | 0.01 B/op |
| 2. One object per task, plus a one-time lane setup of at most 256 B for each trace and worker thread (248 B measured), gated like `traceLifecycle` | `task`, `supplierInline` | 48.0001, 48.0004 B/op | 48.01 B/op: a `Task` or `SupplierTask` |
| | `taskInline`, `callableInline`, `taskCutOff` | 56.0005 to 56.0006 B/op | 56.01 B/op: a `RunnableTask` or `CallableTask`, also its future |
| | `executorSubmit`, `executorCall`, `executorCallableTask` (through `Tempo.executor`) | 56.0006 B/op | 56.01 B/op: the task, which is the future returned |
| | `across` (a `Task` begun on another thread), per op of either side | 24.0003 B/op, setup 602 B per trace | 24.01 B/op, setup 1,024 B |
| 3. A span past the limit, through the static API, allocates nothing and costs at most 6.4 clock reads | `spanCutOff` | 0.0002 B/op; 34.7 ns = 3.60 x `baselineNanoTime` | 0.01 B/op; 6.4 x |
| 4. A recorded static span costs at most 6.4 clock reads | `spanStatic` | 38.4 ns = 4.00 x `baselineNanoTime` | 6.4 x |

The same gate on JDK 11 (Amazon Corretto 11.0.19, same machine and day) measured `spanCutOff` at 28.7 ns
= 2.70 x and `spanStatic` at 38.9 ns = 3.66 x `baselineNanoTime` (10.6 ns), every per-op allocation
the same to 0.001 B and the per-row figures of the large traces the same; `toHeader` took 22,512 B per
render (8 B more) and the `across` setup 600 B per trace (2 B less).

## Nested Trace Blocks

A trace started while another trace is open on the thread is a nested Trace Block (README,
"Self-contained blocks"). The four promises hold with one open, and the gate checks the paths of
nested Trace Blocks in a group of their own (the same run):

| Path | Benchmark | Measured | Gate |
|---|---|---|---|
| A recorded span inside an open nested Trace Block, static API | `spanInBlock` | 0.0003 B/op (488 B per trace: the trace and its nested Trace Block); 36.9 ns = 3.84 x | 0.01 B/op; time reported |
| A drawn task run inline in an open nested Trace Block | `taskInBlock` | 56.0006 B/op | 56.01 B/op: the one `RunnableTask` |
| A nested Trace Block, opened and closed | `nestedTrace` | 104.0003 B/op | 104.01 B/op: the one `Trace` |
| A nested Trace Block called 100 and 500 times per trace, each call with a drawn task | `blockCallWithTask` | 160.0009 B/op; 136.0 ns at 500 calls = 1.02 x 133.2 ns at 100 | 160.01 B/op: the `Trace` and the task; 1.5 x |
| The same, each call with an `add` | `addInBlock` | 104.0004 B/op | 104.01 B/op: the `Trace` |
| The same, each call reading its nested Trace Block's total when it ends | `blockTotal` | 440 B/op; 126.9 ns at 500 calls = 1.00 x 127.0 ns at 100 | 1.5 x; bytes reported |

A nested Trace Block is its `Trace`: its span handle and its scope (strictness, CPU setting,
lane-less totals and output settings) in one object of 104 B. The lane carries the innermost open
nested Trace Block and switches it where one opens or a task of another one begins; without nested
Trace Blocks nothing switches, so a span in a nested Trace Block costs what one outside does
(`spanInBlock` beside `spanStatic`). The first nested Trace Block on a thread sets up two small
arrays of its lane's kit (the scopes from before each switch), which the thread's later lanes reuse.
A task carries its nested Trace Block in one field, so tasks stay 48 and 56 B.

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

A nested Trace Block's `total` reads the nested Trace Block, not the trace: its rows and events on
its own lane from its start to its end, and the lanes its tasks ran on, with one bit per row read
(`blockTotal`: 440 B per call with the read, the `Trace` included, at any count). Read after each of
1,000 and 4,000 calls of a nested Trace Block of three spans, it took 0.7 and 0.6 µs per call,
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

Promise 3: a span past the limit is timed like any other, so it costs its two clock reads and an
event for the totals of its name on its lane, in the lane's pooled event chunks: no row, no
allocation. Past the lane's room for such events (see above) it updates the trace's lane-less
totals instead, which exist after the first such span. `spanCutOff` measures it through the static API
in a trace with a limit of 0; `cutOff` does the same through a span handle (allocation gated, time
reported below), and `taskCutOff` runs a task cut off on the submitting thread (its one object).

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
| `span`, `spanStatic`, `spanNotInlined`, `run` | 0.0002 to 0.0003 B/op (384 B per trace) | 0.01 B/op |
| `spanLarge` (traces of 10,000 and 100,000 spans) | 0.0003 B/op (384 B per trace) | 0.01 B/op |
| `spanCutOff` | 0.0002 B/op | 0.01 B/op |
| `phase` | 0.0002 B/op (384 B per trace) | 0.01 B/op |
| `done` | 0.0001 B/op (384 B per trace) | 0.01 B/op |
| `setLong` | 0.0000 B/op (384 B per trace) | 0.01 B/op |
| `cutOff` | 0.0002 B/op | 0.01 B/op |
| `add` | 0.0001 B/op | 0.01 B/op |
| `task` | 48.0001 B/op (384 B per trace) | 48.01 B/op: the one `Task` |
| `supplierInline` | 48.0004 B/op (384 B per trace) | 48.01 B/op: the one `SupplierTask` |
| `taskInline` | 56.0006 B/op (384 B per trace) | 56.01 B/op: the one `RunnableTask` |
| `callableInline` | 56.0006 B/op (384 B per trace) | 56.01 B/op: the one `CallableTask` |
| `taskCutOff` | 56.0005 B/op | 56.01 B/op |
| `executorSubmit` | 56.0006 B/op (384 B per trace) | 56.01 B/op |
| `executorCall` | 56.0006 B/op (384 B per trace) | 56.01 B/op |
| `executorCallableTask` | 56.0006 B/op (384 B per trace) | 56.01 B/op: the `CallableTask` itself |
| `across` | 24.0003 B/op (602 B per trace, both threads) | 24.01 B/op; 1,024 B per trace |
| `traceLifecycle` | 384 B per trace (the root `Trace` holds the trace's scope, the context its lanes and the rows of its limit) | 1,024 B |
| `spanInBlock` | 0.0003 B/op (488 B per trace) | 0.01 B/op |
| `nestedTrace` | 104.0003 B/op (384 B per trace) | 104.01 B/op: the one `Trace` |
| `taskInBlock` | 56.0006 B/op (488 B per trace) | 56.01 B/op: the one `RunnableTask` |
| `blockCallWithTask` | 160.0009 B/op (384 B per trace) | 160.01 B/op: the `Trace` and the `RunnableTask` |
| `addInBlock` | 104.0004 B/op (384 B per trace) | 104.01 B/op: the `Trace` |
| `blockTotal` | 440.0009 B/op (384 B per trace) | reported |
| `snapshotToHeader` (300 spans) | 5,104 B per render | 6,144 B |
| `toHeader` (300 spans) | 22,504 B per render | 24,576 B |
| `snapshotToHeaderLadder` (300 spans, 1,000 bytes) | 46,992 B per render | reported |
| `snapshotLarge` (10,000 and 100,000 rows) | 56.1 and 56.0 B per row | 80 B per row |
| `toHeaderLarge` (10,000 and 100,000 rows, 3,000 bytes) | 235.4 and 223.5 B per row | 250 B per row |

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
back into per-record arrays (about 30 KB for 300 records) and re-encodes after every step
into the same builder, but only the steps with few enough records left to fit. Only a value over
its limit pays; its cost on large traces is gated below.

## Large traces

`RenderedLarge` holds a closed trace of 10,000 or 100,000 rows shaped like the 300-span one (per ten
rows, a span with nine children, attributes on every third and every fifth child), recorded without a
limit. `snapshotLarge` takes its `snapshot()`; `toHeaderLarge` renders `toHeader()` at the default
3,000 bytes, so the encoder writes the whole value and the ladder folds it until it fits. The gate holds
both to bytes per row at each size, and the render's time at 100,000 rows to at most 13 times its time
at 10,000: ten times the rows, so about linear and no worse. From the `./gradlew jmhGate` run above:

| Benchmark | Measured | Gate |
|---|---|---|
| `snapshotLarge` | 56.1 B/row at 10,000 rows (71 µs), 56.0 B/row at 100,000 (760 µs) | 80 B/row |
| `toHeaderLarge` | 235.4 B/row at 10,000 rows, 223.5 B/row at 100,000; 13.4 ms at 100,000 rows = 10.23 x 1.31 ms at 10,000 | 250 B/row; 13 x |

A snapshot copies the trace's rows and events, about 56 B per row. A render adds the encoder's whole
value and the builder it grows in (about 12 B per row for the value), and the ladder's copy of the
value, its per-record arrays (about 80 B per record) and the sort keys of its first step (about 20 B per
record); an aggregate's own fields (count aside) are kept only for aggregates, not for every record. On
JDK 11 the same run measured the same bytes and 9.51 x.

## Times

Apple M3 Max, macOS, Amazon Corretto 24.0.2, JMH 1.37, one fork, 3 × 1 s warm-up,
5 × 1 s measurement, `cycle=1000`, 2026-11-19. The rows `baselineNanoTime`, `span`,
`spanStatic`, `phase`, `done`, `setLong`, `executorCall`, `executorCallableTask`, `across` and
`traceLifecycle` are from a later run of the same day, after the review fixes; `spanCutOff` and
`cutOff` (then named `spanFolded` and `folded`) from a run on 2026-11-21. The ratios in the promise
table above come from the `./gradlew jmhGate` run of 2026-12-01 on another machine.

| Benchmark | ns/op | Note |
|---|---|---|
| `baselineNanoTime` | 9.8 ± 0.8 | one `System.nanoTime()` |
| `span` | 36.4 ± 1.6 | open + close through a span handle, two clock reads |
| `spanStatic` | 37.4 ± 2.6 | `Tempo.span(name).close()`: the same, parent found through the `ThreadLocal` |
| `spanNotInlined` | 36.4 ± 3.3 | `span` with the open call kept out of line |
| `run` | 36.4 ± 5.6 | `Tempo.run(name, body)` around an empty body |
| `spanCutOff` | 29.3 ± 0.4 | `Tempo.span(name).close()` past the limit: two clock reads and a totals update in the lane |
| `cutOff` | 28.3 ± 0.9 | the same through a span handle |
| `phase` | 23.1 ± 1.2 | one boundary: the open phase ends and the next starts at one clock read |
| `done` | 17.5 ± 0.3 | a phase named after the fact, from the last boundary to now |
| `setLong` | 3.9 ± 0.3 | a long attribute |
| `add` | 3.7 ± 0.1 | `s.add(name, nanos)`: a duration into the totals |
| `task` | 22.1 ± 1.7 | submit side of a drawn task: its record and the one `Task` |
| `taskInline` | 67.7 ± 19.7 | a drawn `RunnableTask` run on the submitting thread: submit, begin, close |
| `callableInline` | 68.1 ± 3.7 | the same for a `CallableTask` |
| `supplierInline` | 66.2 ± 7.2 | the same for a `SupplierTask` |
| `taskCutOff` | 65.5 ± 15.0 | the same past the limit: no row, the task cut off (then named `taskFolded`) |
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
