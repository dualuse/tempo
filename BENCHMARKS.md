# Benchmarks

The JMH benchmarks live in `src/jmh/java/io/github/dualuse/tempo/TempoBenchmark.java`.
CI runs the cost gate, `./gradlew jmhGate` (`CostGate.java`), on JDK 11, 17 and 21. It runs the
gated benchmarks once with `-prof gc` and checks the six cost promises of
[CONTRIBUTING.md](CONTRIBUTING.md) in two ways:

- **Allocation** per operation (`gc.alloc.rate.norm`), which is deterministic.
- **Time**, only for the promises that name one, and only as a ratio to `baselineNanoTime` (one
  `System.nanoTime()`) measured in the same run; for nested Trace Blocks called many times, as the
  ratio of the time per call at 500 calls per trace to the time at 100; and for the render of a large
  trace, as the ratio of its time at 100,000 rows to its time at 10,000. Absolute times differ from
  machine to machine; the ratio much less. Each time is the median of the measurement iterations, so
  one slow iteration on a busy machine does not decide the gate.

A gate is never loosened to let a change pass. Other times are recorded here with the machine they
were taken on.

```
./gradlew jmhGate                                         # the cost gate, about seven minutes
./gradlew jmh -Pjmh.args="TempoBenchmark -f 1 -prof gc"   # everything, with times
```

## The six cost promises

From one `./gradlew jmhGate` run on an Apple M2 Ultra (macOS, Amazon Corretto 21.0.3), 2026-12-05,
`baselineNanoTime` 9.6 ns. The cycling benchmarks start a new trace every `cycle` operations (1,000
and 16,000; 1,000 and 8,000 for tasks, which take two rows); the gate solves the per-operation bytes
from the two cycle lengths and reports the per-trace setup apart, which is 0 B once the thread is warm.

| Promise | Benchmarks | Measured | Gate |
|---|---|---|---|
| 1. 0 B once warm | `span`, `spanNotInlined`, `spanBody` (`t.span(name, body)`), `phase`, `done`, `setLong`, `add`, `fail`, `waiting` | 0.0000 to 0.0002 B/op | 0.01 B/op |
| | `spanCutOff` (past the limit), `spanSubCapCutOff` (past a nested Trace Block's sub-cap) | 0.0002, 0.0003 B/op | 0.01 B/op |
| | `nestedTrace` (a nested `Tempo.trace`, opened and closed), `spanInBlock` (a span inside one) | 0.0004, 0.0002 B/op | 0.01 B/op |
| | `traceLifecycle` (a root trace started and closed) | 0.0007 B per trace | 0.01 B |
| | `spanLarge` (traces of 10,000 and 100,000 spans) | 0.0002 B/op | 0.01 B/op |
| 2. A task allocates one object, itself | `task`, `taskInline`, `taskCutOff`, `taskInBlock` (a `RunnableTask`) | 80.0001 to 80.0006 B/op | 80.01 B/op |
| | `supplierInline` (a `SupplierTask`) | 72.0004 B/op | 72.01 B/op |
| | `executorSubmit`, `executorCall` (through `Tempo.executor`; the task is the future) | 80.0005 B/op | 80.01 B/op |
| | `across` (queued, and run on a thread of its own), per op of either side | 40.0006 B/op; 0 B per trace for the worker's lane | 40.01 B/op; 256 B per trace |
| 3. A span cut off costs at most 6.4 clock reads | `spanCutOff` | 29.2 ns = 3.05 x | 6.4 x |
| | `spanSubCapCutOff` | 37.5 ns = 3.92 x | 6.4 x |
| 4. `t.span` costs at most 6.4 clock reads | `span` | 32.3 ns = 3.37 x (`spanInBlock` 31.9 ns = 3.34 x, reported) | 6.4 x |
| 5. A nested `Tempo.trace` costs at most 8 clock reads | `nestedTrace` | 58.4 ns = 6.10 x | 8 x |
| 6. A render allocates only its result String | see [Renders](#renders) | the String, plus at most 0.25 B (small trace) and 12 to 126 B (large traces) of JMH's own share | see below |

The same gate on JDK 11 (Amazon Corretto 11.0.19, same machine and day, `baselineNanoTime` 10.7 ns):
every gate ok; `span` 32.0 ns = 3.00 x, `spanCutOff` 2.80 x, `spanSubCapCutOff` 3.60 x, `nestedTrace`
58.6 ns = 5.50 x; every per-op allocation the same to 0.001 B or below it; and JMH's own allocation per
iteration is smaller there (about 0.6 KB), so the renders measured within 10 B of their String even at
100,000 rows. A second JDK 21 run of the same day measured `span` 3.38 x, `nestedTrace` 6.09 x and the
same bytes.

Promise 1. A span takes its depth's handle, which its lane makes once and recycles at every close, and
writes its row into the lane's pooled chunks. Phases, attributes and flags are writes into the same
chunks. A span past the limit or a sub-cap writes no row: it costs its two clock reads and an event
for the totals of its name on its lane. A nested `Tempo.trace` takes its depth's handle too, and its
depth's scope record (its start, its overlay of `Options`, its sub-cap and the anchor of its totals),
reset at every open. A root trace takes its context, its lane and its handle from the thread's pools,
and its close gives them back. A handle allocated per span would grow with the cycle and show in the
per-op figure.

Promise 2: sizes are for a 64-bit JVM with compressed oops. A task carries its lane, name, submit
time, state, queue wait, its scope and that scope's stamp, and its trace's context and generation, so a
task still running when its trace closes records nothing: a `RunnableTask` or an executor's task, which
also holds its body, its outcome and the thread that runs it as a `FutureTask` does, is 80 B, a
`SupplierTask` 72 B. Running a task allocates nothing, drawn or cut off, on the submitting thread or on
another one. The `across` groups run the task on a thread of its own, as a pool thread would; a group
op is one of either side, so the gate is half the task's size. That thread takes its lane of each
trace from its own pool, so its per-trace setup, solved out of the two cycle lengths, is 0 B; the gate
holds it to 256 B per trace for both threads together.

Promise 3: a span cut off past a nested Trace Block's sub-cap first takes the root's credit, then the
sub-cap's, and gives the root's back, so it costs a few ns more than one past the root's limit.

Promise 5: a nested `Tempo.trace` writes its row, resets its depth's scope record and enters it, and
its close pops it; it costs about two spans. The record of a nested Trace Block that never submitted a
task is reset without the fence a task's straggler needs. Measured alone with `-f 2 -wi 5 -i 5`
after step 3 of the rewrite, it was 57.1 ns = 5.94 x.

## Renders

A render reads the trace in place: the lanes' committed rows are copied into a per-thread scratch,
whose arrays, builders, ladder, `Deflater` and Base64 encoder grow to the largest trace rendered on the
thread and are kept. Once warm, `toHeader`, `toHeader(maxBytes)`, `toLink`, `toRuntime` and
`toServerTiming` allocate only the String they return, and `forEachSpan` nothing: its visitor gets
the scratch's one `SpanView`. A `total` allocates only the `Total` it returns (64 B).

The benchmark counts the bytes of each String it gets back (24 B for the `String` object, plus its
Latin-1 `byte[]`: 16 B and one byte per character, rounded up to 8), and the gate subtracts them from
the bytes the render allocated. JMH itself allocates about 7
KB per measurement iteration on the benchmark thread; an operation that takes milliseconds carries that
in its B/op divided by its few hundred operations per iteration. So the gate allows `0.01` B plus 12 KB
divided by the renders per iteration besides the String: under 0.3 B for the 300-span trace, about 20 B
at 10,000 rows and about 210 B at 100,000. A render that allocated an object of its own would show at
the small sizes, one that allocated per row at every size. `CloseTest` checks the same exactly, with
the thread's allocation counter, at 300, 10,000 and 100,000 rows.

The 300-span trace (`Rendered`: two phases on the root, 30 spans of 9 children each, a long attribute
on every third child and a double on every fifth, the header limit raised so the whole value is
written), and traces of 10,000 and 100,000 rows of the same shape (`RenderedLarge`, the default 3,000
bytes, so the header goes down the ladder of FORMAT.md §7.1):

| Benchmark | Bytes per render | Besides the String | Gate | Time |
|---|---|---|---|---|
| `toHeader` | 3,576 B (its String, about 3,530 characters) | 0.13 B | 0.22 B | 17.5 µs |
| `toHeader(1000)` (`toHeaderLadder`) | 320 B | 0.25 B | 0.43 B | 34.3 µs |
| `toLink` | 1,202 B | 0.20 B | 0.71 B | 57.8 µs |
| `toRuntime` | 80 B | 0.003 B | 0.015 B | 0.43 µs |
| `toServerTiming` | 96 B | 0.003 B | 0.016 B | 0.45 µs |
| `forEachSpan` | 0 B | 0.04 B | 0.07 B | 4.9 µs |
| `toHeaderLarge`, 10,000 / 100,000 rows | 364 / 486 B | 11.8 / 126.1 B | 19.9 / 211.9 B | 1.63 / 17.6 ms |
| `toLinkLarge` | 380 / 502 B | 11.9 / 126.1 B | 19.9 / 210.7 B | 1.63 / 17.5 ms |
| `toRuntimeLarge` | 80 / 81 B | 0.10 / 0.79 B | 0.18 / 1.35 B | 13.7 / 110 µs |
| `toServerTimingLarge` | 96 / 97 B | 0.10 / 0.86 B | 0.18 / 1.45 B | 13.8 / 118 µs |
| `forEachSpanLarge` | 1 / 12 B | 1.2 / 12.4 B | 2.0 / 20.9 B | 0.16 / 1.72 ms |

At 100,000 rows `toHeaderLarge` took 10.77 times its time at 10,000 (gate 13 x): ten times the rows,
so about linear and no worse. Its value goes down the ladder: the encoder writes the whole value into
the scratch's builder, the ladder reads it back into the scratch's per-record arrays by index and
re-encodes into the second builder after every step, sorting with a heap sort of its own (no
`Arrays.sort`, which can allocate). `toRuntime` and `toServerTiming` read only the root's phases, in
time linear in the root lane's rows.

## Nested Trace Blocks called many times

A component that opens a nested Trace Block per call, called hundreds of times in a request:

| Path | Benchmark | Measured | Gate |
|---|---|---|---|
| A nested Trace Block called 100 and 500 times per trace, each call with a drawn task | `blockCallWithTask` | 80.0009 B/op; 130.9 ns at 500 calls = 0.99 x 132.6 ns at 100 | 80.01 B/op: the task; 1.5 x |
| The same, each call with an `add` | `addInBlock` | 0.0004 B/op | 0.01 B/op |
| The same, each call reading its own total before it closes | `blockTotal` | 64.0010 B/op; 136.3 ns at 500 calls = 1.16 x 117.4 ns at 100 | 64.01 B/op: the `Total`; 1.5 x |

What only a nested Trace Block's totals read (its spans and tasks cut off, and its `add`s) is an event
on its lane, in the lane's pooled event chunks, attached to the row of the nested Trace Block it
counts in. A lane writes such an event while it holds fewer events of any kind (attributes and CPU
readings included) than four per row and 4,096 besides; past that an occurrence goes to lane-less
totals, which a scope record allocates once and threads update with atomics, so all totals stay exact.
So does an `add` to a nested Trace Block from a task of a nested Trace Block inside it on another
thread, whose lane never entered the outer one.

A nested Trace Block's `total` reads the nested Trace Block, not the trace: its rows and events on its
own lane from its start to its end, and the lanes its tasks ran on, with one bit per row read in the
scratch, so its cost does not grow with the calls before it.

## Times

The same `./gradlew jmhGate` run (Apple M2 Ultra, Amazon Corretto 21.0.3, JMH 1.37, one fork, 3 × 1 s
warm-up, 3 × 1 s measurement), the median of the iterations at the longer cycle:

| Benchmark | ns/op | Note |
|---|---|---|
| `baselineNanoTime` | 9.6 | one `System.nanoTime()` |
| `span` | 32.2 | `t.span(name).close()`: open and close, two clock reads |
| `spanBody` | 32.2 | `t.span(name, body)` around an empty body |
| `spanNotInlined` | 32.0 | `span` with the open call kept out of line |
| `spanCutOff` | 29.3 | a span past the limit: two clock reads and a totals update in the lane |
| `spanSubCapCutOff` | 37.5 | a span past a nested Trace Block's sub-cap |
| `phase` | 19.9 | one boundary: the open phase ends and the next starts at one clock read |
| `done` | 18.0 | a phase named after the fact, from the last boundary to now |
| `setLong` | 4.4 | a long attribute |
| `add` | 8.7 | `t.add(name, nanos)`: a duration into the totals |
| `fail`, `waiting` | 3.1, 3.4 | a flag |
| `nestedTrace` | 58.4 | a nested `Tempo.trace`, opened and closed |
| `traceLifecycle` | 100.6 | a root trace started and closed: its context, lane and handle from the thread's pools |
| `task` | 21.4 | submit side of a drawn task: its record and the one `RunnableTask` |
| `taskInline` | 76.6 | a drawn `RunnableTask` run on the submitting thread: submit, begin, close |
| `supplierInline` | 65.9 | the same for a `SupplierTask` |
| `taskCutOff` | 80.2 | the same past the limit: no row, the task cut off |
| `executorSubmit`, `executorCall` | 79.1, 75.9 | `submit(Runnable)` and `submit(Callable)` to `Tempo.executor` over a pool that runs it at once |
| `across` | 145 | a task queued on one thread and run on another, through a ring; per op of either side |

`cpuTime`, one read of the thread's CPU time as taken at lane roots and nested Trace Blocks with
`Options.cpu(true)`, is not in the gate; it took 474 ns on an Apple M3 Max (JDK 24, 2026-11-19).
