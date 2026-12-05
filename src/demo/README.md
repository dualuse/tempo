# Demos

Twelve small programs that use Tempo the way an application does, from a first trace to a
service with several thread pools. They live in their own source set (`src/demo/java`), see
`main` and nothing else, and ship nowhere.

None of them starts a server or opens a socket. A "request" is a method call, "I/O" is a
sleep and "compute" is a busy loop (`Demo.io`, `Demo.cpu`), so that each demo shows only how
Tempo is used around that work. Every demo prints its story, then the response a service would
send, the way `curl -i` shows it. Every demo also checks what it claims about its own trace
(`Demo.check`): which spans, threads, flags and attributes it has, never exact times, except
where the demo sets the times itself. `./gradlew check` runs all of them, so a demo cannot
drift away from what Tempo does.

## Running them

```
./gradlew demo                                      the list
./gradlew -q demo -Pdemo=FirstTrace                 one demo: its story (lines starting with #), then its response
./gradlew -q demo -Pdemo=FirstTrace | tools/tempo   the trace drawn as lanes in the terminal
./gradlew -q demo -Pdemo=FirstTrace | tools/tempo --tree    the same as a tree, with attributes and flags
./gradlew demos                                     every demo, quietly, with its checks
./gradlew demos -PtestJdk=11                        the same on another installed JDK
```

`tools/tempo` needs Python 3.8 or newer and nothing else; `--agg`, `--pools`, `--findings` and
`--critical` are other views worth trying on the larger demos. Instead of `tools/tempo`, open
the printed `Tempo-Link` in a browser: it opens Tempo Timeline with the trace in the URL
fragment, which the browser never sends, so nothing is uploaded.

The source of each demo starts with a comment in four parts: the scenario, what it shows,
how to run it, and what to look for in the output.

## How the demos use Tempo

All demos write their code the same way:

- **`Tempo.trace` with try-with-resources, and spans on its handle.** A block of code is timed by
  `try (Tempo.Span s = t.span("load")) { ... }`. `t.span("store", () -> { ... })` and
  `t.span("render", () -> ...)` are the compact form for a lambda, without and with a value; a throw
  from the body flags the span failed and is rethrown as it was.
- **No handle is passed to record on.** The method that opens a trace opens its spans on the trace's
  handle. Code further down, a shared helper, a stage of a pipeline or a task's body, is handed no
  handle and opens `Tempo.trace(name)`: inside a request that is a nested Trace Block under the
  innermost open span of its thread, outside one a trace by itself. Methods that only read a trace
  (the checks, a report) read it while it is open or in its `onClose` consumer.
- **Read in `Options.onClose`.** A trace is rendered and read while it is open, or in its onClose
  consumer as it closes; its close hands it back to the thread's pools.
- **Names.** Every method that takes a `Tempo.Name` also takes a `String`, looked up in a global
  table. `FirstTrace` uses strings; the other demos keep `Tempo.name(...)` constants, which a hot
  loop needs because they cost no lookup per span.
- **Tasks.** Work for another thread goes through `Tempo.executor(pool, name)`, or is a task object
  made with `Tempo.runnable` or `Tempo.supplier` where the demo needs the object itself: to set
  attributes at the submit, to cancel only what has not begun, or to queue it for a worker of its own.

### `@SuppressWarnings("try")`

The demo source set compiles with `-Xlint:all -Werror`, because the demos are read as examples.
javac's `try` lint warns about `try (Tempo.Span s = t.span("x")) { work(); }` when the block
never names `s`: it assumes a resource exists to be used. Timing a block is exactly that pattern,
so a demo that has such blocks puts `@SuppressWarnings("try")` on the class or the method, with
a short comment pointing here. Builds without `-Xlint` need nothing. Where the block uses the
span anyway (to set a number on it), or `t.span(name, body)` fits, no annotation is needed.

## Reading order

Read them in the order of the tables below. Each grade builds on the one before: the simple
demos run on one thread, the medium ones introduce one concept each (the limit, thread pools,
totals, headers, nested Trace Blocks), and the complex ones combine them into a service.

### Simple: one thread, one trace

| Demo | What it teaches | Tempo API it introduces |
|---|---|---|
| `FirstTrace` | One request recorded as a trace: spans opened on its handle, a helper that opens a trace of its own (a nested Trace Block), a number on a span, the four response headers. | `Tempo.trace`, `Options.strict`, `t.span` / `t.span(name, body)`, `Span.set`, `Trace.forEachSpan`, `Options.onClose` |
| `StopwatchSteps` | A job that used to time itself with a stopwatch: phases named before or after they run, times a library measured itself from `System.nanoTime()` readings added to the totals, an unnamed span labelled by its phases, and the `Runtime` and `Server-Timing` headers from the phases. | `phase`, `done` / `done(name)`, `Span.add`, `t.span("")`, `Options.onClose` with a `Tempo.Printer`, `forEachSpan`, `toRuntime`, `toServerTiming` |
| `AttributesAndFailures` | Numbers on spans, failed and given-up work, shared code that opens a trace of its own and puts its numbers on it, and what happens to a span left open. | long and double attributes, `fail`, `t.span(name, body)`, nested Trace Blocks, healed misuse (`m`) versus `strict` |

### Medium: one concept each

| Demo | What it teaches | Tempo API it introduces |
|---|---|---|
| `LimitAndCutOff` | The limit as a safety net, the same for every request: a hot loop drawn whole and folded into the header at output, 3,000 bytes or more when the client asks for it, a runaway loop cut off past the limit, and totals that count every span whatever the trace drew. | `Options.limit`, `Options.headerBytes`, `Trace.total`, `Total.mean`, `x=` |
| `WorkerPool` | Work submitted to thread pools: queue wait, CPU time per task, a blocking join, and the ways a task ends without running on the pool (caller-runs, rejected, cancelled through its future by an early exit). | `Tempo.executor`, `Future.cancel`, `waiting`, `Task.set` at the submit, `Options.cpu` |
| `MetricsAndTotals` | Spans that also feed a service's metrics once the trace is done, totals of spans and of pool tasks, with the tasks' queue wait, and a measurement taken elsewhere. | `Trace.forEachSpan`, `Trace.total` (`count`, `mean`, `waitSum`, `waitMax`), `Span.add`, `Trace.elapsedNanos` |
| `ResponseHeaders` | Getting a trace out of a service: four headers under one byte limit, a link to a self-hosted viewer, reading a trace in code. | `toHeader(maxBytes)`, `toLink(base)`, `Options.onClose`, `x=folded.dropped` |
| `NestedTraceBlocks` | A component that starts its own trace, run alone by a nightly job and inside a request: as a nested Trace Block of the request it keeps its own totals and settings (all but the limit, which is the request's), its tasks on a pool included, and logs the same report either way. | `Tempo.trace` inside a trace as a nested Trace Block, its `total`, a shared immutable `Options` constant (`strict`), `Options.onClose` with a `Tempo.Printer` |

### Complex: a service

| Demo | What it teaches | Combines |
|---|---|---|
| `SearchRequest` | One request through a filter and a handler with an `io` pool and a `cpu` pool: a chain of tasks request → `io-N` → `cpu-N`, the handler's steps as phases of the request, an early exit that cancels every task not yet begun (`Task.cancel`), a straggler still open at render. | `LimitAndCutOff`, `WorkerPool`, `ResponseHeaders` |
| `IngestPipeline` | An upload processed by stage workers connected by bounded queues: hand-written workers that run the request's `RunnableTask`s queued for them, each stage's per-frame work in nested Trace Blocks, backpressure, end of stream, a summary from totals. | `WorkerPool`, `MetricsAndTotals`, `ResponseHeaders` |
| `BatchUpload` | A batch processed in parallel with nested fan-out (two hops), one corrupt item, a bounded pool that refuses work, and a deadline enforced by the workers and the request thread at once, one cancel winning per item; each item is a `Tempo.runnable` task and its own future. | `WorkerPool`, `AttributesAndFailures` |
| `PoolDiagnosis` | One pool or two? The same concurrent load under both layouts, compared by reading the traces in code (totals for the queue waits, a walk for threads and CPU), with `--diff`, `--stats` and `--pools`. | `WorkerPool`, `MetricsAndTotals`, reading a trace (`ResponseHeaders`) |

## What to look for

In the lanes view of `tools/tempo` each thread is a lane, and each span is a bar from its start
to its end (`tools/tempo` prints this legend under the lanes too; `--ascii` draws `|---- name ----|`):

| Glyph | Meaning |
|---|---|
| `├── name ──┤` | a span, its name centred in its bar |
| `job ├─ fetch ─┼ parse ┼·┤` | a span with phases: its name in front of the bar, each phase named in its section, `┼` at a boundary, `·` for time in no phase |
| `*1` | a phase too narrow for its name, named in the footnote line under the lanes; one too narrow even for that has its `*1` after its span's name |
| `░` | queue wait: a task submitted but not yet begun |
| `├╌╌ join ╌╌┤` | a blocking wait (a span marked `waiting()`, such as a join) |
| `▚` | an aggregate: many spans folded into one record, labelled `name ×N`, `┃` at its slowest |
| `✗` | failed |
| `⊘` | cancelled or rejected |
| `∅` | a task that never started |
| `▶` | still open when the response was rendered |
| `●` | a lane still live at render |
| `!` | misuse that Tempo healed |

In a `Tempo-Timing` value and in `--tree`, a span's flags follow `^`:

| Flag | Meaning |
|---|---|
| `f` | failed |
| `c` | cancelled or rejected; with no run time, before it began |
| `o` | still open at render |
| `n` | a task that never started (neither begun nor cancelled) |
| `w` | a blocking wait |
| `m` | misuse detected and healed |
| `p` | a phase: a section of its span's timeline, listed as `:name` in `--tree` |

A record with `~` is a task, followed by its queue wait. A record with `*` carries the thread's
CPU time, and `--tree` shows it next to the wall time and the time off CPU. `x=` in the value
counts the spans folded into aggregates and the spans dropped to keep a byte limit or cut off
past the trace's limit (`folded.dropped`, base 36). [FORMAT.md](../../FORMAT.md) has the full grammar.

## Adding a demo

Put it under `simple`, `medium` or `complex` in `io.github.dualuse.tempo.demo`, with a
`public static void main(String[])`, and add a line to `Demos.ALL`. Use invented names only.
Write it in the style above. Use `Demo` for the work, the pools, the narration, the response and
the checks. Make each check true by the demo's construction, not by timing luck: `./gradlew
demos` runs on loaded CI machines.
