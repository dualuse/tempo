# Tempo

Tempo is a small phase-profiling library for Java. It records where the time of one request
or job goes (nested spans, the phases of a span, work handed to thread pools with its queue
wait) cheaply enough to stay switched on in production. It renders the result as response
headers or as a link that opens the trace in a web viewer.

- **One source file**, `Tempo.java`, Java 11 or newer, no runtime dependencies.
- **No allocation while recording.** Spans go into per-thread primitive buffers, and their
  handles are pooled per thread. A span costs about 37 ns (two clock reads), drawn or cut off
  past the limit, and a task allocates one object: itself. See [BENCHMARKS.md](BENCHMARKS.md).
- **A compact wire format**, `Tempo-Timing`, specified in [FORMAT.md](FORMAT.md): a whole
  request tree with threads, queue waits, CPU time, phases, attributes and flags in one header
  line, kept to a byte limit by folding at output.
- **Two viewers**: `tools/tempo` in the terminal and **Tempo Timeline** in the browser at
  <https://dualuse.github.io/tempo/>. Neither sends a trace anywhere.

```
$ curl -si https://api.example.org/search?q=lamp | tempo --tree
search  ·  31.600 ms  ·  2026-11-19 05:56:18.513 UTC  ·  5 spans and 2 phases on 3 threads
span                   start   wait     dur    self    cpu  off-cpu  thread  flags  attributes
search                 0.000         31.600  20.600  1.500   30.100  main
├─ :decode             0.000         20.000                                  p
├─ :rerank            20.000         11.600                                  p
├─ load               20.000          3.000   3.000                  main           bytes=48213
├─ match              23.000  0.400   7.600   7.600  7.500    0.100  cpu-1
├─ match              23.000  0.900   5.300   5.300  5.200    0.100  cpu-2
└─ join               23.100          8.000   8.000                  main    w
```

## Status

Pre-release (0.1.0). The recording API, the wire format v1, the JSON form and both viewers
are complete and tested; the API may still change before 1.0. There is no Maven Central
artifact yet: take the jar from a GitHub release, build it (`./gradlew jar`) or copy
`src/main/java/io/github/dualuse/tempo/Tempo.java` into your source tree.

## Quick start

```java
import io.github.dualuse.tempo.Tempo;

static final ExecutorService MATCH = Tempo.executor(pool, "match");   // every submit is a "match" task
static final Tempo.Options CPU = Tempo.Options.DEFAULTS.cpu(true);    // CPU time per task, off by default

Tempo.Trace t = Tempo.trace("search", CPU);
try (t) {
  t.phase("decode").label("Decode Input");          // a phase: a section of the root's own timeline
  Query q = decode(body);
  t.phase("rerank").label("Rerank");                // ends decode and starts rerank at one clock read
  try (Tempo.Span s = Tempo.span("load")) {         // a child of the thread's innermost open span
    s.set("bytes", load(q));
  }
  List<Future<Score>> scores = new ArrayList<>();
  for (Candidate c : candidates) scores.add(MATCH.submit(() -> match(q, c)));   // queued here, run there
  try (Tempo.Span join = Tempo.span("join").waiting()) {   // a blocking wait
    for (Future<Score> f : scores) f.get();
  }
}                                                    // closing the trace ends rerank and the root
response.setHeader("Runtime", t.toRuntime(3));       // 0.032s = 0.020s (Decode Input) + 0.012s (Rerank)
response.setHeader("Server-Timing", t.toServerTiming());
response.setHeader("Tempo-Timing", t.toHeader());   // the whole tree, see FORMAT.md
t.release();                                         // optional: the buffers go back to the pool
```

No method takes a trace or a span as a parameter. `Tempo.span(name)` opens a span under the
innermost open span of the calling thread, so code deep in a call stack is instrumented the
same way as the code that started the trace. Recording never throws into the caller: misuse
(a span used on the wrong thread, closed twice, left open) is healed and counted, and
`Options.strict(true)` turns it into an `AssertionError` for tests.

### Traces and spans

`Tempo.trace(name)` starts a trace on the calling thread; `Tempo.trace(name, options)` takes
`Options`. The `Trace` is the trace's root span. It starts the moment `trace` is entered, at 0
in every reading of the trace, so Tempo's own setup is part of the root's time (and of the
totals of `Runtime` and `Server-Timing`) as time no child covers, never hidden. Closing the
trace ends the root, and any span still open, at that instant. The trace stays readable until
`release()`.

Try-with-resources is the usual form; `Tempo.run` and `Tempo.call` are the compact one:

```java
try (Tempo.Span s = Tempo.span("parse")) {          // closed on every path out of the block
  s.set("bytes", body.length);
  parse(body);
}
Tempo.run("validate", () -> validate(request));     // a span around a body
Plan p = Tempo.call("plan", () -> plan(request));   // the same, with a result
```

`run` and `call` flag the span failed when the body throws, and rethrow the throwable
unwrapped. Built with `-Xlint`, a try-with-resources whose span is not used inside the block
warns (`try`); `@SuppressWarnings("try")` on the method silences it, or `run` and `call` avoid
it.

To annotate the innermost open span from deep in a call stack, `Tempo.current()` returns it,
as in `Tempo.current().set("hits", n)`. Outside a trace it returns `Tempo.NOOP`, a handle that
records nothing. That is the only static way to reach a span: there is no static `set`, `fail` or
phase.

**Names.** `Tempo.name("parse")` interns a name. Kept in a `static final` field and passed
instead of the string, it is the fast path, with no lookup per span. Every method that takes a
`Name` also takes a `String`, looked up in the same global table. Names are constants; dynamic
data belongs in attributes. Past 4,096 names made from strings, a new string maps to
`<other>`, counted as misuse. `Tempo.span()` opens an unnamed span, labelled only by its
phases.

**Where a span opens.** `Tempo.span(name)` opens under the innermost open span of the thread;
`s.span(name)` opens under `s`. If other spans are still open above `s`, they are closed first,
flagged healed, and the misuse is counted. Outside a trace, `Tempo.span` costs one `ThreadLocal`
read and returns `Tempo.NOOP`. A trace started inside another trace joins it as a nested Trace
Block (see [Nested Trace Blocks](#nested-trace-blocks)): its root is a span under the innermost
open one, and the inner `Trace` reports on its own subtree. A trace left open on a
pool thread therefore takes in the later traces of that thread, so close every trace.

### The limit

Every span, phase and task is recorded as a row and counts in the totals of its name
(`t.total(name)`). Nothing is folded while recording: what a header or a link carries is decided
when it is rendered, by its byte limit (see [Headers](#headers)). The rows of a trace live in
pooled chunks that grow with it; when the trace is released they go back to a bounded pool, and
what the pool does not keep goes to the garbage collector, so one huge trace does not pin memory.

A trace records at most `Options.limit(n)` rows (100,000 by default; all threads together, the
root not counted, a task two: its record at the submit and its run). The limit is a safety net
against a runaway trace, not a sampling rate. Past it a span, phase or task is cut off with
everything under it: it is not drawn, still counts in the totals of its name (a task with its
queue wait), and is counted as cut off (`t.cutOff()`, and as dropped in the header's `x=`).
Cutting off changes what is drawn, never what `total` returns. In strict mode a record past the
limit throws an `AssertionError` instead.

```java
static final Tempo.Options IMPORT = Tempo.Options.DEFAULTS.limit(20_000);   // a safety net for this job

Tempo.Trace t = Tempo.trace("import", IMPORT);
t.printOnClose(log::info, "import");                 // import: 0.412s; 1,234 spans cut off at the limit of 20,000
try (t) {
  for (Row row : rows) {
    try (Tempo.Span s = Tempo.span("row")) {         // a row within the limit; always in t.total("row")
      s.set("cells", row.size());
      convert(row);
    }
  }
  Tempo.run("commit", () -> commit(rows));           // past the limit too: cut off, still in t.total("commit")
}
```

A span past the limit costs its two clock reads and an update of the totals of its name, and
writes no row. The limit is spent in the order records open, so a span that opens after a hot
loop has spent it is cut off too, with its children and the tasks submitted under it. Threads
take the limit in batches of up to 64 rows and give back what they hold as they go idle, so a
trace with several busy threads may record a few rows fewer than its limit.

**The lane limit.** A trace has up to `Options.lanes(n)` lanes, one per thread (256 by default).
A pool of platform threads stays far below it; with a thread per task (virtual threads) a task
begun or cancelled on a thread past it is cut off too: counted as cut off, and in the totals of
its name with its queue wait and, for a task with a body, its body's run. That body runs outside
any trace, so what opens in it is neither drawn nor counted. A task a hand-written worker begins
there with `tryBegin()` gets `Tempo.NOOP`: its run is not counted, and what the worker opens
before it closes that span stays in whatever trace its thread is in, if any. In strict mode the
begin or cancel throws instead, after completing the task's future.

**The depth cap.** A thread holds at most 35 records of a trace open at once, the trace's root
or the task its lane began with included, and those of nested Trace Blocks too. A span, task or
nested Trace Block opened while 35 are open is dropped: not drawn, not counted as cut off but as
dropped (the header's `x=`), and, unlike a record cut off, not in the totals of its name (a task
begun there keeps its queue wait). Real code rarely nests that deep; recursion can.

`t.printOnClose` ends its line with what was cut off, if anything: `; 1,234 spans cut off at the
limit of 100,000` (spans, phases, nested Trace Blocks and tasks alike) and `; 3 tasks cut off at
the limit of 256 lanes`, the numbers grouped by commas whatever the locale.

**CPU time.** Thread CPU time is off by default. With `Options.cpu(true)` it is measured for
the trace's root and each nested Trace Block's, for every task on a pool thread (each a lane
root), and for a span that asks with `span.cpu()`; a record cut off past the limit measures
none. The first CPU read in a JVM sets the clock up, which takes milliseconds: a trace pays it
on the thread that starts it, in the root's time, never in a task's queue wait. A task reads its start as soon as it wins its begin, before it sets up its
thread's lane or reads its CPU time, so its queue wait is time in the queue only.

### Phases

A phase is a labelled section of its span's own timeline. It is not the parent of anything:
spans opened during a phase stay children of the span, and may cross phase boundaries.

```java
try (Tempo.Span s = Tempo.span("startup")) {
  s.phase("init");                                   // starts now
  init();
  s.phase("loading");                                // ends init and starts loading at one clock read
  try (Tempo.Span f = Tempo.span("fetch")) {         // a child of startup, not of loading
    fetch();
    s.phase("warm-up");                              // fetch runs on across the boundary
    warmUp();
  }
}                                                    // closing the span ends warm-up
```

Run in a trace named `boot`, it is drawn like this (`tools/tempo --ascii --width 72`): the
phases on their span's bar, with the span's name in front of it. Here the span starts with the
trace, so its name stands in a name column left of the time axis.

```
                     ms 0                 10                20
                        +-----------------+-----------------+-----------
main                    |-------------------- boot --------------------|
                startup |init-|------ loading ------|---- warm-up ----|
                                     |------- fetch --------|
```

- `s.phase(name)` starts a phase at its call; the time before the first phase, and after
  `done()`, is unphased time of the span (dotted in the terminal, a lighter fill in Tempo
  Timeline). A phase right after a phase shares one clock read.
- `s.done()` (or its synonym `s.lap()`) ends the open phase; no phase opens in its place.
- `s.done(name)` ends the open phase, which must be `name`. With another phase open, that one
  ends anyway under its own name, flagged, and the misuse is counted (strict mode throws). With
  no phase open, it names the stretch since the last boundary, as a stopwatch does:

  ```java
  Tempo.Span s = Tempo.current();
  read();
  s.done("read");                                    // the time since the span's start
  transform();
  s.done("transform");                               // the time since the last boundary
  ```

- `phase(name)` returns the `Phase`. `set`, `fail` and `label` apply to the phase; `phase`,
  `lap` and `done` on it continue its span's sequence, and `done()` returns the span.
- `label("Decode Input")` is the text the `Runtime` and `Server-Timing` headers print. They list
  the labelled phases of the trace's root, as in the quick start.

Phases are rows, as spans are, and count towards the totals of their name, also when cut off
past the limit. The
viewers report a phase's own start and duration only: no self time, no children.

### Time measured elsewhere

`s.add(name, nanos)` adds one occurrence of `name` lasting `nanos`, measured elsewhere, to the
trace's totals; no span is drawn. Any thread may call it, also after `s` closed. The only lanes
are threads: there are no named or pseudo-lanes.

### Tasks and thread pools

Work submitted on one thread to run on another is a task. It records its queue wait (from the
submit to its begin) and its run, as a span on the thread that ran it. Like a span, a task is
always counted, its run time and queue wait in the totals of its name, and recorded within the
limit, as two rows: its record at the submit and its run. Past the limit a task is cut off with
all that opens in it, wherever it runs.

The simplest way to make tasks is an executor:

```java
static final ExecutorService MATCH = Tempo.executor(pool, "match");

Future<Score> f = MATCH.submit(() -> match(q, c));   // a "match" task under the innermost open span
```

Every submit becomes a task of the executor's name, handed to `pool.execute`. The task is
itself the `Future` that `submit` returns, so a submit allocates one object; `invokeAll` and
`invokeAny` make one task per element, each recorded once. A submit the pool refuses is recorded
as rejected, and the `RejectedExecutionException` is thrown on. A null pool throws
`NullPointerException`.

Without such an executor, `Tempo.runnable`, `Tempo.callable` and `Tempo.supplier` make the
task where the work is submitted. Each is the `Runnable`, `Callable` or `Supplier` itself, and
a runnable or callable task is also its own `Future`:

```java
Tempo.RunnableTask index = Tempo.runnable("index", () -> index(doc));
pool.execute(index);                                 // index is also the Future
CompletableFuture<Page> page = CompletableFuture.supplyAsync(Tempo.supplier("render", () -> render(doc)), pool);
```

A task's parent is the innermost open span of the thread that made it. One that runs on the
submitting thread (caller runs) becomes a plain child. `set` and `fail` on a task apply to its
record at the submit. Its `startNanos()` is its submit and `waitNanos()` its queue wait, which
is also its `elapsedNanos()`: the task object times its wait, its span times its run. A task
submitted to `Tempo.executor` goes in as it is, under its own name, and is the future
returned. A task's body runs at most once through `run()`, as a `FutureTask`'s; a second
`call()` or `get()` of a callable or supplier task is misuse and calls the body again,
unrecorded. A null body is misuse and does nothing.

**Cancelling and early exits.** Begin and cancel race for a task, and exactly one of them
wins, inside a trace or not, with no lock and no help from the executor. `task.cancel()`
returns `true` when the body will not run; the task is then recorded as cancelled before it
began (flag `c`, no run time). `Future.cancel` on a task cancels the task first; once the body
runs, it acts as `FutureTask.cancel` does, and the task's span is marked cancelled. So an early
exit is:

```java
for (Future<Score> f : scores) f.cancel(false);     // the tasks not begun never run
```

A task neither begun nor cancelled when the trace renders shows as never started (`n`).
Cancel pending work before releasing the trace.

**Hand-written workers.** `Tempo.task(name)` is a task without a body, for a worker that takes
work from a queue of its own. The worker begins it with `tryBegin()`, which returns `null` when
the task was cancelled or rejected first:

```java
Tempo.Task task = Tempo.task("parse");               // where the work is queued
queue.add(new Job(doc, task));

Tempo.Span s = job.task.tryBegin();                  // on the worker
if (s == null) return;                               // cancelled before it began: recorded so
try (s) {
  parse(job.doc);
}
```

`task.reject()` records that a queue refused the task; it returns like `cancel()`.

### Attributes and flags

```java
Tempo.Span q = Tempo.span("query");
try (q) {
  Rows rows = query();
  q.set("rows", rows.size()).set("ratio", rows.hitRatio());   // long and double attributes
} catch (TimeoutException e) {
  q.fail(e);                                         // after close: only the flag is recorded
  throw e;
}
```

`set`, `fail()` and `cancel()` also work after the span closed, as in the catch block above,
until the trace is released. A span cut off past the limit has no row: it keeps no attributes
and no flags. `cancel()` on a span marks its work abandoned.
`waiting()` marks a blocking wait (a join, a `take`, a `get`), which the viewers draw apart
from run time and follow across threads on the critical path.

### Totals

A trace keeps, per name, the count, sum, minimum and maximum of everything timed under that
name: spans, phases, tasks and `s.add`, and the queue waits of its tasks. The numbers are the
same whether the trace drew the spans and tasks or cut them off past the limit. Two cases differ
(see [The limit](#the-limit)): a task past the lane limit counts only its queue wait and its
body's run (no run for `tryBegin()`), and a record past the depth cap counts not at all.

```java
Tempo.Total m = t.total("match");    // count(), sum(), mean(), min(), max(), waitSum(), waitMax()
log.info("match: {} tasks, {} ns mean, {} ns longest queue wait", m.count(), m.mean(), m.waitMax());
```

`t.printOnClose(log::info, "import")` passes `import: ` and the `Runtime` text to the logger
when the trace closes, as a drop-in for a stopwatch log line, followed by what was cut off past
a limit, if anything (see [The limit](#the-limit)).

### Nested Trace Blocks

A larger piece of functionality inside a service (an index rebuild, a thumbnail renderer, a
report generator: what once had a stopwatch of its own) starts its own trace and reads its own
numbers. It does not need to know whether it runs alone or inside a request. Alone, its
`Tempo.trace` is a trace like any other. Started on a thread that is inside a trace already, it
joins that trace as a subtree, a nested Trace Block, and still works for its subtree exactly as
if it were top-level:

```java
static final Tempo.Options RENDERER = Tempo.Options.DEFAULTS.headerBytes(1_024).strict(true); // shared, immutable

Tempo.Trace in = Tempo.trace("render", RENDERER);
in.printOnClose(log::info, "render");                // render: 0.012s = 0.004s (Read) + ...
try (in) {
  for (Picture p : pictures) {
    try (Tempo.Span d = Tempo.span("decode")) {      // a row of the request's trace when nested
      decode(p);
    }
  }
  for (Future<?> f : scaleAll(pictures)) f.get();    // tasks through Tempo.executor(pool, "scale")
}
long decoded = in.total("decode").count();           // its own decodes, alone or nested
in.release();                                        // does nothing inside a request
```

- **Totals.** `in.total(name)` counts the nested Trace Block's subtree only, its tasks on other
  threads included, computed when it is read, so recording pays nothing for it. The read is as
  large as the nested Trace Block, not the request: its rows and events on its own lane from its
  start to its end, and the lanes where its tasks ran, with one bit per row read. The request's
  `total` still counts everything, the nested Trace Block's work with the rest. A snapshot of the
  nested Trace Block reads the same totals.
- **Tasks** belong, with everything in them, to the scope they were submitted from, wherever they
  run: a task of the nested Trace Block counts in it also when it runs on a pool thread, after
  the nested Trace Block closed, or inline inside another one; a task of the request run inline
  inside the nested Trace Block is the request's. Its spans are drawn where it was submitted.
- **Options.** `clock`, `lanes` and `limit` stay the request's: one timeline, one lane registry,
  one safety net for the whole trace (a nested Trace Block's own `limit` is ignored). The nested
  Trace Block honours `headerBytes` for its own output; `strict` for its subtree (strictness only
  widens: a strict request stays strict inside a lenient nested Trace Block); and `cpu` for its
  subtree. What its `Options` leave unset it inherits from the request: the header limit, CPU
  setting and strictness as the request has them. So `Tempo.trace("render")` inside a request
  writes with the request's settings, while a top-level trace takes the defaults. All of these
  carry into the nested Trace Block's tasks.
- **Reporting** stays per trace: `toRuntime`, `toServerTiming`, `toHeader`, `toLink`,
  `snapshot`, `cutOff` and `printOnClose` report on the nested Trace Block's subtree, with times
  from its start.
- **Nested Trace Blocks nest.** One inside another is a scope of its own; the outer one's totals
  include the inner one's. A nested Trace Block's own row counts against the limit as a span's
  does.

A nested Trace Block opened past the limit, or inside a span or task cut off, is cut off with all
it opens: it draws nothing, its report is the fallback with its wall time, its `cutOff()` counts
what was cut off in it, and its totals still count.

A nested Trace Block keeps the totals of its spans and tasks cut off and its `add`s as events on
its lane, in pooled chunks, so a request that calls a nested Trace Block many times allocates
nothing for them once warm. A lane writes such events while it holds fewer events of any kind
(attributes, labels and CPU readings included) than four per row and 4,096 besides; past that
they go to totals the nested Trace Block allocates once, so all totals stay exact.

A nested Trace Block allocates one object, its `Trace`. Spans, drawn or cut off, and tasks inside
it allocate as they do outside, and so does `add` (nothing) on a thread that entered the nested Trace
Block, itself or through a task of it. A task of a nested Trace Block inside it, on another thread,
never entered the outer one: an `add` to the outer one from there goes to the outer one's lane-less
totals, which it allocates once.

### Handles, misuse and strict mode

A `Span` or `Phase` handle belongs to the thread that opened it. Each recorded span has a
handle of its own for the whole trace, so `set`, `fail` and `cancel` after close reach that
span. Once the trace is released, the thread pools the handle and later issues it to a span of
another trace. A call through it while it sits in the pool is ignored and counted as misuse; a
call after it was issued again reaches the new span, undetected. So keep a handle inside the
block of code that opened it. Spans and tasks cut off past the limit share one handle per depth.

`Span`, `Phase` and `Task` share a base type, `Timing`: each has a `name()`, a `startNanos()`
(from the trace's start) and an `elapsedNanos()`, and takes `set` and `fail`.

Misuse, such as a span used on another thread, after close or after release, a span opened
under one with others open above it, or a `done(name)` that names another phase, is healed and
counted, and the record is flagged `m` where there is one. Outside strict mode Tempo never throws, but for `Tempo.executor` over a null pool
(`NullPointerException`); a task cancelled before it began still throws `CancellationException`
from `call()` or `get()`, as its `Future` does, since it has no result.
`Options.strict(true)` throws an `AssertionError` at the offending call instead, and at a record
past the limit or the lane limit, and never pools or shares a handle, so every stale use throws:
use it in tests.

### Options

`Options` are immutable: every setter returns a new `Options` with that one setting changed, so
a constant configured once is safe to share, and a setting derived from it never leaks back
(`static final Tempo.Options RENDERER = Tempo.Options.DEFAULTS.headerBytes(1_024).strict(true)`).
A nested Trace Block takes `clock`, `lanes` and `limit` from the outer trace and honours the rest
for its subtree; what it leaves unset it inherits from the outer trace (see
[Nested Trace Blocks](#nested-trace-blocks)).

| Option | Default | Sets |
|---|---|---|
| `limit(n)` | 100,000 | Rows a trace records, all threads together, a task two; past it a record is cut off and counted (strict: throws). Between 0 and 8,388,607. A nested Trace Block keeps the outer trace's. |
| `cpu(on)` | off | Whether lane roots and the spans that ask measure thread CPU time; a nested Trace Block left unset takes the outer trace's. |
| `headerBytes(n)` | 3,000 | Byte limit of `toHeader()` and of the value `toLink()` carries; a nested Trace Block left unset takes the outer trace's. |
| `clock(supplier)` | `System::nanoTime` | The nanosecond clock of every timestamp; for tests. A nested Trace Block keeps the outer trace's. |
| `lanes(n)` | 256 | Lanes (one per thread) of one trace; a task begun on a thread past it is cut off and counted (strict: throws). A nested Trace Block keeps the outer trace's. |
| `strict(on)` | off | `AssertionError` on misuse and past either limit, no pooled handles; in a nested Trace Block, for its subtree, only ever widening (unset: as strict as the outer trace). |

### Reading a trace

`forEachSpan(visitor)` walks the stitched tree with a reused read-only `SpanView` (start,
duration, thread, queue wait, CPU, flags, phase and label, attributes);
`forEachTop(visitor)` visits the labelled phases of the root; `cutOff()` counts the records cut
off past a limit. `snapshot()` takes an immutable copy that stays readable after `release()`, for
rendering later or on another thread.

## Demos

`src/demo` holds twelve small programs that use Tempo the way an application does, graded
simple, medium and complex: a first trace, phases, failures, a limit as a safety net,
thread pools with queue wait and CPU time, metrics from totals, headers under a byte limit,
a component with its own trace used alone and as a nested Trace Block inside a request, and services with
several pools, pipelines, fan-out, deadlines and early exits. They need
nothing but the library and start no servers. Each one checks what it claims about its own
trace. See [src/demo/README.md](src/demo/README.md) for the reading order.

```
./gradlew demo                                      # the list
./gradlew -q demo -Pdemo=FirstTrace                 # one demo: its story, then its response headers
./gradlew -q demo -Pdemo=WorkerPool | tools/tempo   # the trace drawn as lanes in the terminal
```

## Headers

| Header | Method | Content |
|---|---|---|
| `Runtime` | `toRuntime(digits)` | `0.032s = 0.020s (Decode Input) + 0.012s (Rerank)`: the labelled phases of the root, in seconds |
| `Server-Timing` | `toServerTiming()` | `decode;dur=20.000, rerank;dur=11.600, total;dur=31.600`: the same phases by name, W3C, in milliseconds, shown by browser dev tools |
| `Tempo-Timing` | `toHeader()`, `toHeader(maxBytes)` | the whole tree, see below |
| `Tempo-Link` | `toLink()`, `toLink(base)` | a URL that opens the trace in Tempo Timeline |

The `Tempo-Timing` value of the quick-start request:

```
v1;w=mwn50afl;T=main:cpu-1:cpu-2;N=search:decode:rerank:load:match:join:bytes;S=00.0.ods*15o/11.0.ffk^p/12.ffk.8y8^p/13.0.2bc:6=48213/14.2bc.5v4@1~b4*5sc/14.0.438@2~p0*40g/15.2s.668^w;e=7
```

One record per span or phase, in pre-order: depth, name, start and duration (base 36, in
microseconds), then thread (`@`), queue wait (`~`), CPU time (`*`), attributes (`:`) and
flags (`^`; `p` marks a phase). The format, its error codes and its test vectors are
specified in [FORMAT.md](FORMAT.md).

**Size limits.** `toHeader()` keeps to `Options.headerBytes` (3,000 bytes by default),
`toHeader(maxBytes)` to a limit per call. A value that does not fit goes down a ladder
([FORMAT.md §7.1](FORMAT.md)) until it fits: repeated siblings fold into aggregates (failed
ones and the slowest kept), then the deepest levels go, then the attributes, then everything
below the root's children. What is left out is counted in the value (`x=`). When the timing
headers share one limit, render the others first and pass on what is left, in bytes:

```java
String runtime = t.toRuntime(3), timing = t.toServerTiming();
int left = 3000 - runtime.getBytes(UTF_8).length - timing.getBytes(UTF_8).length;
response.setHeader("Tempo-Timing", t.toHeader(left));
```

**Tempo-Link.** `toLink()` gives
`https://dualuse.github.io/tempo/#t=z.<base64url(deflate(value))>`, about 0.7 times the length
of the value. The trace travels in the URL fragment, which the browser never sends to the
server: one click in a terminal opens it, and nothing is uploaded ([FORMAT.md §9](FORMAT.md)).

**Link base, and forks.** The jar links to the viewer of the repository it was built from.
The build bakes the base into the jar (the resource `io/github/dualuse/tempo/link-base.txt`
and the manifest attribute `Tempo-Link-Base`), from the first of:

1. `-PlinkBase=URL`,
2. `GITHUB_REPOSITORY` (`owner/repo`, set by GitHub Actions): `https://<owner>.github.io/<repo>/`,
3. the git remote `origin` on github.com, for local builds of a clone,
4. `https://dualuse.github.io/tempo/`, also used by a copy of `Tempo.java` built elsewhere.

The `Release` workflow (`.github/workflows/release.yml`) builds the jar on GitHub Actions and
delivers it: a pushed tag `v<version>` attaches it to a GitHub release, and every run keeps it
as a workflow artifact. It names no owner, so a fork's release links to the fork's own viewer
without any change. The viewer is there once the fork turns on Pages (Settings → Pages,
Source: GitHub Actions) and pushes to `master` or runs the `Pages` workflow by hand. At run time,
`-Dtempo.linkBase=URL` sets the base for a JVM and `toLink(base)` for one link, for instance a
self-hosted copy of `site/index.html`.

## Command-line viewer: `tools/tempo`

`tools/tempo` reads a trace and draws it in the terminal. It is one Python file that needs
Python 3.8 or newer and nothing outside the standard library. Install it by copying it onto
your `PATH`:

```
cp tools/tempo ~/.local/bin/ && chmod +x ~/.local/bin/tempo
```

```
curl -si "$URL" | tempo                  # the Tempo-Timing line of curl -i output
pbpaste | tempo --tree                   # a value copied from a log or a terminal
tempo response.json                      # JSON with a tempo object anywhere (e.g. under "info")
tempo before.header --diff after.header  # what changed between two requests
tempo --stats traces/*.header            # p50/p95/max per path over many requests
tempo 'https://dualuse.github.io/tempo/#t=z.…'  # a Tempo-Link, as an argument
tempo --open --critical trace.header     # the same trace in the web viewer
```

**Input.** Files, stdin or link arguments, in any of these forms:

- `curl -i` output. The `Tempo-Timing:` or `Tempo-Link:` line is found case-insensitively,
  and a value that a proxy folded or a terminal wrapped over several lines is joined again.
  When one response has both headers, `Tempo-Timing` wins; a warning on stderr says when the
  link carries a different trace (and the link is used when `Tempo-Timing` is rejected).
- A bare header value starting with `v1;`, also embedded in a log line. Whitespace and line
  breaks inside the value are ignored.
- A Tempo-Link URL (anything with `#t=`, or `?t=z.…` in the query), also embedded in a log
  line or wrapped over several lines, or given directly as an argument instead of a file
  name. Several values or links in one input are several traces, as for `--stats`. A link may
  carry a second trace (`&c=`); `--diff` without `OTHER` compares with it.
- A JSON document holding a tempo object (`"v": 1` and `"spans"`) at any depth. When a
  response has both the header and such a body, the body wins, because it is not
  size-limited.

Quote a value or link you type on the command line, or pipe it: `;`, `*`, `~`, `^` and `&`
are shell syntax.

**Default view: lanes.** One row group per thread, grouped into pools by stripping a trailing
`-<digits>` from the thread name (`cpu-1`, `cpu-2` form the pool `cpu`; `Thread-N` threads
stay ungrouped). Nested spans stack into rows below their parent. A span is a bar,
`├── name ──┤`, its phases drawn inside it with the span's name in front; when a bar starts
too near the left edge for its name, the chart gets a name column. A task that queued while
its thread was still busy with earlier work of the request moves to a free row of that lane,
so its queue wait stays visible.

```
search  ·  31.600 ms  ·  2026-11-19 05:56:18.513 UTC
5 spans and 2 phases on 3 threads
                   ms 0                   10                   20                   30
                      ┬───────────────────┬────────────────────┬────────────────────┬───
main           search ├──────────────── decode ─────────────────┼─────── rerank ───────┤
                                                                ├load┤
                                                                      ├╌╌╌╌ join ╌╌╌╌╌┤
cpu
  cpu-1                                                               ░├─── match ────┤
  cpu-2                                                               ░░├─ match ─┤
  queued ≤2                                                           █▅
```

| Glyph | Meaning |
|---|---|
| `├─ name ─┤` | A span's run time, its name centred (`\|- name -\|` with `--ascii`). |
| `┼` | A phase boundary inside a span's bar; each phase's name is centred in its section. |
| `·` | Unphased time of a span that has phases. |
| `*1` | A phase too narrow for its name, named in a footnote line under the lanes. One too narrow even for that has its `*1` after its span's name; where many such follow one another, a range such as `*4–*13` stands for them. |
| `░` | Queue wait of a task, drawn dim in front of its run. |
| `├╌╌┤` | Blocking wait (join, future get), flag `w`. |
| `▚` with `×N` and `┃` | Aggregate of N folded spans over its extent; `┃` marks where the slowest one started. |
| `✗` `⊘` `▶` `∅` `!` | Failed (also red), cancelled, still open at render, never started, misuse. |
| `●` | Lane still live at render (`l=`); its records are best effort. |
| `(mixed)`, `(queued)` | Aggregates on several threads of a pool, and tasks that never ran. |
| `queued ≤N` | Per pool: how many of this request's tasks waited in the queue over time. |

The time axis is in milliseconds. The legend follows the chart, then notices for folded or
dropped spans (`x=`), live lanes (`l=`) and cut values.

**Options.**

| Option | Shows |
|---|---|
| `--tree` | Indented tree with start, queue wait, duration, self time, CPU, off-CPU and attributes; a phase is listed as `:name` under its span. |
| `--agg` | Per path: count, sum, self, min, max, wait sum, wait max, CPU; a phase is a row `span:name` with count and durations only. |
| `--pools` | Per pool, over time: this request's running and queued tasks, and the `queued`/`active` gauges recorded at submit (the pool-wide signal). A table gives tasks, threads seen, run, wait, CPU, off-CPU and peaks. |
| `--findings` | Stragglers (ending after their parent), never-started and open tasks, failures, cancellations, the longest queue waits, and off-CPU time on compute pools. |
| `--critical` | The chain that determined the end time. It walks back from the root's end, always into the child that finished last, and follows tasks to other threads instead of the blocking wait on them. On an early exit, where the wait ends while the work still runs (an aggregate, or a straggler with nothing else ending within 1 ms of the wake-up), it follows the work running at the wake-up. Each hop shows its queue wait and run time; totals per pool follow. |
| `--diff [OTHER]` | Per path, B (OTHER, a file or link) minus A (the input): Δcount, Δsum, Δself, Δwait, ΔCPU, sorted by the largest absolute change. Without OTHER, B is the `&c=` trace of the input link. |
| `--stats FILES...` | Over many traces (also several per file, such as a log): per path, the number of traces containing it, the median count, and p50/p95/max of sum, self and wait (nearest rank). |
| `--to json` | The JSON form of FORMAT.md. |
| `--to chrome` | Chrome trace events for [Perfetto](https://ui.perfetto.dev) or `chrome://tracing`: one track per thread, queue waits and phases as async slices, tasks as flow arrows. |
| `--to folded` | Collapsed stacks (`a;b;c <µs>`) for flame-graph tools. Values are self times; queue waits are left out. |
| `--to link` | The Tempo-Link URL of the trace (`z.` form; an input link's `&c=` is kept). JSON input is encoded into a header value first. |
| `--check` | Validate only. Exit status 1 on a malformed or cut value, with the error code of FORMAT.md. |
| `--threads REGEX` | Keep spans on threads whose name matches (`cpu-*` stands for a mixed aggregate). |
| `--focus PATH` | Keep the subtree at a path such as `load` or `startup/fetch`; the lanes zoom to it. |
| `--depth N` | Keep at most N levels below the root or focus. |
| `--min-ms X` | Keep spans of at least X ms, with their subtrees. |
| `--open` | Write the trace's Tempo-Link to stdout and open it in the local browser. |
| `--base URL` | The viewer for `--to link` and `--open` (also `$TEMPO_LINK_BASE`). |
| `--width N` | Output width (default: the terminal, or `$COLUMNS` when piped; at least 40). |
| `--no-color`, `--color`, `--ascii` | No colours, colours into a pipe, no Unicode glyphs. |

The filters apply to every view except the converters and `--critical`. Self time is the
duration minus the children that ran nested on the same thread, blocking waits included;
children on other threads are never subtracted. Off-CPU time is duration minus CPU time,
where CPU was measured. Colours are off when output is not a terminal, when `NO_COLOR` is
set, or when `TERM=dumb`.

**Web viewer from the terminal.** `--open` uses Python's `webbrowser` module. With `--diff`
(or an input link with `&c=`) the link holds both traces; with `--tree`, `--agg`, `--pools`,
`--critical` or `--diff` it opens on that tab. Without `--base` or `$TEMPO_LINK_BASE`, a
`tools/tempo` run from a checkout of Tempo takes the GitHub Pages site of the checkout's
remote `origin`, as the library build does, so a fork's clone opens the fork's viewer;
elsewhere the default is `https://dualuse.github.io/tempo/`. The trace stays in the URL
fragment: the CLI sends nothing anywhere, though the link ends up in the browser history.

**Layout.** Every view fits its lines to the width. The lanes and charts need at least 40
columns. Tables never cut a number: they shorten span names and paths (keeping the end of a
path), wrap attributes, and split a table that is still too wide into blocks stacked one under
the other, each repeating the path column. Below about 80 columns for `--tree`, 70 for
`--critical` and 60 for the others, their lines run over.

**Exit status.** 0 on success, 1 on malformed input (or a cut value with `--check`), 2 on a
usage error.

## Web viewer: Tempo Timeline

<https://dualuse.github.io/tempo/> is the browser viewer: one self-contained HTML file
(`site/index.html`), no build step, no network access (its content security policy is
`default-src 'none'`).

- **Paste** a `curl -i` response, a `Tempo-Timing` value, a Tempo-Link or a JSON body, or
  open a file. Add a second trace to compare.
- **Tabs:** Lanes (zoom with the wheel, pan by dragging, click a span for its details; phases
  are drawn on their span's bar, and a phase too narrow for its name shows it on hover), Tree,
  Aggregates, Pools, Findings, Critical path, Diff, and Stats over a batch.
- **Share link:** the menu copies a link holding the whole trace (and the comparison trace)
  in its fragment. Links are made from the page's own address, so a self-hosted or forked
  copy shares links to itself.
- **Export** the decoded JSON, Chrome trace events, folded stacks or the header value.
- **Demo traces** from `samples/` are built in.

To host it yourself, serve `site/index.html` anywhere and point the library at it with
`-PlinkBase`, `-Dtempo.linkBase` or `toLink(base)`. The `Pages` workflow
(`.github/workflows/pages.yml`) deploys `site/` to the repository's GitHub Pages on every push
to `master`; it names no owner or domain, so a fork deploys its own copy unchanged.

## Samples and the trace generator

`samples/` holds synthetic traces with invented names, as `Tempo-Timing` values and JSON:
a small search request, the same request with healthy and with saturated pools, a video
pipeline, a before/after pair for `--diff`, and a batch of 30 for `--stats`. See
[samples/README.md](samples/README.md).

```
tools/tempo samples/find-saturated.header
tools/tempo --critical samples/find-saturated.header
tools/tempo samples/diff/before.header --diff samples/diff/after.header
tools/tempo --stats samples/batch/*.header
```

They are produced by `tools/gen_traces.py`, a small discrete-event simulation of thread
pools (Python 3.8+, standard library only, deterministic for given arguments):

```
python3 tools/gen_traces.py --seed 3 --candidates 64 --cpu 4 --saturation 1.1   # a header value
python3 tools/gen_traces.py --mode pipeline --frames 300 --format json
python3 tools/gen_traces.py --seed 3 --link                                     # a Tempo-Link
python3 tools/gen_traces.py --samples samples                                   # rebuild samples/
```

## Benchmarks

JMH, 300-span traces where it matters; Apple M3 Max, JDK 24, 2026-11-19 and 2026-11-21. Full tables and method
in [BENCHMARKS.md](BENCHMARKS.md).

| Operation | Time | Allocation |
|---|---|---|
| one `System.nanoTime()`, for scale | 10 ns | 0 B |
| `Tempo.span(name).close()`, recorded | 37 ns | 0 B |
| the same past the limit, cut off | 29 ns | 0 B |
| a task submitted, begun and closed | 68 ns | 56 B: the task, which is also its `Future` |
| `Tempo-Timing` value, 300 spans | 15 µs | 5.3 KB, mostly the output string |

CI holds every recording operation to its allocation, and the four cost promises to their
gates, on JDK 11, 17 and 21 (`./gradlew jmhGate`): 0 B per recorded span, one object per task
plus a one-time lane setup of at most 256 B for each trace and worker thread (248 B measured,
gated like `traceLifecycle`), and a static span, cut off past the limit or recorded, at most
6.4 clock reads with 0 B. The same holds inside a nested Trace Block, where a span and an `add`
allocate nothing, a task its one object, and the nested Trace Block its one `Trace`, 104 B; a
nested Trace Block called hundreds of times in a trace, each call with a task, allocates the
`Trace` and the task per call, and costs the same at the 500th call as at the 100th. Traces of
10,000 and 100,000 spans record at 0 B per span too, and render within a gated number of bytes
per row.

## Building and testing

```
./gradlew test                                   # unit tests
./gradlew test -PtestJdk=11                      # the tests on another installed JDK
./gradlew check                                  # tests, the link-base rule and the demos
./gradlew demos                                  # every demo, with the checks of what each one shows
./gradlew jmhGate                                # the cost gate CI runs: the four cost promises
./gradlew jmh                                    # benchmarks, with -prof gc
./gradlew jcstress                               # concurrency tests (jcstress, quick mode)
./gradlew jar                                    # the jar; its Tempo-Link base follows the git remote origin
python3 tests/run_golden.py                      # format vectors, ladder and samples
python3 -m unittest tests.test_cli               # the command-line viewer
python3 -m unittest tests.test_check_private     # the private-term check
node tests/test_parser.mjs                       # the web viewer's parser
node tests/check_site_headless.mjs               # the web viewer in headless Chrome
```

Gradle needs JDK 17 or newer; the library is compiled with `--release 11`. See
[CONTRIBUTING.md](CONTRIBUTING.md) before opening a pull request.

## Licence

Apache License 2.0, see [LICENSE](LICENSE).
