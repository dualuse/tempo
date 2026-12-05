# Tempo

Tempo is a small phase-profiling library for Java. It records where the time of one request
or job goes (nested spans, the phases of a span, work handed to thread pools with its queue
wait) cheaply enough to stay switched on in production. It renders the result as response
headers or as a link that opens the trace in a web viewer.

- **One source file**, `Tempo.java`, Java 11 or newer, no runtime dependencies.
- **No allocation while recording.** Spans go into per-thread primitive buffers, their handles
  are recycled per depth, and a trace's buffers go back to the thread's pools when it closes. A
  span costs about 32 ns (two clock reads), drawn or cut off past the limit; a trace started and
  closed allocates nothing once the thread is warm; a task allocates one object, itself; and a
  render allocates only the String it returns. See [BENCHMARKS.md](BENCHMARKS.md).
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

Pre-release. The recording API, the wire format v1, the JSON form and both viewers are complete
and tested; the API may still change before 1.0. There is no Maven Central artifact yet: take the
jar from a GitHub release, build it (`./gradlew jar`) or copy
`src/main/java/io/github/dualuse/tempo/Tempo.java` into your source tree.

## Quick start

```java
import io.github.dualuse.tempo.Tempo;

static final ExecutorService MATCH = Tempo.executor(pool, "match");   // every submit is a "match" task
static final Tempo.Options SEARCH = Tempo.Options.DEFAULTS.cpu(true); // CPU time per task, off by default

Response search(Request request) throws Exception {
  try (Tempo.Trace t = Tempo.trace("search", SEARCH)) {
    t.phase("decode");                                // a phase: a section of the root's own timeline
    Query q = decode(request.body());
    t.phase("rerank");                                // ends decode and starts rerank at one clock read
    try (Tempo.Span s = t.span("load")) {             // a child of the root
      s.set("bytes", load(q));
    }
    List<Future<Score>> scores = new ArrayList<>();
    for (Candidate c : candidates) scores.add(MATCH.submit(() -> match(q, c)));   // queued here, run there
    try (Tempo.Span join = t.span("join").waiting()) { // a blocking wait
      for (Future<Score> f : scores) f.get();
    }
    t.done();                                         // ends rerank
    return new Response(scores)
        .header("Runtime", t.toRuntime(3))            // 0.032s = 0.020s (decode) + 0.012s (rerank)
        .header("Server-Timing", t.toServerTiming())
        .header("Tempo-Timing", t.toHeader());        // the whole tree, see FORMAT.md
  }                                                   // the close hands the trace back to the thread's pools
}
```

`Tempo.trace` opens a trace on the calling thread and returns its handle; `t.span(name)` opens a
child of it. Code further down that is handed no handle opens a trace of its own: inside a trace that
is a nested Trace Block of it (see [Nested Trace Blocks](#nested-trace-blocks)), so a component is
instrumented the same way whether it runs alone or inside a request. No method needs a trace or a
span as a parameter. Recording never throws into the caller: misuse (a handle used on the wrong
thread or after its close, a span left open) is healed and counted, and `Options.strict(true)` turns
it into an `AssertionError` for tests.

## The model

**A trace is recorded on its thread.** Each thread has one lane per trace it takes part in: a stack
of primitive buffers (rows and events in pooled chunks) and the depth of its innermost open span. A
trace is recorded, rendered and closed on the thread that opened it, its owner. Tasks (runnable,
supplier, executor) are the only bridge from other threads: each records on a lane of the thread that
runs it.

**Handles.** `Tempo.trace(...)` returns a `Tempo.Trace`, and `span(...)` a `Tempo.Span`. A handle
addresses its own row, so `parent.set(...)` while a child is open reaches the parent. Each depth of a
lane has one handle, recycled at close: a span opened at depth *d* takes that depth's handle, and the
next span opened there takes it again. So the thread's pool is bounded by the depth, never by the
size of the trace, and opening a span needs no lookup.

**Close releases.** Closing a trace ends its root and any span still open at that instant, and hands
its context, lanes, chunks and handles back to the thread's pools; nothing else frees it. Render a
trace while it is open, or in its `Options.onClose` consumer, which runs as it closes, while it still
reads. A handle kept past its close is stale, and a task still running when its trace closes records
nothing.

**Stale handles.** A call through a handle after its close is ignored and counted as misuse. Once its
depth was opened again, the handle belongs to the new span, and a stale call reaches that span
undetected. Strict mode gives every span a handle of its own until the trace closes, so a stale use
throws, in the trace and after its close; the thread's next strict trace lends those handles again,
so a handle kept into it acts on that trace's span undetected:

```java
try (Tempo.Span a = t.span("a")) { }
try (Tempo.Span b = t.span("b")) {    // the same handle as a
  a.set("k", 1);                      // lands on b; strict mode: AssertionError
}
```

Keep a handle inside the block of code that opened it.

### Traces and spans

`Tempo.trace(name)` starts a trace on the calling thread; `Tempo.trace(name, options)` takes
`Options`. The `Trace` is the trace's root span. It starts the moment `trace` is entered, at 0 in
every reading of the trace, so Tempo's own setup is part of the root's time (and of the totals of
`Runtime` and `Server-Timing`) as time no child covers, never hidden.

Try-with-resources is the usual form; `t.span(name, body)` is the compact one for a lambda:

```java
try (Tempo.Trace t = Tempo.trace("import")) {
  try (Tempo.Span s = t.span("parse")) {        // closed on every path out of the block
    s.set("bytes", body.length);
    parse(body);
  }
  t.span("validate", () -> { validate(request); });   // a span around a block
  Plan p = t.span("plan", () -> plan(request));        // the same, with a value
  t.span("render", this::render);                      // a void method reference
}
```

The body form picks its overload by the lambda: a block without a value runs as a runnable, a value
expression as a supplier, whose value comes back. A value-returning call written as a statement lambda
(`list.add(x)`) takes the supplier form, and its value is discarded. A throw from the body flags the
span failed and is rethrown unwrapped, checked exceptions included. Built with `-Xlint`, a
try-with-resources whose span is not used inside the block warns (`try`);
`@SuppressWarnings("try")` on the method silences it, or the body form avoids it.

**Names.** `Tempo.name("parse")` interns a name. Kept in a `static final` field and passed instead
of the string, it is the fast path, with no lookup per span. Every method that takes a `Name` also
takes a `String`, looked up in the same global table. Names are constants; dynamic data belongs in
attributes. Past 4,096 names made from strings, a new string maps to `<other>`, counted as misuse.
`t.span("")` opens an unnamed span, labelled only by its phases.

**Where a span opens.** `s.span(name)` opens under `s`. If other spans are still open above `s`,
they are closed first, flagged healed, and the misuse is counted.

**The limit.** Every span, phase, nested Trace Block and task is recorded as a row and counts in the
totals of its name (`t.total(name)`). Nothing is folded while recording: what a header or a link
carries is decided when it is rendered, by its byte limit (see [Headers](#headers)).

A trace records at most `Options.limit(n)` rows (100,000 by default; all threads together, the root
not counted, a task two: its record at the submit and its run). The limit is a safety net against a
runaway trace, not a sampling rate. Past it a span, phase or task is cut off with everything under
it: it is not drawn, still counts in the totals of its name (a task with its queue wait), and is
counted as dropped in the header's `x=`. Cutting off changes what is drawn, never what `total`
returns. In strict mode a record past the limit throws an `AssertionError` instead.

```java
static final Tempo.Options IMPORT = Tempo.Options.DEFAULTS.limit(20_000)   // a safety net for this job
    .onClose(Tempo.Printer.DEFAULT.to(log::info));                         // import: 0.412s; 1,234 spans cut off at the limit of 20,000

try (Tempo.Trace t = Tempo.trace("import", IMPORT)) {
  for (Row row : rows) {
    try (Tempo.Span s = t.span("row")) {             // a row within the limit; always in t.total("row")
      s.set("cells", row.size());
      convert(row);
    }
  }
  t.span("commit", () -> { commit(rows); });         // past the limit too: cut off, still in t.total("commit")
}
```

A span past the limit costs its two clock reads and an update of the totals of its name, and writes
no row. The limit is spent in the order records open, so a span that opens after a hot loop has spent
it is cut off too, with its children and the tasks submitted under it. Threads take the limit in
batches of up to 64 rows and give back what they hold as they go idle, so a trace with several busy
threads may record a few rows fewer than its limit.

**The lane limit.** A trace has up to `Options.lanes(n)` lanes, one per thread (256 by default). A
pool of platform threads stays far below it; with a thread per task (virtual threads) a task begun or
cancelled on a thread past it is cut off too: counted as dropped, and in the totals of its name with
its queue wait and its body's run. That body runs outside any trace, so what opens in it is neither
drawn nor counted. In strict mode the begin or cancel throws instead, after completing the task's
future.

**The depth cap.** A thread holds at most 35 records of a trace open at once, the trace's root or the
task its lane began with included, and those of nested Trace Blocks too. A span, task or nested Trace
Block opened while 35 are open is dropped: not drawn, not cut off but counted as dropped (`x=`), and,
unlike a record cut off, not in the totals of its name (a task begun there keeps its queue wait). Real
code rarely nests that deep; recursion can.

**CPU time.** Thread CPU time is off by default. With `Options.cpu(true)` it is measured for the
trace's root and each nested Trace Block that has it on, and for every task on a pool thread (each a
lane root); a record cut off past the limit measures none. The first CPU read in a JVM sets the clock
up, which takes milliseconds: a trace pays it on the thread that starts it, in the root's time, never
in a task's queue wait. A task reads its start as soon as it wins its begin, before it sets up its
thread's lane or reads its CPU time, so its queue wait is time in the queue only.

### Phases

A phase is a named section of its span's own timeline. It is not the parent of anything: spans
opened during a phase stay children of the span, and may cross phase boundaries.

```java
try (Tempo.Trace t = Tempo.trace("boot"); Tempo.Span s = t.span("startup")) {
  s.phase("init");                                   // starts now
  init();
  s.phase("loading");                                // ends init and starts loading at one clock read
  try (Tempo.Span f = s.span("fetch")) {             // a child of startup, not of loading
    fetch();
    s.phase("warm-up");                              // fetch runs on across the boundary
    warmUp();
  }
}                                                    // closing the span ends warm-up
```

It is drawn like this (`tools/tempo --ascii --width 72`): the phases on their span's bar, with the
span's name in front of it. Here the span starts with the trace, so its name stands in a name column
left of the time axis.

```
                     ms 0                 10                20
                        +-----------------+-----------------+-----------
main                    |-------------------- boot --------------------|
                startup |init-|------ loading ------|---- warm-up ----|
                                     |------- fetch --------|
```

- `s.phase(name)` starts a phase at its call and returns the span; the time before the first phase,
  and after `done()`, is unphased time of the span (dotted in the terminal, a lighter fill in Tempo
  Timeline). A phase right after a phase shares one clock read.
- `s.done()` ends the open phase; no phase opens in its place.
- `s.done(name)` ends the open phase, which must be `name`. With another phase open, that one ends
  anyway under its own name, flagged, and the misuse is counted (strict mode throws). With no phase
  open, it names the stretch since the last boundary, as a stopwatch does:

  ```java
  try (Tempo.Trace t = Tempo.trace("export")) {
    read();
    t.done("read");                                  // the time since the trace's start
    transform();
    t.done("transform");                             // the time since the last boundary
  }
  ```

- The `Runtime` and `Server-Timing` headers list the phases of the trace's root by name, as in the
  quick start.

Phases are rows, as spans are, and count towards the totals of their name, also when cut off past the
limit. The viewers report a phase's own start and duration only: no self time, no children.

### Time measured elsewhere

`s.add(name, nanos)` adds one occurrence of `name` lasting `nanos`, measured elsewhere, to the
trace's totals; no span is drawn. Any thread may call it, also after `s` closed, until its depth
opens again. The only lanes are threads: there are no named or pseudo-lanes.

### Tasks and thread pools

Work submitted on one thread to run on another is a task. It records its queue wait (from the
submit to its begin) and its run, as a span on the thread that ran it. Like a span, a task is always
counted, its run time and queue wait in the totals of its name, and recorded within the limit, as two
rows: its record at the submit and its run. Past the limit a task is cut off with all that opens in
it, wherever it runs.

The simplest way to make tasks is an executor:

```java
static final ExecutorService MATCH = Tempo.executor(pool, "match");

Future<Score> f = MATCH.submit(() -> match(q, c));   // a "match" task under the innermost open span
```

Every submit becomes a task of the executor's name, handed to `pool.execute`. The task is itself the
`Future` that `submit` returns, so a submit allocates one object; `invokeAll` and `invokeAny` make one
task per element, each recorded once. A submit the pool refuses is recorded as rejected, and the
`RejectedExecutionException` is thrown on. A null pool throws `NullPointerException`.

Without such an executor, `Tempo.runnable` and `Tempo.supplier` make the task where the work is
submitted. Each is the `Runnable` or `Supplier` itself, and a runnable task is also its own `Future`:

```java
Tempo.RunnableTask index = Tempo.runnable("index", () -> index(doc));
pool.execute(index);                                 // index is also the Future
CompletableFuture<Page> page = CompletableFuture.supplyAsync(Tempo.supplier("render", () -> render(doc)), pool);
```

A task's parent is the innermost open span of the thread that made it. One that runs on the
submitting thread (caller runs) becomes a plain child. `set` and `fail` on a task apply to its record
at the submit. A task submitted to `Tempo.executor` goes in as it is, under its own name, and is the
future returned; a `Callable` goes through `submit`. A task's body runs at most once through `run()`,
as a `FutureTask`'s; a second `get()` of a supplier task is misuse and calls the body again,
unrecorded. A null body is misuse and does nothing. The body runs in the task's span; code in it that
is handed no handle opens a trace of its own, a nested Trace Block under that span.

**Hand-written workers.** A worker that takes work from a queue of its own gets it as tasks: the
code that queues the work makes a `Tempo.runnable` there, and the worker calls its `run()`, which
begins it, ends its queue wait and joins the trace on the worker's thread:

```java
queue.add(Tempo.runnable("parse", () -> parse(doc)));   // where the work is queued

Runnable job = queue.take();                            // on the worker
job.run();                                              // a task cancelled first does not run
```

**Cancelling and early exits.** Begin and cancel race for a task, and exactly one of them wins,
inside a trace or not, with no lock and no help from the executor. `task.cancel()` returns `true` when
the body will not run; the task is then recorded as cancelled before it began (flag `c`, no run time).
`Future.cancel` on a task cancels the task first; once the body runs, it acts as `FutureTask.cancel`
does, and the task's span is marked cancelled. So an early exit is:

```java
for (Future<Score> f : scores) f.cancel(false);     // the tasks not begun never run
```

A task neither begun nor cancelled when the trace renders shows as never started (`n`). A task that
begins after its trace closed runs its body and records nothing.

### Attributes and flags

```java
try (Tempo.Span q = t.span("query")) {
  try {
    Rows rows = query();
    q.set("rows", rows.size()).set("ratio", rows.hitRatio());   // long and double attributes
  } catch (TimeoutException e) {
    q.fail();                                        // inside the block: the span is still open
    throw e;
  }
}
```

`set`, `fail()` and `waiting()` act on an open span. Try-with-resources closes the span before its
own catch block runs, so a catch that flags the span goes inside the block, as above, or the body
form flags it on a throw. A call after close is ignored and counted as misuse. A span cut off past
the limit has no row: it keeps no attributes and no flags. `waiting()` marks a blocking wait (a join,
a `take`, a `get`), which the viewers draw apart from run time and follow across threads on the
critical path.

### Totals

A trace keeps, per name, the count, sum, minimum and maximum of everything timed under that name:
spans, phases, nested Trace Blocks, tasks and `add`, and the queue waits of its tasks. The numbers are
the same whether the trace drew the spans and tasks or cut them off past the limit. Two cases differ
(see [The limit](#traces-and-spans)): a task past the lane limit counts only its queue wait and its
body's run, and a record past the depth cap counts not at all.

```java
Tempo.Total m = t.total("match");    // count(), sum(), mean(), min(), max(), waitSum(), waitMax()
log.info("match: {} tasks, {} ns mean, {} ns longest queue wait", m.count(), m.mean(), m.waitMax());
```

A total is read on the trace's thread while it is open, or in its `onClose` consumer. It reads the
lanes in place and allocates only the `Total` it returns.

### Reporting on close: `Options.onClose` and `Tempo.Printer`

`Options.onClose(consumer)` runs the consumer with the trace's handle when the trace closes, on its
thread, while it still reads: render it, read its totals, log it. Configured once into a constant,
it costs nothing at the call site, so a method that used to start and log a stopwatch only opens a
trace:

```java
static final Tempo.Options PRINTED = Tempo.Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT);
static final Tempo.Options LINKED = Tempo.Options.DEFAULTS.onClose(
    Tempo.Printer.DEFAULT.to(log::info).form(Tempo.Printer.Form.LINK));

Image decode(byte[] in) {
  try (Tempo.Trace t = Tempo.trace("decode", PRINTED)) {   // prints "decode: 0.0042s = ..." as it closes
    return codec.decode(in);
  }
}
```

`Tempo.Printer` is an immutable `Consumer<Trace>` that writes one line per trace: the trace's name,
`": "`, and the trace in one of four forms. `Printer.DEFAULT` writes `toRuntime(-1)` to `System.err`;
`to(Consumer<String>)` sets the target, `digits(int)` the decimals, and `form(Printer.Form)` picks
`RUNTIME`, `SERVER_TIMING`, `LINK` or `HEADER`. The `RUNTIME` line ends with what was cut off, if
anything: `; 1,234 spans cut off at the limit of 100,000` (spans, phases, nested Trace Blocks and
tasks alike) and `; 3 tasks cut off at the limit of 256 lanes`, the numbers grouped by commas whatever
the locale.

A consumer applies only to the trace whose own `Options` set it, a nested Trace Block included, and
is never inherited. A consumer per call needs `Options` built per call (one object), or a render
before the close inside the try block. A throwing consumer counts as misuse; strict mode throws once
the close has completed.

### Nested Trace Blocks

A larger piece of functionality inside a service (an index rebuild, a thumbnail renderer, a report
generator: what once had a stopwatch of its own) starts its own trace and reads its own numbers. It
does not need to know whether it runs alone or inside a request. Alone, its `Tempo.trace` is a trace
like any other. Opened on a thread that has a trace open, it joins that trace as a subtree, a nested
Trace Block, under the innermost open span, and still works for its subtree exactly as if it were
top-level:

```java
static final Tempo.Options RENDERER = Tempo.Options.DEFAULTS.headerBytes(1_024)
    .onClose(t -> log.info("render: {}, {} decodes", t.toRuntime(3), t.total("decode").count()));

void renderAll(List<Picture> pictures) throws Exception {
  try (Tempo.Trace in = Tempo.trace("render", RENDERER)) {   // a trace alone, a nested Trace Block in a request
    for (Picture p : pictures) {
      try (Tempo.Span d = in.span("decode")) {
        decode(p);
      }
    }
    for (Future<?> f : scaleAll(pictures)) f.get();          // tasks through Tempo.executor(pool, "scale")
  }
}
```

- **Cost.** A nested Trace Block takes its depth's handle and a scope record of its depth, both
  pooled: opening and closing one allocates nothing and costs about two spans.
- **Reporting.** `toRuntime`, `toServerTiming`, `toHeader`, `toLink`, `forEachSpan` and its `onClose`
  report on the nested Trace Block's subtree, with times from its start. Its phases are its own.
- **Totals.** `in.total(name)` counts the nested Trace Block's subtree only, its tasks on other
  threads included, computed when it is read, so recording pays nothing for it. The read is as large
  as the nested Trace Block, not the request. The request's `total` still counts everything.
- **Tasks** belong, with everything in them, to the scope they were submitted from, wherever they
  run: a task of the nested Trace Block counts in it also when it runs on a pool thread, or inline
  inside another one. A task that begins after its nested Trace Block closed counts in the request.
  Its spans are drawn where it was submitted.
- **Options.** A nested Trace Block's own `Options` may set `cpu`, `headerBytes`, `limit` and
  `onClose`. `limit` is a sub-cap on the rows of its subtree, its own row not counted, on top of the
  request's limit: past it a record in it is cut off as past the request's limit, which still holds,
  and counts as dropped in the `x=` of both. `cpu`, `headerBytes` and `limit` carry into the nested
  Trace Blocks below and into its tasks unless they set their own; `onClose` applies only to the one
  that set it. Every other option (`strict`, `clock`, `lanes`, `fresh`) is the request's: a nested
  `strict` is ignored.
- **Outer handles.** While a nested Trace Block is open, a handle from outside it records nothing: a
  span opened on it records nothing and returns an inert handle, and `set`, `fail`, `waiting` and
  `phase` on it are ignored, each counted as misuse (strict: throws). `close()` on an outer handle is
  the exception: it closes the nested Trace Blocks left open above it first, firing their `onClose`
  and counting one misuse each, so a leaked nested Trace Block never pins its request.
- **Reads.** A nested Trace Block reads on its own thread until its depth opens again or the request
  closes; its row stays, as the request draws it.

```java
try (Tempo.Trace t = Tempo.trace("request")) {
  try (Tempo.Trace n = Tempo.trace("decode")) {      // nested
    t.span("x");                                     // blocked: records nothing, misuse counted
    try (Tempo.Span a = n.span("a")) {
      n.span("b").close();                           // heals: closes a first, misuse counted
    }
  }
}
```

A nested Trace Block opened past the limit or its enclosing sub-cap, or inside a span or task cut
off, is cut off with all it opens: it draws nothing, its report is the fallback with its wall time and
what it cut off, and its totals still count.

**A trace left open on a pooled thread.** The next trace on that thread would nest into it. Two
guards: close every trace where it always runs (a try block around the method, or a listener that
runs at the end of every request), and start the trace at a request boundary with
`Options.fresh()`. A fresh trace first closes whatever is still open on its thread, firing its
`onClose` consumers, counts each one closed as misuse of the new trace ("stale trace closed"), and
then starts a new root. Strict mode throws once it closed them, without starting the new trace, so
nothing is left open on the thread.

### Handles, misuse and strict mode

A `Span` handle belongs to the thread that opened it and to its span while that is open (see [The
model](#the-model)). `elapsedNanos()` and `add` keep working after close, until the depth opens again;
every other call after close is misuse.

Misuse, such as a handle used on another thread or after close, a span opened under one with others
open above it, an outer handle used while a nested Trace Block is open, or a `done(name)` that names
another phase, is healed and counted, and the record is flagged `m` where there is one. Outside strict
mode Tempo never throws, but for `Tempo.executor` over a null pool (`NullPointerException`); a task
cancelled before it began still throws `CancellationException` from `get()`, as its `Future` does,
since it has no result. `Options.strict(true)` throws an `AssertionError` at the offending call
instead, and at a record past the limit or the lane limit, and gives every span a handle of its own
until the trace closes, so a stale use throws in that trace and after its close (the thread's next
strict trace lends the handles again): use it in tests.

### Options

`Options` are immutable: every setter returns a new `Options` with that one setting changed, so a
constant configured once is safe to share, and a setting derived from it never leaks back
(`static final Tempo.Options RENDERER = Tempo.Options.DEFAULTS.headerBytes(1_024)`).

| Option | Default | Sets |
|---|---|---|
| `limit(n)` | 100,000 | Rows a trace records, all threads together, a task two; past it a record is cut off and counted (strict: throws). Between 0 and 8,388,607. On a nested Trace Block, a sub-cap on its subtree. |
| `cpu(on)` | off | Whether lane roots and nested Trace Blocks measure thread CPU time; a nested Trace Block left unset takes the enclosing one's. |
| `headerBytes(n)` | 3,000 | Byte limit of `toHeader()` and of the value `toLink()` carries; a nested Trace Block left unset takes the enclosing one's. |
| `onClose(consumer)` | none | Runs as the trace (or the nested Trace Block) closes, while it reads; never inherited. See `Tempo.Printer`. |
| `clock(supplier)` | `System::nanoTime` | The nanosecond clock of every timestamp; for tests. The request's. |
| `lanes(n)` | 256 | Lanes (one per thread) of one trace; a task begun on a thread past it is cut off and counted (strict: throws). The request's. |
| `strict(on)` | off | `AssertionError` on misuse and past either limit, a handle per span. The request's; a nested one is ignored. |
| `fresh()` | off | Starts a new root even where a trace is open on the thread, closing what is open there first (misuse). For the boundary of a request on a pooled thread. |

### Reading a trace

A trace is read on its thread while it is open, or in its `onClose` consumer; a nested Trace Block
also after its close, until its depth opens again or the request closes. A read on another thread or
after that is misuse and returns an empty result. `forEachSpan(visitor)` walks the
stitched tree with a reused read-only `SpanView` (start, duration, thread, queue wait, CPU, flags,
phase, attributes) and allocates nothing; `total(name)` reads the totals of a name. The renders are
listed under [Headers](#headers); each allocates only the String it returns.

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
| `Runtime` | `toRuntime(digits)` | `0.032s = 0.020s (decode) + 0.012s (rerank)`: the phases of the root by name, in seconds |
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

JMH on an Apple M2 Ultra, JDK 21, 2026-12-05. Full tables and method in [BENCHMARKS.md](BENCHMARKS.md).

| Operation | Time | Allocation |
|---|---|---|
| one `System.nanoTime()`, for scale | 9.6 ns | 0 B |
| `t.span(name).close()`, recorded | 32 ns | 0 B |
| the same past the limit, cut off | 29 ns | 0 B |
| a nested `Tempo.trace`, opened and closed | 58 ns | 0 B |
| a root trace started and closed | 101 ns | 0 B |
| a task submitted, begun and closed | 77 ns | 80 B: the task, which is also its `Future` |
| `Tempo-Timing` value, 300 spans | 17 µs | its String only |

CI holds the six cost promises to their gates on JDK 11, 17 and 21 (`./gradlew jmhGate`): 0 B once
warm for a span, a phase, an attribute, a flag, an `add`, a span cut off, a nested trace and a root
trace's start and close, also in traces of 100,000 spans; one object per task; a span cut off past the
limit or a sub-cap and a recorded span each at most 6.4 clock reads; a nested trace at most 8; and a
render that allocates only its result String, for a small trace and for traces of 10,000 and 100,000
rows, with `forEachSpan` allocating nothing. A nested Trace Block called hundreds of times in a trace
costs the same at the 500th call as at the 100th.

## Building and testing

```
./gradlew test                                   # unit tests
./gradlew test -PtestJdk=11                      # the tests on another installed JDK
./gradlew check                                  # tests, the link-base rule and the demos
./gradlew demos                                  # every demo, with the checks of what each one shows
./gradlew jmhGate                                # the cost gate CI runs: the six cost promises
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
