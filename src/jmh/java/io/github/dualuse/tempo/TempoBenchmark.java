package io.github.dualuse.tempo;

import org.openjdk.jmh.annotations.AuxCounters;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.CompilerControl;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Control;

import java.util.List;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.Supplier;

/**
 * Recording and rendering cost. Run with {@code -prof gc} and read {@code gc.alloc.rate.norm} (B/op).
 *
 * <p>The cycling benchmarks close their trace, which hands it back to the thread's pools, and start the
 * next every {@code cycle} operations, so their B/op includes the per-trace setup divided by {@code
 * cycle}. {@link CostGate} separates the two and gates them in CI ({@code ./gradlew jmhGate}), together
 * with the times of the cost promises as ratios to {@link #baselineNanoTime()} in the same run. A render
 * counts the bytes of the String it returns in {@link Out}, so the gate holds it to nothing besides.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(1)
public class TempoBenchmark {

    static final Tempo.Name ROOT = Tempo.name("bench"), CHILD = Tempo.name("child"), KEY = Tempo.name("key"),
            RATIO = Tempo.name("ratio"), BLOCK = Tempo.name("block");
    /** Spans and tasks count against the limit; the cycling benchmarks record every one of theirs. */
    static final Tempo.Options UNLIMITED = new Tempo.Options().limit(Integer.MAX_VALUE);
    static final Runnable NOTHING = () -> { };
    static final Tempo.ThrowingRunnable<RuntimeException> BODY = () -> { };
    static final Callable<Integer> ANSWER = () -> 42;   // a cached Integer: the body allocates nothing
    static final Supplier<Integer> SUPPLY = () -> 42;

    /** A pool that runs every task at once on the submitting thread. */
    static final class Inline extends AbstractExecutorService {
        @Override public void execute(Runnable r) { r.run(); }
        @Override public void shutdown() { }
        @Override public List<Runnable> shutdownNow() { return List.of(); }
        @Override public boolean isShutdown() { return false; }
        @Override public boolean isTerminated() { return false; }
        @Override public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
    }

    static final ExecutorService EXECUTOR = Tempo.executor(new Inline(), CHILD);

    @State(Scope.Thread)
    public static class Cycling {
        @Param({"1000", "16000"})
        int cycle;
        Tempo.Trace trace;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }

        Tempo.Trace cycled() {
            if (++used == cycle) {
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                used = 0;
            }
            return trace;
        }
    }

    /**
     * Like {@link Cycling} with traces of 10,000 and 100,000 spans, whose lane grows its chunk directory
     * past the 64 chunks of 256 rows it starts with. The pooled lane keeps the grown directory for the
     * thread's next trace and the pool the chunks, so the next trace grows nothing.
     */
    @State(Scope.Thread)
    public static class Large {
        @Param({"10000", "100000"})
        int cycle;
        Tempo.Trace trace;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }

        Tempo.Trace cycled() {
            if (++used == cycle) {
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                used = 0;
            }
            return trace;
        }
    }

    /**
     * Like {@link Cycling} for an operation that takes two rows and two events, so 8000 fit a lane: a task
     * run inline takes its record at the submit and its run, and a link and its queue wait.
     */
    @State(Scope.Thread)
    public static class CyclingTwice {
        @Param({"1000", "8000"})
        int cycle;
        Tempo.Trace trace;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }

        Tempo.Trace cycled() {
            if (++used == cycle) {
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                used = 0;
            }
            return trace;
        }
    }

    /** One trace for the whole trial. */
    @State(Scope.Thread)
    public static class OneTrace {
        Tempo.Trace trace;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }
    }

    /** A trace with a limit of 0: every span and task is cut off. */
    @State(Scope.Thread)
    public static class PastLimit {
        Tempo.Trace trace;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, new Tempo.Options().limit(0));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }
    }

    /** A trace without a limit and a nested Trace Block in it with a sub-cap of 0: every span in it is cut off. */
    @State(Scope.Thread)
    public static class PastSubCap {
        Tempo.Trace trace, block;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
            block = Tempo.trace(BLOCK, new Tempo.Options().limit(0));
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            block.close();
            trace.close();
        }
    }

    /**
     * Like {@link Cycling}, with a nested Trace Block open in the trace the whole time, so every operation
     * records inside the nested Trace Block's scope.
     */
    @State(Scope.Thread)
    public static class InBlock {
        @Param({"1000", "16000"})
        int cycle;
        Tempo.Trace trace, block;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
            block = Tempo.trace(BLOCK);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            block.close();
            trace.close();
        }

        void cycle() {
            if (++used == cycle) {
                block.close();
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                block = Tempo.trace(BLOCK);
                used = 0;
            }
        }
    }

    /** Like {@link CyclingTwice}, with a nested Trace Block open in the trace the whole time: its tasks are the nested Trace Block's. */
    @State(Scope.Thread)
    public static class TwiceInBlock {
        @Param({"1000", "8000"})
        int cycle;
        Tempo.Trace trace, block;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
            block = Tempo.trace(BLOCK);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            block.close();
            trace.close();
        }

        void cycle() {
            if (++used == cycle) {
                block.close();
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                block = Tempo.trace(BLOCK);
                used = 0;
            }
        }
    }

    /**
     * A trace that calls a nested Trace Block {@code cycle} times, then the next trace. A call that writes an
     * event (an {@code add} in the nested Trace Block, which its totals read) grows the lane's events with the
     * calls, in pooled chunks; the cycles keep the per-trace setup the same at both.
     */
    @State(Scope.Thread)
    public static class Blocks {
        @Param({"100", "500"})
        int cycle;
        Tempo.Trace trace;
        int used;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }

        void cycle() {
            if (++used == cycle) {
                trace.close();
                trace = Tempo.trace(ROOT, UNLIMITED);
                used = 0;
            }
        }
    }

    @Benchmark
    public long baselineNanoTime() {
        return System.nanoTime();
    }

    /** A recorded span on the trace's handle, {@code t.span(name)}: cost promise 1 (0 B) and 4 (at most 6.4 times {@link #baselineNanoTime()}). */
    @Benchmark
    public void span(Cycling s) {
        s.cycled().span(CHILD).close();
    }

    /** {@link #span} in traces of 10,000 and 100,000 spans: a lane that grows allocates nothing per span once warm. */
    @Benchmark
    public void spanLarge(Large s) {
        s.cycled().span(CHILD).close();
    }

    /** The body form, {@code t.span(name, body)}: a recorded span around a body that does nothing. */
    @Benchmark
    public void spanBody(Cycling s) {
        s.cycled().span(CHILD, BODY);
    }

    @Benchmark
    public void spanNotInlined(Cycling s) {
        open(s.cycled()).close();
    }

    @CompilerControl(CompilerControl.Mode.DONT_INLINE)
    static Tempo.Span open(Tempo.Span parent) {
        return parent.span(CHILD);
    }

    /** One boundary: ends the previous phase and opens the next at a single clock read; returns the span. */
    @Benchmark
    public Tempo.Span phase(Cycling s) {
        return s.cycled().phase(CHILD);
    }

    /** One phase named after the fact, from the last boundary to now. */
    @Benchmark
    public Tempo.Span done(Cycling s) {
        return s.cycled().done(CHILD);
    }

    @Benchmark
    public void setLong(Cycling s) {
        s.cycled().set(KEY, 42L);
    }

    /** {@code fail()}: a flag on the span's row. */
    @Benchmark
    public Tempo.Span fail(OneTrace s) {
        return s.trace.fail();
    }

    /** {@code waiting()}: a flag on the span's row. */
    @Benchmark
    public Tempo.Span waiting(OneTrace s) {
        return s.trace.waiting();
    }

    /** Submit side of a drawn task: its record and the one {@code RunnableTask} object (cost promise 2). */
    @Benchmark
    public Tempo.Task task(CyclingTwice s) {
        s.cycled();
        return Tempo.runnable(CHILD, NOTHING);
    }

    /**
     * A drawn task run on the submitting thread (caller runs): its record at the submit, its run as a
     * child span with its queue wait, and the one {@code RunnableTask} object.
     */
    @Benchmark
    public void taskInline(CyclingTwice s) {
        s.cycled();
        Tempo.runnable(CHILD, NOTHING).run();
    }

    /**
     * A task past the limit run on the submitting thread: no row, the one {@code RunnableTask}, its wait
     * and run cut off into the totals of its name.
     */
    @Benchmark
    public void taskCutOff(PastLimit s) {
        Tempo.runnable(CHILD, NOTHING).run();
    }

    /** A drawn supplier task got on the submitting thread: one {@code SupplierTask}. */
    @Benchmark
    public Integer supplierInline(CyclingTwice s) {
        s.cycled();
        return Tempo.supplier(CHILD, SUPPLY).get();
    }

    /**
     * A submit to {@code Tempo.executor} over a pool that runs it at once: a drawn task that is also the
     * future returned, so one object (cost promise 2).
     */
    @Benchmark
    public Future<?> executorSubmit(CyclingTwice s) {
        s.cycled();
        return EXECUTOR.submit(NOTHING);
    }

    /** A callable submitted to {@code Tempo.executor}: one task, which is the future returned (cost promise 2). */
    @Benchmark
    public Future<Integer> executorCall(CyclingTwice s) {
        s.cycled();
        return EXECUTOR.submit(ANSWER);
    }

    /** A duration measured elsewhere, added to the totals of its name: {@code s.add(name, nanos)}. */
    @Benchmark
    public Tempo.Span add(OneTrace s) {
        return s.trace.add(CHILD, 1000);
    }

    /**
     * A recorded span on the handle of an open nested Trace Block: its scope is the lane's, so it costs what a
     * span outside does, 0 B in steady state.
     */
    @Benchmark
    public void spanInBlock(InBlock s) {
        s.cycle();
        s.block.span(CHILD).close();
    }

    /**
     * A nested Trace Block, opened and closed in a trace: cost promise 1 (0 B: its handle and its scope record
     * are its depth's, reset at every open) and 5 (at most 8 times {@link #baselineNanoTime()}).
     */
    @Benchmark
    public Tempo.Trace nestedTrace(Cycling s) {
        s.cycled();
        Tempo.Trace in = Tempo.trace(BLOCK);
        in.close();
        return in;
    }

    /**
     * A drawn task run inline in an open nested Trace Block: its record at the submit and its run, in its scope,
     * and the one {@code RunnableTask} object (cost promise 2).
     */
    @Benchmark
    public void taskInBlock(TwiceInBlock s) {
        s.cycle();
        Tempo.runnable(CHILD, NOTHING).run();
    }

    /**
     * A nested Trace Block called many times in one trace, each call with a drawn task run inline: the {@code
     * RunnableTask} is the call's one allocation, and its cost does not grow with the calls before it.
     */
    @Benchmark
    public Tempo.Trace blockCallWithTask(Blocks s) {
        s.cycle();
        Tempo.Trace in = Tempo.trace(BLOCK);
        Tempo.runnable(CHILD, NOTHING).run();
        in.close();
        return in;
    }

    /**
     * {@code add} in a nested Trace Block called many times: the duration is an event on the lane, attached to
     * the nested Trace Block's row, in the lane's pooled chunks, so the call allocates nothing.
     */
    @Benchmark
    public Tempo.Trace addInBlock(Blocks s) {
        s.cycle();
        Tempo.Trace in = Tempo.trace(BLOCK);
        in.add(CHILD, 1000);
        in.close();
        return in;
    }

    /**
     * A nested Trace Block called many times in one trace, each call reading its own total before it ends:
     * the read covers its rows and events on its lane, not the trace's, so it costs the same however many
     * calls came before, and allocates only the {@code Total} it returns.
     */
    @Benchmark
    public Tempo.Total blockTotal(Blocks s) {
        s.cycle();
        Tempo.Trace in = Tempo.trace(BLOCK);
        in.span(CHILD).close();
        Tempo.Total total = in.total(CHILD);
        in.close();
        return total;
    }

    /**
     * Cost promise 3: a span in a trace past its limit, cut off: two clock reads and an update of the totals
     * of its name, 0 B, at most 6.4 times {@link #baselineNanoTime()}.
     */
    @Benchmark
    public void spanCutOff(PastLimit s) {
        s.trace.span(CHILD).close();
    }

    /** Cost promise 3 past a sub-cap: a span in a nested Trace Block whose own limit is spent, cut off as {@link #spanCutOff}. */
    @Benchmark
    public void spanSubCapCutOff(PastSubCap s) {
        s.block.span(CHILD).close();
    }

    /** One read of the calling thread's CPU time, as taken at lane roots and nested Trace Blocks. */
    @Benchmark
    public long cpuTime() {
        return Tempo.Cpu.now();
    }

    /**
     * Tasks across threads: {@code submit} creates a task per op and passes it through a ring to {@code
     * work}, which runs it on its own thread, as a pool thread would. A group op is one of either side, so
     * the group's B/op is half the bytes per task. The submit side starts a new trace every {@code cycle}
     * tasks, so the worker sets up its lane of each trace once; the gate solves that per-trace setup out
     * of the two cycle lengths, as for the cycling benchmarks, and holds it to a ceiling of its own.
     */
    @State(Scope.Group)
    public static class Pipe {
        static final int SIZE = 16;
        @Param({"1000", "8000"})
        int cycle;
        final AtomicReferenceArray<Tempo.RunnableTask> ring = new AtomicReferenceArray<>(SIZE);
        long put, take; // each used by one side only
        Tempo.Trace trace;
        int used;

        /** The submit side: the trace of the next task, a new one every {@code cycle} tasks. */
        Tempo.Trace cycled() {
            if (trace == null || ++used == cycle) {
                if (trace != null) {
                    trace.close();
                }
                trace = Tempo.trace(ROOT, UNLIMITED);
                used = 0;
            }
            return trace;
        }

        void put(Tempo.RunnableTask h, Control c) {
            int i = (int) (put & (SIZE - 1));
            while (ring.get(i) != null) if (c.stopMeasurement) return;
            ring.lazySet(i, h);
            put++;
        }

        Tempo.RunnableTask take(Control c) {
            int i = (int) (take & (SIZE - 1));
            Tempo.RunnableTask h;
            while ((h = ring.get(i)) == null) if (c.stopMeasurement) return null;
            ring.lazySet(i, null);
            take++;
            return h;
        }

    }

    /** A drawn task, queued and run on the worker: 80 B, the one {@code RunnableTask} (cost promise 2). */
    @Benchmark
    @Group("across")
    public void submit(Pipe p, Control c) {
        p.cycled();
        p.put(Tempo.runnable(CHILD, NOTHING), c);
    }

    @Benchmark
    @Group("across")
    public void work(Pipe p, Control c) {
        Tempo.RunnableTask h = p.take(c);
        if (h != null) h.run();
    }

    /**
     * The String a render returned, counted per render (a walk counts as a render of nothing): {@link
     * CostGate} takes its size off the bytes the render allocated, so the gate holds a render to nothing
     * besides its result. Reset by JMH before each iteration.
     */
    @State(Scope.Thread)
    @AuxCounters(AuxCounters.Type.EVENTS)
    public static class Out {
        /** The bytes of the Strings returned, 64-bit JVM with compressed oops, Latin-1 (every value here is ASCII). */
        public long resultBytes;
        public long renders;

        String count(String value) {
            resultBytes += 24 + (16 + value.length() + 7 & ~7); // the String, then its byte[]
            renders++;
            return value;
        }

        /** A walk, which returns nothing. */
        void walked() { renders++; }
    }

    /** What a walk of {@code forEachSpan} adds up, so the walk is not taken away. */
    static long walked;
    static final Tempo.SpanVisitor WALK = v -> walked += v.durationNanos();

    /**
     * Fills {@code t} like a request: two phases on the root and {@code rows / 10} spans of 9 children each,
     * a long attribute on every third child and a double on every fifth.
     */
    static void fill(Tempo.Trace t, int rows) {
        t.phase(CHILD);
        for (int i = 0; i < rows / 10; i++) {
            if (i == rows / 20) t.phase(KEY);
            try (Tempo.Span parent = t.span(CHILD)) {
                for (int j = 0; j < 9; j++) {
                    Tempo.Span c = parent.span(j % 2 == 0 ? CHILD : KEY);
                    if (j % 3 == 0) c.set(KEY, 1000L * i + j);
                    if (j % 5 == 0) c.set(RATIO, i / 7.0);
                    c.close();
                }
            }
        }
    }

    /**
     * A trace of 300 spans to render ({@link #fill}). The header limit is raised so the whole value is
     * written. It stays open until the trial ends: a render happens on the trace's thread before it closes.
     */
    @State(Scope.Thread)
    public static class Rendered {
        Tempo.Trace trace;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, new Tempo.Options().headerBytes(1 << 16));
            fill(trace, 300);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }
    }

    /** {@code Trace.toHeader()}, the whole value: cost promise 6, its String only. */
    @Benchmark
    public String toHeader(Rendered s, Out o) {
        return o.count(s.trace.toHeader());
    }

    /**
     * The same value under 1,000 bytes: the encoder, then the ladder of FORMAT.md §7.1, whose first fold
     * (the root's 30 children, the largest group) fits; its String only.
     */
    @Benchmark
    public String toHeaderLadder(Rendered s, Out o) {
        return o.count(s.trace.toHeader(1000));
    }

    /** {@code Trace.toLink()}: the value deflated and encoded into the viewer's URL; its String only. */
    @Benchmark
    public String toLink(Rendered s, Out o) {
        return o.count(s.trace.toLink());
    }

    /** {@code Trace.toRuntime(3)}: the root's phases in seconds; its String only. */
    @Benchmark
    public String toRuntime(Rendered s, Out o) {
        return o.count(s.trace.toRuntime(3));
    }

    /** {@code Trace.toServerTiming()}: the root's phases in milliseconds; its String only. */
    @Benchmark
    public String toServerTiming(Rendered s, Out o) {
        return o.count(s.trace.toServerTiming());
    }

    /** {@code Trace.forEachSpan}: a walk of the trace with the thread's reused view, 0 B. */
    @Benchmark
    public void forEachSpan(Rendered s, Out o) {
        s.trace.forEachSpan(WALK);
        o.walked();
    }

    /**
     * A trace of 10,000 and 100,000 rows ({@link #fill}), open as {@link Rendered}'s. Unlimited, so every span
     * is a row; the default header limit of 3,000 bytes, so {@link #toHeaderLarge} goes down the ladder.
     */
    @State(Scope.Thread)
    public static class RenderedLarge {
        @Param({"10000", "100000"})
        int rows;
        Tempo.Trace trace;

        @Setup(Level.Trial)
        public void setUp() {
            trace = Tempo.trace(ROOT, UNLIMITED);
            fill(trace, rows);
        }

        @TearDown(Level.Trial)
        public void tearDown() {
            trace.close();
        }
    }

    /**
     * {@code Trace.toHeader()} of a large trace: the encoder's whole value, and the ladder of FORMAT.md §7.1
     * down to 3,000 bytes, its String only. Its time grows with the rows, not faster.
     */
    @Benchmark
    public String toHeaderLarge(RenderedLarge s, Out o) {
        return o.count(s.trace.toHeader());
    }

    /** {@code Trace.toLink()} of a large trace: the header's value, deflated and encoded; its String only. */
    @Benchmark
    public String toLinkLarge(RenderedLarge s, Out o) {
        return o.count(s.trace.toLink());
    }

    /** {@code Trace.toRuntime(3)} of a large trace; its String only. */
    @Benchmark
    public String toRuntimeLarge(RenderedLarge s, Out o) {
        return o.count(s.trace.toRuntime(3));
    }

    /** {@code Trace.toServerTiming()} of a large trace; its String only. */
    @Benchmark
    public String toServerTimingLarge(RenderedLarge s, Out o) {
        return o.count(s.trace.toServerTiming());
    }

    /** {@code Trace.forEachSpan} of a large trace, 0 B. */
    @Benchmark
    public void forEachSpanLarge(RenderedLarge s, Out o) {
        s.trace.forEachSpan(WALK);
        o.walked();
    }

    /** A root trace started and closed on a warm thread: cost promise 1, 0 B (its context, lane and handle are pooled). */
    @Benchmark
    public void traceLifecycle() {
        Tempo.Trace t = Tempo.trace(ROOT, UNLIMITED);
        t.close();
    }
}
