package io.github.dualuse.tempo;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.AbstractExecutorService;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.DoubleConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import java.util.zip.Deflater;

/**
 * Phase profiling for request-shaped work.
 *
 * <p>A {@link Trace} records a tree of {@link Span}s into per-thread primitive buffers. Code opens spans
 * with static calls, and they assemble themselves under the thread's innermost open span.
 *
 * <pre>{@code
 * static final Tempo.Name DECODE = Tempo.name("decode");
 *
 * try (Tempo.Trace t = Tempo.trace("GET /search")) {
 *     try (Tempo.Span s = Tempo.span(DECODE)) {
 *         s.set("bytes", image.length);
 *     }
 *     response.header("Tempo-Timing", t.toHeader()); // before the close: the close hands the trace back to the pools
 * }
 * }</pre>
 *
 * <p><b>Close.</b> Closing a trace's root ends it: its context, lanes, chunks and handles go back to
 * pools of the thread, so a trace started and closed on a warm thread allocates nothing. Render it before,
 * or in its {@link Options#onClose} consumer, which runs as it closes while it still reads (a {@link
 * Printer} writes one line). A handle used after its trace closed is stale; a task still running then
 * records nothing.
 *
 * <p><b>Limit.</b> Every span, phase and task is timed and counts in the totals of its name ({@link
 * Trace#total}). It is drawn while the trace is within its limit of rows ({@link Options#limit(int)}, by
 * default 100,000), a safety net against runaway traces; past it, a span, phase or task is cut off with
 * everything under it: not drawn, but still counted in the totals, a task with its queue wait, and
 * counted as cut off ({@link Trace#cutOff()}). A task begun or cancelled on a thread past the trace's limit
 * of lanes ({@link Options#lanes(int)}) is cut off too, but counts in the totals only with its queue wait
 * and its body's run (none for {@link Task#tryBegin()}), not with what opens in it. In strict mode a record
 * past either limit throws instead. A span, task or nested Trace Block opened while 35 records of the trace
 * are open on its thread (the depth cap) is dropped: not drawn, not cut off, and not in the totals but for
 * a task's queue wait.
 *
 * <p><b>Handles.</b> A {@link Span} is a handle that only its lane's owner thread may use. Each depth of
 * a thread's lane has one handle, recycled at close: a span opened at depth <i>d</i> takes that depth's
 * handle, and the next span opened there takes it again. So {@code set}, {@code fail} and {@code phase}
 * after close are ignored and counted as misuse, while a handle kept past its close and used after its
 * depth was reopened acts on the new span, undetected: keep a handle inside the code block that opened
 * it. In {@link Options#strict strict mode} every span has a handle of its own until the trace closes,
 * so each such use throws.
 *
 * <p><b>Misuse.</b> Recording never throws into the caller. Misuse (a null name, a call on a closed,
 * foreign or stale handle, a span closed out of order, a second begin) is healed and counted; with
 * {@link Options#strict} it throws an {@link AssertionError} at the call instead. The one exception is
 * {@link #executor} over a null pool. Outside a trace every span is the no-op {@link #NOOP}; after
 * its trace's close every read through its handles is empty, and never throws but in strict mode.
 *
 * <p><b>Cost.</b> A span, drawn or cut off, allocates nothing once warm; a task allocates itself (see
 * CONTRIBUTING.md, "Four cost promises").
 *
 * <p>Work for another thread is a {@link Task}: {@link #runnable}, {@link #callable} or {@link
 * #supplier} where it is submitted, or a {@link #executor} that makes one of every submit; it records its
 * queue wait. A trace started inside another one is a nested Trace Block (see {@link Trace}). Build
 * with {@code -Xlint} and a span opened by try-with-resources but not used in its try block warns; {@code
 * @SuppressWarnings("try")} silences it, or {@link #run} and {@link #call} are the compact form.
 */
public final class Tempo {

    // Row flag bits (16-bit column). RETRO: a phase named after the fact (done(name) with none open), which
    // the render puts before the spans that started with it.
    static final int PHASE = 1, RETRO = 1 << 1, HANDOFF = 1 << 2, WAIT = 1 << 3, FAILED = 1 << 4,
            CANCELLED = 1 << 5, HEALED = 1 << 6, MISUSE = 1 << 7, TASK = 1 << 9,
            UNRUN = 1 << 10; // UNRUN: a task cancelled before it began

    // Event kinds, in the low KIND_BITS of an event's key; the rest is a Name id for attributes. ADD and
    // ADD_WAIT: an occurrence or a queue wait that only the totals read (Lane#occur), their key packing the
    // name, then two depths, each + 1 in DEPTH_BITS: the scope's entry and the entry the event is anchored at.
    static final int KIND_BITS = 4, KIND_MASK = (1 << KIND_BITS) - 1,
            XPARENT = 1, QWAIT = 2, CPU = 3, ATTR_LONG = 4, ATTR_DOUBLE = 5, ADD = 7, ADD_WAIT = 8,
            DEPTH_BITS = 6, ADD_NAMES = 1 << (32 - KIND_BITS - 2 * DEPTH_BITS);

    /** The key of an ADD or ADD_WAIT event of name {@code id} ({@code < ADD_NAMES}), with depths {@code high} and {@code low} from -1. */
    static int addKey(int kind, int id, int high, int low) {
        return ((id << DEPTH_BITS | high + 1) << DEPTH_BITS | low + 1) << KIND_BITS | kind;
    }

    /** The name id of an ADD or ADD_WAIT event's key. */
    static int addName(int key) { return key >>> KIND_BITS + 2 * DEPTH_BITS; }

    /**
     * Whether an ADD or ADD_WAIT event with key {@code key} counts for the nested Trace Block cut off at
     * depth {@code d} of the event's lane, written while it was open: whether it is one of the nested Trace
     * Blocks cut off between the event's anchor and its scope's entry.
     */
    static boolean addIn(int key, int d) {
        int low = (key >>> KIND_BITS & (1 << DEPTH_BITS) - 1) - 1, high = (key >>> KIND_BITS + DEPTH_BITS & (1 << DEPTH_BITS) - 1) - 1;
        return low < d && d <= high;
    }

    /** Adds an ADD (an occurrence) or ADD_WAIT (a queue wait) event's {@code nanos} to {@code sums} ({@link Totals#sums()}). */
    static void added(int key, long nanos, long[] sums) {
        if ((key & KIND_MASK) == ADD) Totals.occurrence(sums, nanos);
        else Totals.waited(sums, nanos);
    }

    static final LongSupplier SYSTEM_CLOCK = System::nanoTime;

    static final ThreadLocal<ThreadSlot> SLOT = ThreadLocal.withInitial(ThreadSlot::new);

    /**
     * The handle that records nothing. Every method on it returns at once; never {@code null}. It is also
     * what a span opened through a handle under a nested Trace Block returns (see {@link Trace}).
     */
    public static final Trace NOOP = new Trace(null, 0);

    private Tempo() {}

    /**
     * Interns a name. Keep the result in a {@code static final}: it is the fast path, with no lookup per
     * span. {@code ""} is the name of an unnamed span, {@code null} maps to {@code ?}. Every method that
     * takes a {@code Name} also takes a {@code String}, which it looks up in the same global table.
     */
    public static Name name(String literal) { return Name.intern(literal, false); }

    /** Starts a trace whose root span is opened on the calling thread; see {@link #trace(Name, Options)}. */
    public static Trace trace(Name name) { return trace(name, null); }

    /** Like {@link #trace(Name)}, the name looked up as for {@link #span(String)}. */
    public static Trace trace(String name) { return trace(name, null); }

    /**
     * Starts a trace whose root span is opened on the calling thread; the {@code Trace} is that span. The
     * clock is read first, before anything else (not even a class Tempo loads on first use): that reading
     * is the trace's zero point and the root's start, so all of Tempo's setup is counted in the root's time.
     * On a thread inside a trace already it opens a nested Trace Block of that trace instead (see {@link
     * Trace}). A trace left open on a pool thread takes in every later trace there: close each one.
     */
    public static Trace trace(Name name, Options options) {
        Options o = options == null ? Options.DEFAULTS : options;
        return Trace.open(name, null, o, o.clock.getAsLong());
    }

    /** Like {@link #trace(Name, Options)}, the name looked up as for {@link #span(String)}. */
    public static Trace trace(String name, Options options) {
        Options o = options == null ? Options.DEFAULTS : options;
        return Trace.open(null, name, o, o.clock.getAsLong());
    }

    /** Opens a span under the calling thread's innermost open span. */
    public static Span span(Name name) {
        Lane l = SLOT.get().current;
        return l != null ? l.openSpan(name, 0) : NOOP;
    }

    /** Like {@link #span(Name)}, the name looked up (and added, up to 4,096, then {@code <other>}) globally. */
    public static Span span(String name) {
        Lane l = SLOT.get().current;
        return l != null ? l.openSpan(name) : NOOP;
    }

    /** An unnamed span, labelled only by its phases: {@link #span(Name)} with the name {@code ""}. */
    public static Span span() { return span(Name.EMPTY); }

    /** Runs {@code body} inside a {@link #span(Name)}; a throwable flags the span failed and is rethrown unwrapped. */
    public static <E extends Exception> void run(Name name, ThrowingRunnable<E> body) throws E { run(span(name), body); }

    /** Like {@link #run(Name, ThrowingRunnable)}, the name looked up as for {@link #span(String)}. */
    public static <E extends Exception> void run(String name, ThrowingRunnable<E> body) throws E { run(span(name), body); }

    /** Like {@link #run(Name, ThrowingRunnable)} for a body with a result. */
    public static <T, E extends Exception> T call(Name name, ThrowingSupplier<T, E> body) throws E { return call(span(name), body); }

    /** Like {@link #call(Name, ThrowingSupplier)}, the name looked up as for {@link #span(String)}. */
    public static <T, E extends Exception> T call(String name, ThrowingSupplier<T, E> body) throws E { return call(span(name), body); }

    /** The body of {@link #run(Name, ThrowingRunnable)} and its overloads, on the span {@code s} they opened. */
    private static <E extends Exception> void run(Span s, ThrowingRunnable<E> body) throws E {
        try {
            body.run();
        } catch (Throwable t) {
            s.fail();
            throw t;
        } finally {
            s.close();
        }
    }

    /** The body of {@link #call(Name, ThrowingSupplier)} and its overloads, on the span {@code s} they opened. */
    private static <T, E extends Exception> T call(Span s, ThrowingSupplier<T, E> body) throws E {
        try {
            return body.get();
        } catch (Throwable t) {
            s.fail();
            throw t;
        } finally {
            s.close();
        }
    }

    /** The calling thread's innermost open span, as in {@code Tempo.current().set("hits", n)}; a phase is none. */
    public static Span current() {
        Lane l = SLOT.get().current;
        return l == null ? NOOP : l.handles[l.depth - 1];
    }

    /** A task without a body, which a hand-written worker begins with {@link Task#tryBegin()}; see {@link Task}. */
    public static Task task(Name name) { return new Task(name, null, 0); }

    /** Like {@link #task(Name)}, the name looked up as for {@link #span(String)}. */
    public static Task task(String name) { return new Task(null, name, 0); }

    /**
     * A task that runs {@code body}, and the {@link java.util.concurrent.Future} of it: hand it to an
     * executor ({@code execute}, or {@code submit}, which wraps it) where it runs. Its parent is the
     * calling thread's innermost open span, and its queue wait starts now; see {@link Task}. A null body
     * does nothing.
     */
    public static RunnableTask runnable(Name name, Runnable body) { return new RunnableTask(name, null, body, 0); }

    /** Like {@link #runnable(Name, Runnable)}, the name looked up as for {@link #span(String)}. */
    public static RunnableTask runnable(String name, Runnable body) { return new RunnableTask(null, name, body, 0); }

    /** Like {@link #runnable(Name, Runnable)} for a body with a result. */
    public static <V> CallableTask<V> callable(Name name, Callable<V> body) { return new CallTask<>(name, null, body, 0); }

    /** Like {@link #callable(Name, Callable)}, the name looked up as for {@link #span(String)}. */
    public static <V> CallableTask<V> callable(String name, Callable<V> body) { return new CallTask<>(null, name, body, 0); }

    /** Like {@link #runnable(Name, Runnable)} for a {@link Supplier} ({@code CompletableFuture.supplyAsync}). */
    public static <V> SupplierTask<V> supplier(Name name, Supplier<V> body) { return new SupplierTask<>(name, null, body); }

    /** Like {@link #supplier(Name, Supplier)}, the name looked up as for {@link #span(String)}. */
    public static <V> SupplierTask<V> supplier(String name, Supplier<V> body) { return new SupplierTask<>(null, name, body); }

    /**
     * An executor over {@code pool} whose every submit is a task of {@code name} ({@link #runnable},
     * {@link #callable}) under the submitting thread's innermost open span. The task is handed to {@code
     * pool.execute} and is itself the {@link java.util.concurrent.Future} that {@code submit} returns.
     * {@code invokeAll} and {@code invokeAny} make one task per element, each recorded once ({@code
     * invokeAny} also hands the pool a small runner per task). {@code Future.cancel} cancels the task
     * first: the body of a task that has not begun never runs. A submit that {@code pool} refuses is
     * recorded as rejected, and the {@link RejectedExecutionException} is thrown on. A task made by {@link
     * #runnable} or {@link #callable} goes in as it is, under its own name. Shutting down shuts {@code pool}
     * down.
     *
     * <pre>{@code
     * ExecutorService match = Tempo.executor(pool, "match");
     * Future<Hit> f = match.submit(() -> score(query)); // a "match" task under the current span
     * }</pre>
     *
     * @throws NullPointerException if {@code pool} is null
     */
    public static ExecutorService executor(ExecutorService pool, Name name) {
        return new TaskExecutor(Objects.requireNonNull(pool, "pool"), name);
    }

    /** Like {@link #executor(ExecutorService, Name)}; the name is added to the global table if new. */
    public static ExecutorService executor(ExecutorService pool, String name) {
        return new TaskExecutor(Objects.requireNonNull(pool, "pool"), name == null ? null : Name.intern(name, false));
    }

    /** Thread CPU time, in a holder of its own: without {@code java.management} every read is -1 (not measured). */
    static final class Cpu {
        private static final java.lang.management.ThreadMXBean BEAN = bean();

        private static java.lang.management.ThreadMXBean bean() {
            try {
                java.lang.management.ThreadMXBean b = java.lang.management.ManagementFactory.getThreadMXBean();
                return b.isCurrentThreadCpuTimeSupported() ? b : null;
            } catch (Throwable missing) { // NoClassDefFoundError without java.management
                return null;
            }
        }

        /** CPU nanoseconds of the calling thread, or -1 if not measured. */
        static long now() {
            java.lang.management.ThreadMXBean b = BEAN;
            return b != null && b.isThreadCpuTimeEnabled() ? b.getCurrentThreadCpuTime() : -1;
        }
    }

    // ---------------------------------------------------------------------------------------------

    /** An interned span or attribute name. Names are constants; dynamic data belongs in attributes. */
    public static final class Name {
        static final int DYNAMIC_CAP = 4096;
        static int dynamicCap = DYNAMIC_CAP; // guarded by TABLE; lowered by tests only
        private static final ConcurrentHashMap<String, Name> TABLE = new ConcurrentHashMap<>();
        private static volatile Name[] byId = new Name[256];
        private static int size, dynamicSize; // guarded by TABLE
        static final Name UNKNOWN = intern("?", false), OTHER = intern("<other>", false), EMPTY = create("");

        public final int id;
        final String text;

        private Name(int id, String text) {
            this.id = id;
            this.text = text;
        }

        /** Dynamic names (the {@code String} overloads) map to {@code <other>} once the table is at the cap. */
        static Name intern(String text, boolean dynamic) {
            if (text == null) return UNKNOWN;
            Name n = TABLE.get(text);
            if (n != null) return n;
            synchronized (TABLE) {
                n = TABLE.get(text);
                if (n != null) return n;
                if (dynamic && dynamicSize >= dynamicCap) return OTHER;
                if (dynamic) dynamicSize++;
                return create(text);
            }
        }

        private static Name create(String text) {
            synchronized (TABLE) {
                Name[] t = byId;
                if (size == t.length) t = Arrays.copyOf(t, size * 2);
                Name n = t[size] = new Name(size, text);
                size++;
                byId = t;
                TABLE.put(text, n);
                return n;
            }
        }

        /** The name if it is in the table, without adding it; null otherwise and for {@code null}. */
        static Name find(String text) { return text == null ? null : TABLE.get(text); }

        /** Lets {@code more} new dynamic names in from now on; returns the cap to restore. Tests only. */
        static int capDynamic(int more) {
            synchronized (TABLE) {
                int old = dynamicCap;
                dynamicCap = Math.min(old, dynamicSize + more);
                return old;
            }
        }

        static void restoreCap(int cap) {
            synchronized (TABLE) {
                dynamicCap = cap;
            }
        }

        /** Whether {@code n}, interned from {@code text} by a {@code String} overload, stands for another name. */
        static boolean overflowed(Name n, String text) { return n == OTHER && !OTHER.text.equals(text); }

        static Name byId(int id) { return byId[id]; }

        @Override public String toString() { return text; }
    }

    /**
     * Settings for one trace, read once at {@link Tempo#trace(Name, Options)}. Immutable: every setter
     * returns a copy with that one setting changed, so a constant configured once is safe to share, and a
     * setting derived from it never leaks back:
     *
     * <pre>{@code
     * static final Tempo.Options COMPONENT = Tempo.Options.DEFAULTS.headerBytes(1024).strict(true);
     * static final Tempo.Options DEBUG = COMPONENT.cpu(true); // COMPONENT still takes the trace's CPU setting
     * }</pre>
     *
     * A nested Trace Block (see {@link Trace}) takes {@code clock}, {@code lanes} and {@code strict} from the
     * trace, and the trace's limit holds for it too. Its own {@code limit} is a sub-cap on the rows of its
     * subtree on top of that; its {@code cpu} and {@code headerBytes} hold for its subtree and its tasks.
     * What it leaves unset of these three it takes from the enclosing trace or nested Trace Block.
     */
    public static final class Options {
        /** The defaults, what a trace takes without {@code Options}: derive a configuration from it. */
        public static final Options DEFAULTS = new Options();
        // Bits of `set`: the settings given by a setter, which a nested Trace Block takes instead of the outer trace's.
        static final int HEADER_BYTES = 1, CPU = 1 << 1, LIMIT = 1 << 2, ON_CLOSE = 1 << 3;
        /** The largest {@link #limit(int)}: a task's row at its submit is kept in 23 bits. */
        static final int MAX_LIMIT = (1 << 23) - 1;

        final int limit, headerBytes, lanes;
        final boolean cpu, strict;
        final LongSupplier clock, cpuClock; // cpuClock: tests only; null reads the thread's CPU time
        final LongSupplier wallClock;       // tests only
        final int set;                      // HEADER_BYTES, CPU, LIMIT, ON_CLOSE: given by a setter
        final Consumer<? super Trace> onClose; // the trace's own, never inherited
        final boolean fresh;                // closes what is open on the thread first; see fresh()

        /** The defaults: a limit of 100,000 rows, 3,000 header bytes, 256 lanes, no CPU time, lenient. */
        public Options() { this(100_000, 3000, 256, false, false, SYSTEM_CLOCK, null, System::currentTimeMillis, 0, null, false); }

        private Options(int limit, int headerBytes, int lanes, boolean cpu, boolean strict, LongSupplier clock,
                LongSupplier cpuClock, LongSupplier wallClock, int set, Consumer<? super Trace> onClose, boolean fresh) {
            this.limit = limit;
            this.headerBytes = headerBytes;
            this.lanes = lanes;
            this.cpu = cpu;
            this.strict = strict;
            this.clock = clock;
            this.cpuClock = cpuClock;
            this.wallClock = wallClock;
            this.set = set;
            this.onClose = onClose;
            this.fresh = fresh;
        }

        /** Whether setting {@code bit} was given by a setter. */
        boolean isSet(int bit) { return (set & bit) != 0; }

        /**
         * Rows recorded per trace, all lanes together and the root not counted, default 100,000, between 0
         * and 8,388,607: a safety net, not a sampling rate. A span, phase, nested Trace Block or task is a row,
         * a task two (its record at the submit and its run). Past the limit a span, phase, nested Trace Block
         * or task is cut off with everything under it: not drawn, but counted in the totals of its name (a
         * task with its queue wait) and as cut off ({@link Trace#cutOff()}, {@code x=} on the wire). With
         * {@link #strict} the record past the limit throws instead. Lanes take the limit in batches of {@code
         * min(64, max(1, limit / 1024))} rows and give back what they hold when they go idle, so a trace may
         * record fewer rows than its limit while a lane holds a batch. Attributes are kept while the lane they
         * are written on holds fewer than 8 events per row and 8,192 besides; past that a {@code set} is
         * dropped and counted as dropped ({@code x=}). On a nested Trace Block it is a sub-cap on the rows of
         * its subtree, its own row not counted: past it a record in it is cut off as past the trace's limit,
         * which still holds.
         */
        public Options limit(int rows) {
            return new Options(Math.max(0, Math.min(MAX_LIMIT, rows)), headerBytes, lanes, cpu, strict, clock, cpuClock, wallClock,
                    set | LIMIT, onClose, fresh);
        }

        /**
         * Thread CPU time, off by default. With {@code true} it is measured for the trace's root and each
         * drawn nested Trace Block's, for every drawn task begun on another thread (a lane root), and for the
         * drawn spans that ask with {@link Span#cpu()}; see {@link SpanView#cpuNanos()}. A record cut off past
         * the limit measures none. The first read in a JVM sets the clock up (it
         * loads the management bean: milliseconds); a trace that measures CPU pays it on the thread that
         * starts it, in the root's time, so no task's queue wait or run time ever includes it.
         */
        public Options cpu(boolean on) {
            return new Options(limit, headerBytes, lanes, on, strict, clock, cpuClock, wallClock, set | CPU, onClose, fresh);
        }

        /** A fake CPU clock for tests, read on the calling thread like the real one; -1 is "not measured". */
        Options cpuClock(LongSupplier cpuNanos) {
            return new Options(limit, headerBytes, lanes, cpu, strict, clock, cpuNanos, wallClock, set, onClose, fresh);
        }

        /** A fake wall clock in epoch milliseconds for tests, read once when the trace starts. */
        Options wallClock(LongSupplier millis) {
            return new Options(limit, headerBytes, lanes, cpu, strict, clock, cpuClock, millis, set, onClose, fresh);
        }

        /** Byte limit of {@link Trace#toHeader()} and of the value {@link Trace#toLink()} carries; default 3000. */
        public Options headerBytes(int max) {
            return new Options(limit, Math.max(0, max), lanes, cpu, strict, clock, cpuClock, wallClock,
                    set | HEADER_BYTES, onClose, fresh);
        }

        /** Nanosecond clock for every timestamp of the trace; default {@code System::nanoTime}. For tests. */
        public Options clock(LongSupplier nanoClock) {
            return new Options(limit, headerBytes, lanes, cpu, strict, nanoClock == null ? SYSTEM_CLOCK : nanoClock,
                    cpuClock, wallClock, set, onClose, fresh);
        }

        /**
         * Lanes of one trace, the root's included; default 256, at least 1. A lane is one thread's record of
         * the trace, so a pool of platform threads stays far below the limit; with a thread per task (virtual
         * threads) a task begun or cancelled on a thread past it is cut off, like a record past the {@link
         * #limit(int) limit}: not drawn, but counted as cut off ({@link Trace#cutOff()}, {@code x=}) and in the
         * totals of its name with its queue wait and, if it has a body, the body's run. The body runs outside
         * any trace, so what opens in it is neither drawn nor counted, also on a thread inside another trace;
         * the run of a task begun with {@link Task#tryBegin()} is not counted, and what the worker opens before
         * it closes the task's span stays in whatever trace the thread is in. With {@link #strict} the begin or
         * cancel throws instead, after completing a task's future: with the throwable at a begin, as cancelled
         * at a cancel.
         */
        public Options lanes(int max) {
            return new Options(limit, headerBytes, Math.max(1, max), cpu, strict, clock, cpuClock, wallClock, set, onClose, fresh);
        }

        /**
         * Throws {@link AssertionError} at the offending call on misuse, and at a record past the {@link
         * #limit(int) limit} or the {@link #lanes(int) lane limit}. Set by the trace; a nested Trace Block's is ignored.
         */
        public Options strict(boolean on) {
            return new Options(limit, headerBytes, lanes, cpu, on, clock, cpuClock, wallClock, set, onClose, fresh);
        }

        /**
         * Runs {@code consumer} with the trace's handle when the trace closes, on its thread, while it is still
         * readable: render it there ({@link Printer}). Of a nested Trace Block, when it closes; never inherited
         * by the nested Trace Blocks in it. A throwable from it is misuse, thrown in strict mode once the trace
         * has closed. Null runs nothing. Built once into a constant, it costs nothing at the call site:
         *
         * <pre>{@code
         * static final Tempo.Options PRINTED = Tempo.Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT);
         * }</pre>
         */
        public Options onClose(Consumer<? super Trace> consumer) {
            return new Options(limit, headerBytes, lanes, cpu, strict, clock, cpuClock, wallClock, set | ON_CLOSE, consumer, fresh);
        }

        /**
         * A trace that starts as a new root even where one is open on the thread, for the boundary of a
         * request on a pooled thread: what is still open there, traces and the tasks run on the thread, is
         * closed first, healed, and counted as misuse of the new trace ("stale trace closed"); strict mode
         * throws once the new trace is open. Read only where a trace starts; a nested Trace Block ignores it.
         */
        public Options fresh() { return new Options(limit, headerBytes, lanes, cpu, strict, clock, cpuClock, wallClock, set, onClose, true); }
    }

    /** The VarHandles of the static initializers: Context's initializer must not start Tempo's. */
    static final class Handles {
        /** Of the elements of a {@code long[]}. */
        static final VarHandle LONGS = MethodHandles.arrayElementVarHandle(long[].class);

        /** Of field {@code name} of {@code owner}, of type {@code type}; a lookup that fails stops the initializer. */
        static VarHandle field(Class<?> owner, String name, Class<?> type) {
            try {
                return MethodHandles.lookup().findVarHandle(owner, name, type);
            } catch (ReflectiveOperationException e) {
                throw new ExceptionInInitializerError(e);
            }
        }
    }

    /**
     * Per-trace settings, counters and the lane registry; lanes and tasks reference this, not the {@link Trace}.
     * Pooled by its owner thread ({@link ThreadSlot#takeContext}): every start gives it a new {@link #gen}, and
     * a close sets it to 0, so whatever a straggler (a task still running on another thread) does with an
     * earlier gen is refused: the registry, the credits and the lost tasks are checked against it, and the
     * root's record ({@link #scope}) carries it as its stamp.
     */
    static final class Context {
        private static final AtomicLong IDS = new AtomicLong();
        private static final VarHandle CREDITS = Handles.field(Context.class, "credits", long.class),
                MISUSES = Handles.field(Context.class, "misuses", long.class),
                READERS = Handles.field(Context.class, "readers", int.class);
        private static final long COUNT = 0x7FFF_FFFFL, STRICT = 1L << 31; // of misuses

        static final Context NONE = new Context();

        volatile long gen;  // the trace's since its start, unique in the JVM; 0 once closed, -1 for NONE
        long epoch, wall;   // wall: epoch milliseconds at the start
        LongSupplier clock, cpuClock;
        int maxLanes, limit, batch; // batch: the rows a lane takes of the limit at a time
        boolean strict;
        boolean closing;    // owner: the onClose consumers of its root run
        /** The trace's own scope record, where every nested Trace Block's chain ({@link Scope#up}) ends; its stamp is the gen. */
        Scope scope;
        Context link;       // the next context in its slot's pool
        // (int) gen << 32 | STRICT if strict | count, via MISUSES: an add for an earlier trace finds the tag changed
        @SuppressWarnings("unused") private volatile long misuses;
        // Readers on threads other than the closer's inside the lanes (Trace#enterRead); the close waits for them
        @SuppressWarnings("unused") private volatile int readers;
        // Registry, guarded by this: the lanes by id, count of them; a lane registers only under the gen it was taken for
        private volatile Lane[] byId;
        private volatile int count;
        // The rows of the limit not handed out to a lane, (int) gen << 32 | rows: a straggler's take or refund fails
        @SuppressWarnings("unused") private volatile long credits;
        private long[] lost;            // guarded by this: (laneId << 32 | row, submit) of handoffs whose task has no record
        private int lostCount;

        /** A context to {@link #start}; also {@link #NONE}'s. */
        Context() {
            gen = -1;
            // Not Tempo.SYSTEM_CLOCK: this runs in Context's class initializer, which must not start Tempo's,
            // or Tempo.NOOP would be built while Context.NONE is still null.
            clock = System::nanoTime;
            scope = new Scope();
        }

        /** Tests: a context started now, on the calling thread. */
        Context(Options o) {
            this();
            start(o, o.clock.getAsLong());
        }

        /**
         * Owner: starts the trace of options {@code o} in this context, new or pooled, with a new gen; {@code
         * zero} is the clock read as {@link Tempo#trace} was entered, the zero point and the root's start.
         */
        void start(Options o, long zero) {
            long g = IDS.incrementAndGet();
            Scope r = scope;
            if (!r.quiet()) scope = r = new Scope(); // a straggler is inside the root's record of the last trace
            epoch = zero;
            wall = o.wallClock.getAsLong();
            clock = o.clock;
            cpuClock = o.cpuClock;
            maxLanes = o.lanes;
            limit = o.limit;
            batch = Math.min(64, Math.max(1, limit / 1024));
            strict = o.strict;
            closing = false;
            MISUSES.setVolatile(this, (long) (int) g << 32 | (o.strict ? STRICT : 0));
            synchronized (this) {
                Lane[] a = byId;
                if (a != null) Arrays.fill(a, 0, Math.min(count, a.length), null);
                count = 0;
                lostCount = 0;
                gen = g;
            }
            CREDITS.setVolatile(this, (long) (int) g << 32 | limit);
            r.root(o, g);
        }

        long now() { return clock.getAsLong() - epoch; }

        long cpuNow() { return cpuClock == null ? Cpu.now() : cpuClock.getAsLong(); }

        /** Whether the trace of gen {@code g} is this context's and still open. Any thread. */
        boolean live(long g) { return gen == g; }

        /** {@code MISUSE} if {@link #nameOf(Name, String)} of {@code given} and {@code text} healed into {@code n}, else 0. */
        static int nameFlags(Name given, String text, Name n) { return (text != null ? Name.overflowed(n, text) : given == null) ? MISUSE : 0; }

        /** Counts a misuse in whatever trace this context serves now; strict mode throws. {@link #NONE}'s. */
        void misuse(String what) {
            add(0, true, 1);
            if (strict) throw new AssertionError("Tempo misuse: " + what);
        }

        /**
         * Counts a misuse in the trace of gen {@code g}, strict mode throws: on any thread, also once that trace
         * has closed, until this context starts another one. Then it is dropped: a task still running on another
         * thread (a straggler), or a handle kept past its trace, never counts or throws in the trace after.
         */
        void misuse(long g, String what) { if (misused(g, 1)) throw new AssertionError("Tempo misuse: " + what); }

        /** Counts {@code n} misuses as {@link #misuse(long, String)} does, without throwing; whether they counted in a strict trace. */
        boolean misused(long g, int n) {
            long v = add(g, false, n); // one CAS checks the gen's tag and adds: a start in between changes the tag
            return v != NOT_COUNTED && (v & STRICT) != 0;
        }

        private static final long NOT_COUNTED = -1;

        /**
         * Adds {@code n} misuses, saturating, to the trace whose gen's tag is {@code g}'s ({@code any}: whatever
         * trace's); the word before, or {@link #NOT_COUNTED} if the tag differs.
         */
        private long add(long g, boolean any, int n) {
            for (;;) {
                long v = (long) MISUSES.getVolatile(this);
                if (!any && (int) (v >>> 32) != (int) g) return NOT_COUNTED;
                long tag = v & ~COUNT; // never NOT_COUNTED: its COUNT bits are clear
                if (MISUSES.compareAndSet(this, v, tag | Math.min(COUNT, (v & COUNT) + n))) return tag;
            }
        }

        /** Counts {@code n} misuses without throwing, in the trace it serves now. Owner thread. */
        void misused(int n) { add(0, true, n); }

        /** The misuses counted so far. */
        int misuses() { return (int) ((long) MISUSES.getVolatile(this) & COUNT); }

        /**
         * The name of a {@code String} parameter, interned; past the cap {@code <other>} (misuse in the trace of
         * gen {@code g}, see {@link #misuse(long, String)}); null stays null.
         */
        Name nameOf(String text, long g) {
            if (text == null) return null;
            Name n = Name.intern(text, true);
            if (Name.overflowed(n, text)) misuse(g, "name table full: " + Name.DYNAMIC_CAP + " names from strings");
            return n;
        }

        /** The name given as {@code given} or, if not null, as {@code text}; null is misuse, recorded as {@code ?}. */
        Name nameOf(Name given, String text, long g) {
            Name n = text != null ? nameOf(text, g) : given;
            return n != null ? n : unnamed(g);
        }

        /** A null name: misuse in the trace of gen {@code g}, recorded as {@code ?}. */
        Name unnamed(long g) {
            misuse(g, "null name");
            return Name.UNKNOWN;
        }

        /** The id of attribute key {@code key}; null is misuse in the trace of gen {@code g}, recorded as {@code ?}. */
        int attrKey(Name key, long g) {
            if (key != null) return key.id;
            misuse(g, "null attribute key");
            return Name.UNKNOWN.id;
        }

        /**
         * Any thread: enters a read of the lanes of the trace of gen {@code g}, which its close waits for before
         * it retires them (a nested Trace Block on a task's lane reads lanes its trace's owner closes); false,
         * and not entered, once that trace has closed. Dekker with {@link #close()}: either the reader sees the
         * gen gone, or the close sees the reader.
         */
        boolean enterRead(long g) {
            READERS.getAndAdd(this, 1);
            if (gen == g) return true;
            READERS.getAndAdd(this, -1);
            return false;
        }

        /** Leaves a read entered with {@link #enterRead}. */
        void exitRead() { READERS.getAndAdd(this, -1); }

        static AssertionError printerThrew(Throwable t) { return new AssertionError("Tempo misuse: a printer threw " + t, t); }

        /** The lanes registered. */
        int count() { return count; }

        boolean full() { return count >= maxLanes; }

        /** Adds a lane taken for gen {@code g} to the registry; null past the lane limit, or once that trace has closed. */
        Lane register(Lane lane, long g) {
            synchronized (this) {
                int n = count;
                if (gen != g || g <= 0 || n >= maxLanes) return null;
                Lane[] a = byId;
                if (a == null || n == a.length) byId = a = Arrays.copyOf(a == null ? new Lane[0] : a, Math.max(8, 2 * n));
                lane.id = n;
                a[n] = lane;
                count = n + 1;
            }
            return lane;
        }

        /** Tests: {@link #register(Lane, long)} under the lane's gen. */
        Lane register(Lane lane) { return register(lane, lane.gen); }

        /**
         * A task lane of {@code owner} for gen {@code g} whose root is closed; called by the owner, which alone
         * writes depth. A lane's fields are read between two reads of its state: a lane retired and taken again
         * meanwhile (pooled) changes its state, and is passed over.
         */
        Lane idleLane(Thread owner, long g) {
            Lane[] a = byId;
            for (int k = 0, n = Math.min(count, a == null ? 0 : a.length); k < n; k++) {
                Lane l = a[k];
                if (l == null) continue;
                int st = l.state();
                if ((st & Lane.KIND) != Lane.RETIRED && l.owner == owner && l.id != 0 && l.gen == g && l.depth == 0 && l.state() == st) return l;
            }
            return null;
        }

        /** The registry, by id; for tests and the copies they take. */
        Lane[] lanesById() {
            synchronized (this) {
                return byId == null ? new Lane[0] : Arrays.copyOf(byId, count);
            }
        }

        /** The lane of id {@code id}, or null. Owner, while open. */
        Lane lane(int id) {
            Lane[] a = byId;
            return id >= 0 && id < count && a != null && id < a.length ? a[id] : null;
        }

        /**
         * Owner, as the root has closed: ends the trace's gen, so nothing registers or takes the limit for it
         * any more, and retires every lane: its own at once, those of other threads as they go idle.
         */
        void close() {
            Lane[] a;
            int n;
            long g;
            synchronized (this) {
                g = gen;
                gen = 0;
                a = byId;
                n = count;
            }
            // A read entered before the gen went 0 ends before any lane retires; it copies, it runs no user code
            while ((int) READERS.getVolatile(this) != 0) Thread.onSpinWait();
            for (int k = 0; k < n; k++) a[k].requestRetire(g);
        }

        int dropped() {
            int n = 0;
            Lane[] a = byId;
            for (int k = 0, c = Math.min(count, a == null ? 0 : a.length); k < c; k++) n += a[k].dropped;
            return n;
        }

        /** What was cut off: the records the lanes cut off past the limit, and the tasks cut off past the lane limit. */
        int cutOff() { return rowCuts() + scope.laneCuts(); }

        /** The records the lanes cut off past the limit or under a record cut off. */
        int rowCuts() {
            int n = 0;
            Lane[] a = byId;
            for (int k = 0, c = Math.min(count, a == null ? 0 : a.length); k < c; k++) n += a[k].cutOff;
            return n;
        }

        /**
         * {@link Snapshot#total} read in place, allocating only the result. Inside {@link #enterRead}, while the
         * trace is open or closing: no lane retires under the read.
         */
        Total total(int id) {
            long count = 0, sum = 0, min = Long.MAX_VALUE, max = 0, waitSum = 0, waitMax = 0;
            Lane[] ls = byId;
            for (int k = 0, n = Math.min(count(), ls.length); k < n; k++) {
                Lane l = ls[k];
                {
                    if (l.retired()) continue;
                    long commit = l.committed();
                    int rows = (int) (commit >>> 32), events = (int) commit;
                    Rows[] rs = l.rowChunks();
                    Events[] es = l.eventChunks();
                    for (int r = 0; r < rows; r++) {
                        long d = Lane.counted(rs, r, id);
                        if (d == Lane.OPEN) continue;
                        count++;
                        sum += d;
                        min = Math.min(min, d);
                        max = Math.max(max, d);
                    }
                    for (int e = 0; e < events; e++) { // every task row, begun or cancelled, has one QWAIT
                        Events c = es[e >>> Lane.CHUNK_BITS];
                        int i = e & Lane.MASK, key = c.key[i], kind = key & KIND_MASK;
                        long v = c.value[i];
                        if (kind == ADD && addName(key) == id) { // what is cut off, phases of frames, adds in nested Trace Blocks
                            count++;
                            sum += v;
                            min = Math.min(min, v);
                            max = Math.max(max, v);
                        } else if (kind == QWAIT && Lane.nameOf(rs, c.row[i]) == id || kind == ADD_WAIT && addName(key) == id) {
                            waitSum += v;
                            waitMax = Math.max(waitMax, v);
                        }
                    }
                }
            }
            return Totals.merge(scope.totals, id, count, sum, min, max, waitSum, waitMax);
        }

        /** The totals of {@code id} in nested Trace Block {@code block}, read via {@link Reach}; as {@link #total(int)}. */
        Total total(int id, Scope block) {
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                return total(id, block, x);
            } finally {
                slot.giveBack(x);
            }
        }

        /** {@link #total(int, Scope)} in the thread's scratch {@code x}: the Total is the one object it allocates. */
        Total total(int id, Scope block, Scratch x) {
            long[] sum = Totals.sums(x.sums);
            {
                if (block.row == Lane.FRAME) { // cut off: no rows, only the events of its lane written in it
                    Lane l = block.lane;
                    if (!l.retired()) {
                        int to = block.eventsTo((int) l.committed());
                        Events[] es = l.eventChunks();
                        for (int e = block.eventsBefore(); e < to; e++) {
                            Events c = es[e >>> Lane.CHUNK_BITS];
                            int i = e & Lane.MASK, key = c.key[i], kind = key & KIND_MASK;
                            if ((kind == ADD || kind == ADD_WAIT) && addName(key) == id && addIn(key, block.depth)) added(key, c.value[i], sum);
                        }
                    }
                } else {
                    Reach in = Reach.of(block, x.reach);
                    if (in != null) in.sum(id, sum);
                }
            }
            return Totals.merge(block.totals, id, sum);
        }

        /**
         * The rows of each lane, by lane id, in the subtree of row {@code rootRow} of lane {@code rootLane}:
         * that row, the rows linked into it ({@code laneId << 32 | row}, -1 for none), and the rows without a
         * link whose parent is in it; iterated until nothing changes.
         */
        static boolean[][] subtree(int rootLane, int rootRow, int[] rows, int[][] parent, long[][] link) {
            int n = rows.length;
            boolean[][] in = new boolean[n][];
            for (int i = 0; i < n; i++) in[i] = new boolean[rows[i]];
            if (rootLane < 0 || rootLane >= n || rootRow < 0 || rootRow >= rows[rootLane]) return in;
            in[rootLane][rootRow] = true;
            for (boolean changed = true; changed; ) {
                changed = false;
                for (int i = 0; i < n; i++) {
                    boolean[] b = in[i];
                    int[] p = parent[i];
                    long[] k = link[i];
                    for (int r = 0; r < rows[i]; r++) {
                        if (b[r]) continue;
                        boolean y;
                        if (k != null && k[r] >= 0) { // a linked row is where its link points, wherever it ran
                            int x = (int) (k[r] >>> 32), xr = (int) k[r];
                            y = x < n && xr >= 0 && xr < rows[x] && in[x][xr];
                        } else {
                            int q = p[r];
                            y = q >= 0 && q < r && b[q];
                        }
                        if (y) {
                            b[r] = true;
                            changed = true;
                        }
                    }
                }
            }
            return in;
        }

        /**
         * Hands a lane of gen {@code g} {@code want} rows of the limit, or what is left if less; 0 past the limit
         * or once that trace has closed. Any thread.
         */
        int credits(int want, long g) {
            long c;
            int n;
            do {
                c = (long) CREDITS.getVolatile(this);
                int left = (int) c;
                if ((int) (c >>> 32) != (int) g || left <= 0) return 0;
                n = Math.min(want, left);
            } while (!CREDITS.compareAndSet(this, c, c - n));
            return n;
        }

        /** Gives back {@code n} rows of the limit that a lane of gen {@code g} held; dropped once that trace closed. Any thread. */
        void refund(int n, long g) {
            long c;
            do {
                c = (long) CREDITS.getVolatile(this);
                if ((int) (c >>> 32) != (int) g) return;
            } while (!CREDITS.compareAndSet(this, c, c + n));
        }

        /** Rows of the limit not handed out to a lane. */
        int unspent() { return (int) (long) CREDITS.getVolatile(this); }

        /**
         * A task begun or cancelled without a record: past the lane limit, cut off and counted so in its scope
         * and every one enclosing it if {@code count} (not when cut off at its submit, counted there), or at
         * the depth cap. Its queue wait goes to their lane-less totals, and the row of the limit that its
         * submit reserved for its run or cancel goes back. Nothing once its trace has closed.
         */
        void lost(Task h, boolean count) {
            long g = h.gen;
            if (gen != g) return;
            Scope.each(null, this, g, h.scope, h.scopeStamp, count ? Scope.LOST_CUT : Scope.WAITED, h.name.id, h.wait);
            int row = h.row();
            if (row < 0) return; // cut off at the submit: nothing drawn to take out, nothing reserved
            refund(1, g);
            synchronized (this) {
                if (gen != g) return;
                if (lost == null) lost = new long[8];
                else if (lostCount == lost.length) lost = Arrays.copyOf(lost, 2 * lostCount);
                lost[lostCount++] = (long) h.lane.id << 32 | row & 0xFFFF_FFFFL;
                lost[lostCount++] = h.submit;
            }
        }

        /** Pairs of {@code (laneId << 32 | row, submit)} of handoff rows whose task has no record. */
        synchronized long[] lost() {
            return lost == null ? new long[0] : Arrays.copyOf(lost, lostCount);
        }

        /** The number of longs in {@link #lost()}, and its pair {@code i}'s first; owner, to read in place. */
        synchronized int lostCount() { return lostCount; }

        synchronized long lostAt(int i) { return lost[i]; }
    }

    /**
     * The rows of a nested Trace Block's subtree, read for its totals on the lanes they can be on: its own lane from its
     * row to where it ended (to the commit while it is open, or once a task of it ran there after it
     * ended), and each lane where a task of it began or was cancelled, whole ({@link Scope#lanesRan}). A
     * row is in as {@link Context#subtree} decides. One bit per row read, so the read is as large as the
     * nested Trace Block, not the trace; links are followed until nothing changes.
     */
    static final class Reach {
        Lane[] lane = new Lane[0];
        int[] from = new int[0], to = from, events = from, eventsTo = from;
        long[][] in = new long[0][];
        int n, max;

        /** A reach to fill, kept in its thread's {@link Scratch} with its arrays. */
        Reach() {}

        /** Empties it for up to {@code lanes} lanes, keeping what its arrays hold. */
        private Reach reset(int lanes) {
            if (lane.length < lanes) {
                int m = Math.max(lanes, 2 * lane.length);
                lane = new Lane[m];
                from = new int[m];
                to = new int[m];
                events = new int[m];
                eventsTo = new int[m];
                in = Arrays.copyOf(in, m);
            }
            Arrays.fill(lane, null);
            n = 0;
            max = lanes;
            return this;
        }

        /** The subtree of nested Trace Block {@code block}, its rows decided, in {@code into}; null if its row is not published yet. */
        static Reach of(Scope block, Reach into) {
            Lane own = block.lane;
            Context ctx = own.ctx;
            long commit = own.committed();
            int rows = (int) (commit >>> 32), r = block.row;
            if (own.retired() || r >= rows) return null;
            int ran = block.lanesRan(), mine = 1 << Math.min(own.id, 31);
            long closed = block.closedAt();
            int lanes = 1 + Integer.bitCount(ran & ~mine & 0x7FFF_FFFF);
            if (ran < 0) lanes += Math.max(0, ctx.count() - 31);
            Reach x = into.reset(lanes);
            if (closed != 0 && (ran & mine) == 0) { // ended, and none of its tasks ran here since: up to its end
                x.add(own, r, Math.min(rows, (int) closed - 1), block.eventsBefore(), Math.min((int) commit, (int) (closed >>> 32)));
            } else {
                x.add(own, r, rows, block.eventsBefore(), (int) commit);
            }
            for (int k = 0, n = ctx.count(); k < n && ran != 0; k++) {
                Lane l = ctx.lane(k);
                if (l == null || l == own || l.retired() || (ran & 1 << Math.min(l.id, 31)) == 0) continue;
                long c = l.committed();
                x.add(l, 0, (int) (c >>> 32), 0, (int) c);
            }
            while (x.pass()) { }
            return x;
        }

        private void add(Lane l, int rowsFrom, int rowsTo, int eventsFrom, int eventsTo) {
            if (n == max) return; // a lane registered after the count
            lane[n] = l;
            from[n] = rowsFrom;
            to[n] = Math.max(rowsFrom, rowsTo);
            events[n] = eventsFrom;
            this.eventsTo[n] = Math.max(eventsFrom, eventsTo);
            int words = (to[n] - rowsFrom + 63) >>> 6;
            long[] b = in[n];
            if (b == null || b.length < words) in[n] = new long[Math.max(words, b == null ? 0 : 2 * b.length)];
            else Arrays.fill(b, 0, words, 0L);
            n++;
        }

        /**
         * One pass over every lane read, deciding the rows not in yet; links (XPARENT events) come in row
         * order, so they are read alongside. Whether another pass is needed: a link pointed to a row of a lane
         * read later in this pass that is not in yet.
         */
        private boolean pass() {
            boolean again = false;
            for (int k = 0; k < n; k++) {
                Lane l = lane[k];
                Rows[] rs = l.rowChunks(); // after the commit, read in of()
                Events[] es = l.eventChunks();
                long[] b = in[k];
                int lo = from[k], hi = to[k], e = events[k], eEnd = eventsTo[k];
                for (int r = lo; r < hi; r++) {
                    long link = -1;
                    for (; e < eEnd; e++) {
                        Events c = es[e >>> Lane.CHUNK_BITS];
                        int i = e & Lane.MASK;
                        if ((c.key[i] & KIND_MASK) != XPARENT) continue;
                        if (c.row[i] > r) break;
                        if (c.row[i] == r) link = c.value[i];
                    }
                    if ((b[(r - lo) >>> 6] & 1L << (r - lo)) != 0) continue;
                    boolean y;
                    if (k == 0 && r == lo) {
                        y = true; // the nested Trace Block's own row
                    } else if (link >= 0) {
                        int j = index((int) (link >>> 32)), t = (int) link;
                        y = j >= 0 && has(j, t);
                        if (!y && j > k && t >= from[j] && t < to[j]) again = true;
                    } else {
                        int p = rs[r >>> Lane.CHUNK_BITS].parent[r & Lane.MASK];
                        y = p >= lo && p < r && (b[(p - lo) >>> 6] & 1L << (p - lo)) != 0;
                    }
                    if (y) b[(r - lo) >>> 6] |= 1L << (r - lo);
                }
            }
            return again;
        }

        private int index(int laneId) {
            for (int k = 0; k < n; k++) if (lane[k].id == laneId) return k;
            return -1;
        }

        private boolean has(int k, int r) {
            int lo = from[k];
            return r >= lo && r < to[k] && (in[k][(r - lo) >>> 6] & 1L << (r - lo)) != 0;
        }

        /** Adds to {@code sum} what {@link Context#total(int, Scope)} counts of {@code id} on the lanes read. */
        void sum(int id, long[] sum) {
            for (int k = 0; k < n; k++) {
                Lane l = lane[k];
                Rows[] rs = l.rowChunks(); // after the commit, read in of()
                Events[] es = l.eventChunks();
                for (int r = from[k]; r < to[k]; r++) {
                    long d = has(k, r) ? Lane.counted(rs, r, id) : Lane.OPEN;
                    if (d != Lane.OPEN) Totals.occurrence(sum, d);
                }
                for (int e = events[k]; e < eventsTo[k]; e++) { // every task row, begun or cancelled, has one QWAIT
                    Events c = es[e >>> Lane.CHUNK_BITS];
                    int i = e & Lane.MASK, r = c.row[i], key = c.key[i], kind = key & KIND_MASK;
                    if (!has(k, r)) continue; // an ADD without an anchor (row -1) is not in a nested Trace Block's subtree
                    if (kind == QWAIT && Lane.nameOf(rs, r) == id) Totals.waited(sum, c.value[i]);
                    else if ((kind == ADD || kind == ADD_WAIT) && addName(key) == id) added(key, c.value[i], sum);
                }
            }
        }
    }

    /**
     * Lane-less totals of one scope, keyed by name: lock-free, allocation-free once a name has a slot. Slots
     * are claimed once and never move; a full table chains a larger one, so a name lives in exactly one.
     */
    static final class Totals {
        static final int COUNT = 0, SUM = 1, MIN = 2, MAX = 3, WAIT_SUM = 4, WAIT_MAX = 5, CELLS = 6;
        private static final VarHandle KEY = MethodHandles.arrayElementVarHandle(int[].class), CELL = Handles.LONGS,
                NEXT = Handles.field(Totals.class, "next", Totals.class),
                LANE_CUTS = Handles.field(Totals.class, "laneCuts", int.class);

        private final int[] keys;   // name id + 1; 0 is a free slot
        private final long[] cells; // CELLS per slot; MIN holds Long.MAX_VALUE - min, so every extreme is a max from 0
        private volatile Totals next;
        private volatile int laneCuts; // of the first table of a scope: its tasks cut off past the lane limit
        private boolean used;          // written to since made or cleared; a hint for clear()

        Totals(int capacity) {
            keys = new int[capacity];
            cells = new long[capacity * CELLS];
        }

        private Totals(Totals t) {
            keys = new int[t.keys.length];
            cells = new long[t.cells.length];
            for (int i = 0; i < keys.length; i++) keys[i] = (int) KEY.getAcquire(t.keys, i);
            for (int i = 0; i < cells.length; i++) cells[i] = cell(t.cells, i);
            Totals n = t.next;
            next = n == null ? null : new Totals(n);
            laneCuts = t.laneCuts;
        }

        /** A copy that no later add changes. */
        Totals copy() { return new Totals(this); }

        /** Counts a task of the scope cut off past the lane limit. */
        void cutLane() {
            used = true;
            LANE_CUTS.getAndAdd(this, 1);
        }

        /** Empties the table for a reused scope record, if it was written to; no other thread writes it meanwhile. */
        void clear() {
            if (!used) return;
            used = false;
            Arrays.fill(keys, 0);
            Arrays.fill(cells, 0L);
            next = null;
            laneCuts = 0;
        }

        /** The tasks of the scope cut off past the lane limit. */
        int laneCuts() { return laneCuts; }

        void add(int id, boolean wait, long nanos) {
            used = true;
            Totals t = this;
            int s;
            while ((s = t.slot(id, true)) < 0) {
                Totals n = t.next;
                if (n == null && !NEXT.compareAndSet(t, null, n = new Totals(2 * t.keys.length))) n = t.next;
                t = n;
            }
            long[] c = t.cells;
            int b = s * CELLS;
            if (wait) {
                CELL.getAndAdd(c, b + WAIT_SUM, nanos);
                max(c, b + WAIT_MAX, nanos);
            } else { // the count last: a reader that reads it first sees the extremes of what it counts
                CELL.getAndAdd(c, b + SUM, nanos);
                max(c, b + MAX, nanos);
                max(c, b + MIN, Long.MAX_VALUE - nanos);
                CELL.getAndAdd(c, b + COUNT, 1L);
            }
        }

        /** Sums of one name, by cell: an occurrence's count, sum, min (from {@link Long#MAX_VALUE}) and max, a queue wait's sum and max. */
        static long[] sums() { return sums(new long[CELLS]); }

        /** {@link #sums()} in {@code s}, emptied. */
        static long[] sums(long[] s) {
            Arrays.fill(s, 0L);
            s[MIN] = Long.MAX_VALUE;
            return s;
        }

        /** Adds an occurrence lasting {@code nanos} to {@code sums}. */
        static void occurrence(long[] sums, long nanos) {
            sums[COUNT]++;
            sums[SUM] += nanos;
            sums[MIN] = Math.min(sums[MIN], nanos);
            sums[MAX] = Math.max(sums[MAX], nanos);
        }

        /** Adds a queue wait of {@code nanos} to {@code sums}. */
        static void waited(long[] sums, long nanos) {
            sums[WAIT_SUM] += nanos;
            sums[WAIT_MAX] = Math.max(sums[WAIT_MAX], nanos);
        }

        /** The lane sums of {@code id} ({@link #sums()}) plus its entry in {@code totals}. */
        static Total merge(Totals totals, int id, long[] s) {
            return merge(totals, id, s[COUNT], s[SUM], s[MIN], s[MAX], s[WAIT_SUM], s[WAIT_MAX]);
        }

        /** The lane sums of {@code id} (min {@link Long#MAX_VALUE} at count 0) plus its entry in {@code totals}. */
        static Total merge(Totals totals, int id, long count, long sum, long min, long max, long waitSum, long waitMax) {
            for (Totals t = totals; t != null; t = t.next) {
                int s = t.slot(id, false);
                if (s < 0) continue;
                long[] c = t.cells;
                int b = s * CELLS;
                long n = cell(c, b + COUNT);
                if (n > 0) min = Math.min(min, Long.MAX_VALUE - cell(c, b + MIN));
                count += n;
                sum += cell(c, b + SUM);
                max = Math.max(max, cell(c, b + MAX));
                waitSum += cell(c, b + WAIT_SUM);
                waitMax = Math.max(waitMax, cell(c, b + WAIT_MAX));
                break;
            }
            return new Total(count, sum, count == 0 ? 0 : min, max, waitSum, waitMax);
        }

        /** The slot of {@code id}, claiming a free one if {@code claim}; -1 if absent (and, claiming, the table is full). */
        private int slot(int id, boolean claim) {
            int mask = keys.length - 1, key = id + 1;
            for (int i = id & mask, k = 0; k <= mask; k++, i = (i + 1) & mask) {
                int s = (int) KEY.getAcquire(keys, i);
                if (s == 0 && claim) s = (int) KEY.compareAndExchange(keys, i, 0, key);
                if (s == 0 && claim || s == key) return i;
                if (s == 0) return -1;
            }
            return -1;
        }

        private static long cell(long[] c, int i) { return (long) CELL.getVolatile(c, i); }

        private static void max(long[] c, int i, long v) {
            long cur;
            while ((cur = cell(c, i)) < v && !CELL.compareAndSet(c, i, cur, v)) { }
        }
    }

    /**
     * Per-thread state. Holds no {@link Trace}; only lane-root opens and closes touch {@code current}.
     * Pool threads interleave tasks of concurrent traces, so the slot remembers its lanes of the last four
     * traces, each valid while its trace (context and gen) is the one asked for and it is idle; a miss reuses
     * the thread's idle lane from the trace's registry before it registers a new one, so a trace holds at
     * most one idle lane per thread.
     *
     * <p>The slot pools the thread's lanes, with their arrays and handles, and its contexts: a trace started
     * and closed on a warm thread allocates nothing.
     */
    static final class ThreadSlot {
        private static final VarHandle RETURNED = Handles.field(ThreadSlot.class, "returned", Lane.class);

        Lane current;
        private Scratch scratch; // the renders', lent to one at a time
        final Lane[] lanes = new Lane[4];
        private int victim;
        // The thread's lanes, linked by Lane.link: spare is the owner's own list; returned is a stack that a
        // retiring lane pushes itself onto from any thread, and that the owner takes whole.
        private Lane spare;
        @SuppressWarnings("unused") private volatile Lane returned;
        private Context spareContext; // owner only: a root closes on its own thread

        /**
         * Owner only: a lane of this thread for the trace of {@code ctx} and gen {@code g}, pooled or new; not
         * registered. The latest retired first: its directories fit the thread's latest traces.
         */
        Lane takeLane(Context ctx, long g) {
            if (RETURNED.getAcquire(this) != null) {
                Lane r = (Lane) RETURNED.getAndSet(this, null), last = r;
                while (last.link != null) last = last.link;
                last.link = spare;
                spare = r;
            }
            Lane l = spare;
            if (l == null) {
                l = new Lane(this);
            } else {
                spare = l.link;
                l.link = null;
            }
            l.reset(ctx, g);
            return l;
        }

        /** Any thread: pools a retired lane of this thread, or one that was never registered. */
        void giveLane(Lane l) {
            Lane top;
            do {
                top = (Lane) RETURNED.getVolatile(this);
                l.link = top;
            } while (!RETURNED.compareAndSet(this, top, l));
        }

        /** The thread's render scratch; a new one while another render holds it (a render inside a render's visitor). */
        Scratch borrow() {
            Scratch x = scratch;
            scratch = null;
            return x != null ? x : new Scratch();
        }

        /** Gives the render scratch back for the thread's next render. */
        void giveBack(Scratch x) { scratch = x; }

        /** Owner only: a context to start, pooled or new. */
        Context takeContext() {
            Context c = spareContext;
            if (c == null) return new Context();
            spareContext = c.link;
            c.link = null;
            return c;
        }

        /** Owner only: pools the context of a trace that has closed. */
        void giveContext(Context c) {
            c.link = spareContext;
            spareContext = c;
        }

        /**
         * An idle lane of this thread for the trace of gen {@code g}: cached, found in the registry, or new; null
         * past the lane limit or once that trace has closed.
         */
        Lane lane(Context ctx, long g) {
            int free = -1;
            for (int i = 0; i < lanes.length; i++) {
                Lane l = lanes[i];
                if (l == null || l.retired() || l.ctx != ctx || l.gen != g) {
                    if (l != null && (l.retired() || l.gen != l.ctx.gen)) lanes[i] = null;
                    if (lanes[i] == null && free < 0) free = i;
                } else if (l.depth == 0) {
                    return l;
                }
            }
            Lane l = ctx.idleLane(Thread.currentThread(), g);
            if (l == null && !ctx.full()) {
                Lane fresh = takeLane(ctx, g);
                if ((l = ctx.register(fresh, g)) == null) giveLane(fresh); // the lane limit was reached in between, or the trace closed
            }
            if (l != null) lanes[free >= 0 ? free : victim++ & 3] = l;
            return l;
        }
    }

    /**
     * What a thread's renders work in, kept from one render to the next: the reader and its shapes, the
     * encoder, the ladder, the phases, two builders, the bytes of a link, a pooled {@link Deflater}, the sums
     * of a total and the reach of a nested Trace Block. It grows to the largest trace rendered on the thread
     * and stays that large, so a render allocates only its result once the thread is warm.
     */
    static final class Scratch {
        final Snapshot reader = new Snapshot(false);
        final Header header = new Header();
        final Ladder ladder = new Ladder();
        final Tops tops = new Tops();
        final StringBuilder text = new StringBuilder(256), steps = new StringBuilder(256), link = new StringBuilder(256);
        byte[] in = new byte[256], deflated = new byte[256];
        Deflater deflater;
        final long[] sums = new long[Totals.CELLS];
        final Reach reach = new Reach();
    }

    /**
     * The scope record of a stop-point: the trace's root, the Context's and never reused, or a nested Trace
     * Block, pooled by depth on its lane ({@link Lane#scopes}) and reset at every push there. Its identity is
     * the record with its stamp, the open's of the nested Trace Block's handle: a task or a foreign add that
     * carries the stamp of an earlier push finds it changed and leaves the record alone. A pop keeps the
     * record and its stamp, so it stays readable, and its tasks still enter it, until the next push at its
     * depth.
     *
     * <p>Foreign use (a task's lane, an add on another thread): busy++, read the stamp, act only if it
     * matches, busy-- ({@link #enter}). Before it resets a record that a task saw ({@link #shared}), the owner
     * stores stamp 0 and then reads busy; with a foreign user inside, it puts a new record in the depth's
     * place and leaves the old one to it ({@link Lane#record}). Either the foreign side sees 0 and drops its
     * act, or the owner sees it busy. A record no task saw skips that fence; a foreign add racing its reset
     * is the accepted stale use.
     */
    static final class Scope {
        // What each() does on a record of a chain; NESTED: the root's is skipped.
        static final int NESTED = 8, TOTAL = 0, WAITED = 1, LOST_CUT = 2, TOTAL_NESTED = TOTAL | NESTED,
                WAITED_NESTED = WAITED | NESTED, CUT = 3 | NESTED, RAN = 4 | NESTED, SHARE = 5 | NESTED;
        private static final VarHandle STAMP = Handles.field(Scope.class, "stamp", long.class),
                BUSY = Handles.field(Scope.class, "busy", int.class),
                CUTS = Handles.field(Scope.class, "cuts", int.class),
                TOTALS = Handles.field(Scope.class, "totals", Totals.class),
                CLOSED = Handles.field(Scope.class, "closing", long.class),
                RAN_BITS = Handles.field(Scope.class, "ran", int.class),
                CAP = Handles.field(Scope.class, "capLeft", int.class);

        boolean root;                 // the trace's own record, its Context's
        volatile long stamp;          // the push's; a root's, its trace's gen; 0 while a shared record is reset
        private volatile int busy;    // foreign users inside, see enter
        boolean shared;               // owner only: a task was submitted in it, or the trace is strict
        Lane lane;                    // the lane it was pushed on; a root's, the trace's first, null in tests without one
        int depth, row;               // row Lane.FRAME: cut off
        Scope up;                     // the enclosing scope with its stamp; null for a root
        long upStamp;
        Scope capped;                 // the nearest record with a sub-cap, itself or one enclosing it, with its stamp
        long cappedStamp;
        @SuppressWarnings("unused") private int capLeft; // via CAP: rows of its sub-cap left
        boolean cpu;                  // CPU time of lane roots and of the spans that ask
        int headerBytes;              // of its own output
        Consumer<? super Trace> onClose; // its own, never inherited; dropped once it ran, so a pooled record keeps no consumer
        List<Consumer<? super Trace>> kept; // tests: run after onClose, see Trace#keep
        boolean firing;               // owner: its onClose runs, the record off its depth meanwhile (Lane#fireBlocks)
        volatile Totals totals;       // lane-less: Span#add off its lanes, tasks past the lane limit (laneCuts), see Lane#occur
        @SuppressWarnings("unused") private volatile int cuts; // of a nested Trace Block: records cut off in it, see Lane#countCut
        private int before;           // see opened
        @SuppressWarnings("unused") private long closing; // via CLOSED
        @SuppressWarnings("unused") private int ran;      // via RAN_BITS

        /** A record, reset as a trace's root ({@link #root}) or at each push of a nested Trace Block ({@link Lane#nest}). */
        Scope() {}

        /**
         * Context#start, owner, the record quiet: makes this the root record of the trace of options {@code o}
         * and gen {@code g}, whose first lane sets {@link #lane} once taken.
         */
        void root(Options o, long g) {
            root = true;
            lane = null;
            depth = row = 0;
            up = capped = null;
            upStamp = cappedStamp = 0;
            cpu = o.cpu;
            headerBytes = o.headerBytes;
            onClose = o.onClose;
            kept = null;
            shared = true;
            before = 0;
            CLOSED.setOpaque(this, 0L);
            RAN_BITS.setOpaque(this, 0);
            CUTS.setOpaque(this, 0);
            CAP.setOpaque(this, 0);
            Totals t = totals;
            if (t != null) t.clear();
            ready(g);
        }

        /**
         * Lane#nest, owner: makes this record the one of the push of stamp {@code s} at depth {@code d} of
         * {@code l}, enclosed by {@code up} of stamp {@code upStamp}; the overlay given, the stamp still to set.
         */
        void reset(Lane l, int d, Scope up, long upStamp, Scope capped, long cappedStamp, boolean cpu, int headerBytes, int events) {
            root = false;
            lane = l;
            depth = d;
            this.up = up;
            this.upStamp = upStamp;
            this.capped = capped;
            this.cappedStamp = cappedStamp;
            this.cpu = cpu;
            this.headerBytes = headerBytes;
            onClose = null;
            kept = null;
            shared = l.strict;
            before = events;
            CLOSED.setOpaque(this, 0L);
            RAN_BITS.setOpaque(this, 0);
            CUTS.setOpaque(this, 0);
            Totals t = totals;
            if (t != null) t.clear();
        }

        /** Lane#nest: the record is ready for the push of stamp {@code s}. */
        void ready(long s) { STAMP.setRelease(this, s); }

        /** Sets the sub-cap of this record, pushed with stamp {@code s}: {@code rows} in its subtree. */
        void cap(int rows, long s) {
            CAP.setOpaque(this, rows);
            capped = this;
            cappedStamp = s;
        }

        /**
         * Whether this is still the record of stamp {@code s}; for a foreign user ({@code home} false, not
         * the owner acting on its own lane) entered, so that it calls {@link #exit} after its act.
         */
        boolean enter(long s, boolean home) {
            if (home) return stamp == s;
            BUSY.getAndAdd(this, 1);
            if (stamp == s) return true;
            BUSY.getAndAdd(this, -1);
            return false;
        }

        void exit(boolean home) { if (!home) BUSY.getAndAdd(this, -1); }

        /** Owner, before a reset of a shared record: false if a foreign user is inside, so the record is left to it. */
        boolean quiet() {
            stamp = 0; // volatile, then the read of busy: Dekker with enter
            return busy == 0;
        }

        /**
         * Does {@code act} on every record of the chain from {@code s} of stamp {@code st} that still validates,
         * from the lane {@code here} (null: none of the chain's lanes); {@code ctx} the trace's, of gen {@code
         * g}. A record reset since loses the chain above it, and the walk goes on at the root, which validates
         * while the trace is open.
         */
        static void each(Lane here, Context ctx, long g, Scope s, long st, int act, int id, long nanos) {
            while (s != null) {
                boolean home = s.lane == here && here != null;
                Scope up;
                long ust;
                if (s.enter(st, home)) {
                    if (!s.root || (act & NESTED) == 0) s.act(here, act, id, nanos);
                    up = s.up;
                    ust = s.upStamp;
                    s.exit(home);
                } else if (s.root) {
                    return;
                } else {
                    up = ctx.scope;
                    ust = g;
                }
                s = up;
                st = ust;
            }
        }

        private void act(Lane here, int act, int id, long nanos) {
            switch (act & ~NESTED) {
                case TOTAL: totals().add(id, false, nanos); break;
                case WAITED: totals().add(id, true, nanos); break;
                case LOST_CUT: {
                    Totals t = totals();
                    t.add(id, true, nanos);
                    t.cutLane();
                    break;
                }
                case CUT & ~NESTED: CUTS.getAndAdd(this, 1); break;
                case RAN & ~NESTED: // its totals read here's lane, unless it is open on it, its own lane read anyway
                    if (row != Lane.FRAME && !(lane == here && here.opens(this))) ran(here.id);
                    break;
                default: shared = true; // SHARE
            }
        }

        /** Takes {@code n} rows of the sub-cap; false if fewer are left. Any thread. */
        boolean take(int n) {
            int c;
            do {
                c = (int) CAP.getVolatile(this);
                if (c < n) return false;
            } while (!CAP.compareAndSet(this, c, c - n));
            return true;
        }

        /** Gives {@code n} rows back to the sub-cap. */
        void give(int n) { CAP.getAndAdd(this, n); }

        Totals totals() {
            Totals t = totals;
            if (t == null && !TOTALS.compareAndSet(this, null, t = new Totals(8))) t = totals;
            return t;
        }

        Totals frozenTotals() {
            Totals t = totals;
            return t == null ? null : t.copy();
        }

        // A nested Trace Block's place on its lane, for its totals (Context#total(int, Scope)): `before`, written
        // as it opens, the lane's events before it. Recorded: `closing`, written as it ends, the lane's events
        // << 32 | rows + 1 then (0 while open); `ran`, the lanes besides its own open span where a task of it,
        // or of a nested Trace Block in it, began or was cancelled, by bit: the lane's id, 31 for any id from
        // 31 on. Cut off, a frame: `ran`, written as it ends, the lane's events + 1 then (0 while open).

        /** Lane, as a recorded nested Trace Block ends: what its lane has of rows and events now. */
        void closed(int rows, int events) { CLOSED.setRelease(this, (long) events << 32 | rows + 1); }

        /** Lane, as a nested Trace Block cut off ends: the events its lane has now. */
        void ended(int events) { RAN_BITS.setRelease(this, events + 1); }

        /** Any thread: a task of this nested Trace Block began or was cancelled on lane {@code laneId}. */
        void ran(int laneId) {
            int bit = 1 << Math.min(laneId, 31);
            if (((int) RAN_BITS.getOpaque(this) & bit) == 0) RAN_BITS.getAndBitwiseOr(this, bit);
        }

        /** The events of its lane before it opened; 0 for a trace's root. */
        int eventsBefore() { return before; }

        /** Of a recorded nested Trace Block, {@link #closed} packed, or 0 while open. Any thread. */
        long closedAt() { return (long) CLOSED.getAcquire(this); }

        /**
         * Of a nested Trace Block cut off, where the events of its lane written in it end, at most {@code events}
         * (the lane's commit): as it ended ({@link #ended}), or {@code events} while it is open. Any thread.
         */
        int eventsTo(int events) {
            int ended = (int) RAN_BITS.getAcquire(this) - 1;
            return ended < 0 ? events : Math.min(ended, events);
        }

        /** Of a recorded nested Trace Block, the lanes by bit, see {@link #ran}. Any thread. */
        int lanesRan() { return (int) RAN_BITS.getAcquire(this); }

        /** Of a nested Trace Block: the records cut off in it past a limit, and its tasks past the lane limit. */
        int cutOff() { return cuts + laneCuts(); }

        /** What {@link #cutOff()} counts past the lane limit: the tasks of this scope, nested Trace Blocks in it included. Any thread. */
        int laneCuts() {
            Totals t = totals;
            return t == null ? 0 : t.laneCuts();
        }

        /** Of a nested Trace Block, the records cut off in it past a limit. */
        int rowCuts() { return cuts; }

        /** Of a nested Trace Block cut off, which has no row: its wall time, as its handle's {@link Span#elapsedNanos()}. */
        long frameNanos() { return lane.frameElapsed(depth, stamp); }
    }

    // ---------------------------------------------------------------------------------------------

    /** Row columns for {@link Lane#CHUNK} rows; pooled globally, never referenced by callers. */
    static final class Rows {
        final long[] start = new long[Lane.CHUNK], dur = new long[Lane.CHUNK];
        final int[] name = new int[Lane.CHUNK], parent = new int[Lane.CHUNK];
        final short[] flags = new short[Lane.CHUNK];
    }

    /** Event log columns for {@link Lane#CHUNK} events. */
    static final class Events {
        final int[] row = new int[Lane.CHUNK], key = new int[Lane.CHUNK];
        final long[] value = new long[Lane.CHUNK];
    }

    /**
     * Bounded lock-free pool of recycled chunks; a chunk that does not fit goes to the GC. The slots
     * move between two Treiber stacks of slot indexes, {@code full} and {@code empty}, whose heads pack
     * {@code (version << 32) | (index + 1)}: the version changes with every push and pop, so a pop that
     * read a stale {@code next} fails its CAS instead of corrupting the stack (no ABA). Allocation-free.
     */
    static final class Pool<T> {
        private static final VarHandle FULL = Handles.field(Pool.class, "full", long.class),
                EMPTY = Handles.field(Pool.class, "empty", long.class);
        private static final long STEP = 1L << 32, INDEX = STEP - 1;

        private final Object[] items; // items[i] holds a chunk while slot i is on the full stack
        private final int[] next;     // index + 1 of the slot below slot i on its stack, 0 at the bottom
        private final Supplier<T> fresh;
        @SuppressWarnings("unused") private volatile long full, empty;

        Pool(int capacity, Supplier<T> fresh) {
            items = new Object[capacity];
            next = new int[capacity];
            for (int i = 0; i < capacity; i++) next[i] = i;
            empty = capacity;
            this.fresh = fresh;
        }

        @SuppressWarnings("unchecked")
        T take() {
            int i = pop(FULL);
            if (i < 0) return fresh.get();
            T chunk = (T) items[i];
            items[i] = null;
            push(EMPTY, i);
            return chunk;
        }

        void give(Object chunk) {
            int i = pop(EMPTY);
            if (i < 0) return;
            items[i] = chunk;
            push(FULL, i);
        }

        /** Chunks held; for tests, while no thread uses the pool. */
        int size() {
            int n = 0;
            for (long s = (long) FULL.getVolatile(this) & INDEX; s != 0; s = next[(int) s - 1]) n++;
            return n;
        }

        private int pop(VarHandle head) {
            long top;
            int i;
            do {
                top = (long) head.getVolatile(this);
                i = (int) (top & INDEX) - 1;
                if (i < 0) return -1;
            } while (!head.compareAndSet(this, top, (top & ~INDEX) + STEP | next[i]));
            return i;
        }

        private void push(VarHandle head, int i) {
            long top;
            do {
                top = (long) head.getVolatile(this);
                next[i] = (int) (top & INDEX);
            } while (!head.compareAndSet(this, top, (top & ~INDEX) + STEP | (i + 1)));
        }
    }

    static final Pool<Rows> ROW_POOL = new Pool<>(1024, Rows::new);
    static final Pool<Events> EVENT_POOL = new Pool<>(1024, Events::new);

    /**
     * The spans one thread records for one trace. Single writer (the owner thread); readers on other
     * threads see rows and events below the counts packed into {@code commit}.
     */
    static final class Lane {
        // CHUNKS: the entries a chunk directory starts with; it doubles as the rows or events need. A lane has
        // no cap of its own: every row but the trace's root takes a row of the trace's limit (Options#limit,
        // at most 2^23 - 1), so a lane holds at most 2^23 rows. Its events are bounded by its rows: each row
        // has at most three structural ones (XPARENT, QWAIT, CPU); ADD and ADD_WAIT (Lane#occur) are written
        // only while the lane holds fewer events of any kind than 4 per row and ROOM besides, past which what
        // only the totals read goes to the lane-less totals; attributes while it holds fewer than
        // 8 per row and 2 * ROOM besides, so a hot loop cut off never takes their room, past which they are
        // dropped (counted).
        static final int CHUNK_BITS = 8, CHUNK = 1 << CHUNK_BITS, MASK = CHUNK - 1, CHUNKS = 64, MAX_DEPTH = 35, ROOM = 4096;
        // state = epoch * EPOCH + kind; the epoch counts the owner's IDLE -> ACTIVE moves, so a reader that
        // finds the same IDLE state before and after its reads knows nothing was written in between.
        static final int IDLE = 0, ACTIVE = 1, RETIRED = 2, KIND = 3, EPOCH = 4, FRAME = -1;
        // The rowAt value without a row: a span, nested Trace Block or task cut off, under which all is cut off.
        static final int NO_ROW = -1;
        static final long OPEN = Long.MIN_VALUE;

        private static final VarHandle COMMIT = Handles.field(Lane.class, "commit", long.class),
                STATE = Handles.field(Lane.class, "state", int.class),
                ROWS = Handles.field(Lane.class, "rows", Rows[].class),
                EVENTS = Handles.field(Lane.class, "events", Events[].class),
                DUR = Handles.LONGS;

        // The trace it records, of gen `gen` (its Context's while open), and the trace's strictness, set as the
        // owner takes the lane from its slot's pool (reset): a lane is pooled by its owner thread with its arrays.
        Context ctx;
        long gen;
        boolean strict;
        Thread owner; // the thread that took the lane; written again only by jcstress, which stands an actor thread in
        final ThreadSlot slot;
        int id;
        Lane link; // the next lane in its slot's pool

        // Chunk directories: a chunk is stored in its directory before the commit that exposes its first
        // element. A full directory grows into a copy of twice the entries, stored via ROWS or EVENTS
        // .setRelease before that commit, like a new one: a reader on another thread acquires the commit
        // first, then the directory, once (rowChunks, eventChunks), which then holds every chunk the commit
        // exposes. The owner reads the fields plainly. The directories and the arrays below stay with the lane
        // from one trace to the next, a directory up to KEEP_CHUNKS entries.
        Rows[] rows;
        Events[] events;

        // Open stack: rowAt[d] is the open row at depth d < depth (or NO_ROW), handles[d] its handle: the
        // depth's own (own[d], made on first use and recycled at every open there, a trace's root and a nested
        // Trace Block's too) or a strict trace's lent one. Every open counts in opens, and its count is the stamp
        // of the record: stampAt[d] and its handle's. A handle is open while its depth is below depth and
        // stampAt there is its stamp (Span#open); closed, a use of it is stale until its depth opens again and
        // a recycled handle acts on the new record. A span, nested Trace Block or task cut off is a frame: no
        // row, its handle's row FRAME, NO_ROW in rowAt, so all that opens under it is cut off too; its start,
        // name and, once ended, duration are in startAt, frameName and frameDur (made with the first frame).
        // A strict trace lends every record a handle of its own (spare, else new; linked on lent by Span.link)
        // and takes them back as the lane retires, so a stale use of one is always caught.
        final int[] rowAt = new int[MAX_DEPTH];
        final Trace[] handles = new Trace[MAX_DEPTH];
        final long[] stampAt = new long[MAX_DEPTH];
        private final Trace[] own = new Trace[MAX_DEPTH]; // the lane's own handles, kept with it from trace to trace
        private long opens; // never reset: stamps stay unique from one trace of the lane to the next
        private long[] startAt, frameDur;
        private Name[] frameName;
        private Trace spare, lent;
        int depth, rowCount, eventCount, dropped;
        int credit, cutOff; // rows of the limit this lane holds; records cut off here (spans, phases, nested Trace Blocks, handoffs)

        // CPU time at open of the rows at the depths whose bit is set in cpuMask; created on first use.
        long cpuMask;
        long[] cpuAt;

        // The scope: the record of the innermost nested Trace Block open here, or the trace's own root, with its
        // stamp, which the spans at depths >= scopeAt belong to and record by. A nested Trace Block switches it
        // at its depth, and so does a task submitted in another scope: outer[d], outerStamp[d] and outerAt[d]
        // keep the scope, its stamp and scopeAt from before the switch at depth d, until the span there closes.
        // Without nested Trace Blocks scopeAt stays -1 and nothing here is touched. The nested Trace Blocks
        // open here are the bits of stops, by depth, and their records are scopes[d], made on first use and
        // reset at every push there (see Scope).
        Scope scope;
        long scopeStamp;
        int scopeAt = -1;
        long stops;
        private Scope[] outer, scopes;
        private long[] outerStamp;
        private int[] outerAt;

        // Phases of the open span at depth d, valid while bit d of timed is set: opening a span at d clears
        // the bit, and its first phase or done sets the state up (the arrays come with the lane's first).
        // times, at d * 2: MARK the last boundary, the span's start before the first one; START the open
        // phase's start. phaseAt, at d * 2: ROW the open phase's row (NO_PHASE: none open; ROWLESS: one
        // without a row, of a frame or past the limit), NAME its name.
        static final int NO_PHASE = -1, ROWLESS = -2, MARK = 0, START = 1, ROW = 0, NAME = 1;
        long timed;
        private long[] times;
        private int[] phaseAt;

        @SuppressWarnings("unused") // via COMMIT: (rowCount << 32) | eventCount
        private long commit;
        private volatile int state;
        private volatile long retireGen; // the gen whose close asked this lane to retire, see requestRetire
        private Lane saved; // slot.current when the lane root opened

        /** Chunk directories up to this many entries (131,072 rows or events) stay with the lane as it retires; a larger one goes to the GC. */
        static final int KEEP_CHUNKS = 512;

        /** A lane of {@code slot}'s thread, for the pool; {@link #reset} gives it a trace. */
        Lane(ThreadSlot slot) {
            this.slot = slot;
            rows = new Rows[CHUNKS];
            state = RETIRED;
        }

        /** Tests: a lane of the calling thread for {@code ctx}, not registered. */
        Lane(Context ctx, ThreadSlot slot) {
            this(slot);
            reset(ctx, ctx.gen);
        }

        /** Tests: {@link #Lane(Context, ThreadSlot)} with directories of {@code chunks} entries, so that a few rows and events grow them. */
        Lane(Context ctx, ThreadSlot slot, int chunks) {
            this(slot);
            rows = new Rows[chunks];
            events = new Events[chunks];
            reset(ctx, ctx.gen);
        }

        /**
         * Owner, as it takes the lane from its slot's pool: a lane of the trace of {@code ctx} and gen {@code g},
         * empty, idle in a new epoch, not registered. Its arrays and handles are kept; {@code opens} goes on.
         */
        void reset(Context ctx, long g) {
            this.ctx = ctx;
            gen = g;
            strict = ctx.strict;
            owner = Thread.currentThread();
            id = -1;
            depth = rowCount = eventCount = dropped = credit = cutOff = 0;
            timed = cpuMask = stops = 0;
            scope = ctx.scope;
            scopeStamp = g;
            scopeAt = -1;
            saved = null;
            retireGen = 0;
            COMMIT.setRelease(this, 0L);
            state = (state & ~KIND) + EPOCH; // IDLE in a new epoch, last: a reader of the old trace sees it change
        }

        /** Counts a misuse in this lane's trace, unless it has closed: a straggler's is dropped. Strict mode throws. */
        void misuse(String what) { ctx.misuse(gen, what); }

        /** Makes {@code s} of stamp {@code st} the scope from depth {@code d} up until the span there closes. */
        private void enterScope(Scope s, long st, int d) {
            if (outer == null) {
                outer = new Scope[MAX_DEPTH];
                outerStamp = new long[MAX_DEPTH];
                outerAt = new int[MAX_DEPTH];
            }
            outer[d] = scope;
            outerStamp[d] = scopeStamp;
            outerAt[d] = scopeAt;
            scope = s;
            scopeStamp = st;
            scopeAt = d;
        }

        /** Tells the nested Trace Blocks from depth {@code d} up, just ended, where they end on this lane ({@link Scope#closed}). */
        private void closeBlocks(int d) {
            for (long b = stops >>> d; b != 0; b &= b - 1) {
                Scope r = scopes[d + Long.numberOfTrailingZeros(b)];
                if (r.row != FRAME) r.closed(rowCount, eventCount);
            }
        }

        /** The scope record at depth {@code d}, the latest pushed there, or null; for tests. */
        Scope stopRecord(int d) { return scopes == null ? null : scopes[d]; }

        /** Whether the record of stamp {@code s} at depth {@code d} is the trace's root or a nested Trace Block. Owner only. */
        boolean stopped(int d, long s) {
            if (d == 0 && id == 0) return true;
            Scope r = scopes == null ? null : scopes[d];
            return r != null && r.stamp == s && stampAt[d] == s;
        }

        /** Whether {@code r}, a record of this lane, is the one of a nested Trace Block open here. Owner only. */
        boolean opens(Scope r) {
            int d = r.depth;
            return d < depth && (stops >>> d & 1) != 0 && scopes[d] == r;
        }

        /** Restores the scope from before every switch at depth {@code d} or above; the spans there have ended. */
        private void leaveScopes(int d) {
            while (scopeAt >= d) {
                int at = scopeAt;
                scope = outer[at];
                scopeStamp = outerStamp[at];
                scopeAt = outerAt[at];
                outer[at] = null;
            }
        }

        /**
         * The record for a push at depth {@code d}: the depth's, unless a task saw it and a foreign user is
         * inside it now, then a new one, the old left to that user. Its stamp is not the old push's any more.
         */
        private Scope record(int d) {
            Scope[] a = scopes;
            if (a == null) a = scopes = new Scope[MAX_DEPTH];
            Scope r = a[d];
            if (r == null || r.shared && !r.quiet()) a[d] = r = new Scope();
            return r;
        }

        /** Whether scope {@code s} of stamp {@code st} measures CPU time; the root's setting once it was reset. */
        private boolean cpu(Scope s, long st) {
            boolean home = s.lane == this;
            if (!s.enter(st, home)) return ctx.scope.cpu;
            boolean on = s.cpu;
            s.exit(home);
            return on;
        }

        boolean retired() { return (state & KIND) == RETIRED; }

        int state() { return state; }

        /** Owner only: IDLE -> ACTIVE in a new epoch; false once retired. */
        private boolean activate() {
            int s = state;
            return (s & KIND) == IDLE && STATE.compareAndSet(this, s, s + EPOCH + ACTIVE);
        }

        /**
         * The submit of task {@code t}: a record, which takes two rows of the limit, its own and the one its
         * run or cancel takes wherever that happens, so a begin never fails for the limit. Past the limit, or
         * under a record cut off, cut off and counted so, without a record: its task is cut off wherever it runs.
         */
        void submit(Task t, Name given, String text, int bits) {
            Scope sc = scope;
            long st = scopeStamp;
            Name n = ctx.nameOf(given, text, gen);
            int flags = Context.nameFlags(given, text, n);
            t.name = n;
            if (!sc.root) Scope.each(this, ctx, gen, sc, st, Scope.SHARE, 0, 0); // its chain is seen by a task now
            int p = rowAt[depth - 1];
            if (p >= 0 && admit(2, sc, st)) {
                int r = row(n, flags | HANDOFF, p);
                long now = ctx.now();
                closed(r, now, 0);
                publish();
                t.init(this, r, bits, now, sc, st);
                return;
            }
            countCut(sc, st);
            t.init(this, NO_ROW, bits, ctx.now(), sc, st);
        }

        /**
         * Takes {@code n} rows of the limit for a record in scope {@code sc} of stamp {@code st}, from those
         * this lane holds, refilled a batch at a time, and then from every sub-cap of a nested Trace Block on
         * its chain; false past the limit or a sub-cap, where a strict trace throws instead.
         */
        private boolean admit(int n, Scope sc, long st) {
            int c = credit;
            if (c < n) {
                c += ctx.credits(Math.max(ctx.batch, n - c), gen);
                if (c < n) {
                    credit = c;
                    if (strict) misuse("a record past the limit of " + ctx.limit + " rows");
                    return false;
                }
            }
            credit = c - n;
            if (sc.capped == null || takeCaps(n, sc, st)) return true;
            credit += n;
            if (strict) misuse("a record past the limit of a nested Trace Block");
            return false;
        }

        /** Takes {@code n} rows of every sub-cap on the chain of {@code sc} of stamp {@code st}, or of none: false if one has fewer. */
        private boolean takeCaps(int n, Scope sc, long st) {
            Scope full = caps(n, sc, st, null);
            if (full == null) return true;
            caps(-n, sc, st, full); // gives back what the ones below it gave
            return false;
        }

        /**
         * Takes {@code n} rows ({@code -n} gives them back) of each sub-cap on the chain of {@code s} of stamp
         * {@code st}, from the innermost out, up to {@code until}; the one that had fewer left, or null. A
         * record reset since ends the walk: the sub-caps above it are lost with its chain.
         */
        private Scope caps(int n, Scope s, long st, Scope until) {
            Scope c = null;
            long cs = 0;
            boolean home = s.lane == this;
            if (s.enter(st, home)) {
                c = s.capped;
                cs = s.cappedStamp;
                s.exit(home);
            }
            while (c != null && c != until) {
                home = c.lane == this;
                if (!c.enter(cs, home)) return null;
                boolean ok = true;
                if (n < 0) c.give(-n);
                else ok = c.take(n);
                Scope u = c.up;
                long us = c.upStamp;
                c.exit(home);
                if (!ok) return c;
                c = null;
                home = u.lane == this;
                if (u.enter(us, home)) {
                    c = u.capped;
                    cs = u.cappedStamp;
                    u.exit(home);
                }
            }
            return null;
        }

        /**
         * Records task {@code h} on this, the calling thread's lane: a lane root, or inline a child of the
         * innermost open span. The row is linked to the task's record at the submit and carries the queue
         * wait, which ends at {@code now}, read as the begin or cancel won the task. A cancelled task is a
         * closed zero-length row. The task's span ({@link #NOOP} if cancelled or retired), or null at the depth cap.
         */
        Span task(Task h, boolean run, long now) {
            int hr = h.row();
            if (hr < 0) return cutTask(h, run, now);
            boolean root = depth == 0;
            if (root && !activate()) return NOOP;
            if (!ctx.live(gen)) { // the trace has closed: a straggler records nothing
                if (root) idle();
                return NOOP;
            }
            Name n = h.name;
            Span s = NOOP;
            int r, d = depth;
            Scope sc = h.scope;
            long st = h.scopeStamp;
            if (sc.stamp != st) { // its nested Trace Block was pushed over since: it records in the root
                sc = ctx.scope;
                st = gen;
            }
            if (!sc.root) Scope.each(this, ctx, gen, sc, st, Scope.RAN, 0, 0);
            if (run) {
                if (sc != scope || st != scopeStamp) enterScope(sc, st, d); // a task carries the scope it was submitted in
                s = stack(n, TASK);
                r = s == NOOP ? -1 : s.row;
                if (r < 0 && scopeAt >= d) leaveScopes(d);
            } else {
                r = row(n, TASK | CANCELLED | UNRUN, root ? NO_ROW : rowAt[depth - 1]);
            }
            if (r < 0) return null; // the depth cap, never at a lane root
            if (run && root && cpu(scope, scopeStamp)) sampleCpu(0); // after the start: the read is run time, not queue wait
            Rows c = rows[r >>> CHUNK_BITS];
            c.start[r & MASK] = now;
            if (!run) DUR.setOpaque(c.dur, r & MASK, 0L);
            append(r, XPARENT, (long) h.lane.id << 32 | hr);
            append(r, QWAIT, Math.max(0, now - h.submit));
            publish();
            if (run && root) {
                enterRoot();
            } else if (root) {
                idle();
            }
            return s;
        }

        /**
         * The task of a handoff cut off at its submit, counted there: no row. Its queue wait goes to the
         * totals of its scope at once; begun, it is a frame cut off with all that opens in it, whose duration
         * goes there as it ends. As {@link #task} returns; null at the depth cap, not counted again.
         */
        private Span cutTask(Task h, boolean run, long now) {
            int d = depth;
            if (d == MAX_DEPTH) return null;
            boolean root = d == 0;
            if (root && !activate()) return NOOP;
            Scope sc = h.scope;
            long st = h.scopeStamp;
            if (sc.stamp != st) { // its nested Trace Block was pushed over since: it records in the root
                sc = ctx.scope;
                st = gen;
            }
            if (!sc.root) Scope.each(this, ctx, gen, sc, st, Scope.RAN, 0, 0);
            long wait = Math.max(0, now - h.submit);
            boolean entered = sc == scope && st == scopeStamp;
            if (!run) { // in its own scope, or as if entered above the stack
                occur(sc, st, entered ? scopeAt : d, h.name.id, ADD_WAIT, wait);
                publish();
                if (root) idle();
                return NOOP;
            }
            if (!entered) enterScope(sc, st, d);
            Span s = openFrame(h.name);
            startAt[d] = now;
            occurAt(d, h.name.id, ADD_WAIT, wait);
            publish();
            if (root) enterRoot();
            return s;
        }

        /** Opens the trace's root at 0, the {@link Context}'s first clock read, and returns its handle; {@code cpu} read right after, or -1. */
        Trace openRoot(Name n, int flags, long cpu) {
            if (!activate()) return NOOP;
            Trace h = stack(n, flags); // an idle lane is at depth 0, below the depth cap
            startCpu(0, cpu);
            rows[h.row >>> CHUNK_BITS].start[h.row & MASK] = 0;
            publish();
            enterRoot();
            return h;
        }

        // ---- opening at the top of the stack (owner thread) ----

        /**
         * A child span: a row within the limit; past it, or under a record cut off, which has no row to hang
         * it from, cut off. {@code null} is misuse, recorded as {@code ?}.
         */
        Trace openSpan(Name n, int flags) {
            if (n == null) {
                n = ctx.unnamed(gen);
                flags |= MISUSE;
            }
            if (depth == MAX_DEPTH || rowAt[depth - 1] == NO_ROW || !admit(1, scope, scopeStamp)) return cut(n); // cut drops at the cap
            Trace h = stack(n, flags);
            start(h);
            return h;
        }

        Trace openSpan(String text) {
            Name n = ctx.nameOf(text, gen);
            return openSpan(n, Name.overflowed(n, text) ? MISUSE : 0);
        }

        /**
         * A nested Trace Block of options {@code o}: a span on top whose handle is a stop-point, with the
         * depth's scope record reset for it and entered as the scope from here up. A row within the limit and
         * the sub-caps enclosing it; past them, or under a record cut off, cut off (a strict trace throws).
         * {@link #NOOP} at the depth cap.
         */
        Trace nest(Name n, int flags, Options o) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return NOOP;
            }
            Scope up = scope, capped;
            long ust = scopeStamp, cappedStamp;
            boolean cpu, home = up.lane == this;
            int bytes;
            if (up.enter(ust, home)) { // a task's scope may have been reset by its own lane meanwhile
                capped = up.capped;
                cappedStamp = up.cappedStamp;
                cpu = up.cpu;
                bytes = up.headerBytes;
                up.exit(home);
            } else {
                up = ctx.scope;
                ust = gen;
                capped = null;
                cappedStamp = 0;
                cpu = up.cpu;
                bytes = up.headerBytes;
            }
            int events = eventCount;
            boolean drawn = rowAt[d - 1] != NO_ROW;
            if (!drawn && strict) misuse("a nested Trace Block opened under a record cut off past the limit");
            drawn = drawn && admit(1, up, ust);
            Scope r = record(d);
            long s = opens + 1; // the stamp bind gives its handle
            r.reset(this, d, up, ust, capped, cappedStamp, o.isSet(Options.CPU) ? o.cpu : cpu,
                    o.isSet(Options.HEADER_BYTES) ? o.headerBytes : bytes, events);
            if (o.isSet(Options.LIMIT)) r.cap(o.limit, s);
            if (o.isSet(Options.ON_CLOSE)) r.onClose = o.onClose;
            Trace h;
            if (drawn) {
                enterScope(r, s, d);
                h = stack(n, flags);
            } else {
                countCut(up, ust);
                enterScope(r, s, d);
                h = openFrame(n);
            }
            r.row = h.row;
            r.ready(s);
            stops |= 1L << d;
            if (!drawn) {
                startAt[d] = ctx.now(); // read last: the bookkeeping is not timed
                return h;
            }
            if (r.cpu) sampleCpu(d);
            start(h);
            return h;
        }

        /**
         * Closes everything above depth {@code d}, healed, so a span can open on top of {@code d}: misuse. No
         * nested Trace Block is open above it (Span#top blocks that).
         */
        void healAbove(int d) {
            long now = ctx.now();
            boolean healed = unwind(d, now);
            publish();
            if (scopeAt > d) leaveScopes(d + 1);
            if (healed) misuse("span opened under a span that is not the innermost");
        }

        private void start(Span h) {
            rows[h.row >>> CHUNK_BITS].start[h.row & MASK] = ctx.now(); // read last: the bookkeeping is not timed
            publish();
        }

        /**
         * Opens a span cut off: no row, and NO_ROW for all that opens under it; its start kept in startAt, its
         * duration and phases go to the totals of its scope only ({@link #end}). Counted as cut off; a span at
         * the depth cap is dropped.
         */
        Trace cut(Name n) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return NOOP;
            }
            countCut(scope, scopeStamp);
            Trace h = openFrame(n);
            startAt[d] = ctx.now(); // read last: the bookkeeping is not timed
            return h;
        }

        /** Counts a record of scope {@code sc} of stamp {@code st} cut off, in this lane and in every nested Trace Block it opens in. */
        private void countCut(Scope sc, long st) {
            cutOff++;
            if (!sc.root) Scope.each(this, ctx, gen, sc, st, Scope.CUT, 0, 0);
        }

        /** Pushes frame {@code n}, a record cut off, with the depth's handle; the caller sets its start. */
        private Trace openFrame(Name n) {
            int d = depth;
            if (startAt == null) {
                startAt = new long[MAX_DEPTH];
                frameDur = new long[MAX_DEPTH];
                frameName = new Name[MAX_DEPTH];
            }
            rowAt[d] = NO_ROW;
            depth = d + 1;
            timed &= ~(1L << d);
            frameName[d] = n;
            frameDur[d] = 0;
            return bind(handle(d), d, FRAME);
        }

        // ---- what only the totals read (owner thread) ----
        //
        // An occurrence for the totals only (a span, nested Trace Block or task cut off, a phase of one, an
        // add in a nested Trace Block) or the queue wait of a task cut off is an ADD or ADD_WAIT event, which
        // costs nothing once the lane's event chunks are warm. It counts for its scope and every scope enclosing
        // it, and no other: for the trace's root, as every event does; for a recorded nested Trace Block, by
        // the row it is attached to, its anchor, which the nested Trace Block's subtree holds or not (Reach);
        // for a nested Trace Block cut off, which has no row, by the two depths in its key, read only on its own
        // lane, between its opening and its end (Context#total(int, Scope)). The scope's entry on this lane is
        // where the scope was entered, by a nested Trace Block or a task, at depth `high` (-1: the lane's
        // base, the trace's root); below it, the entries of nested Trace Blocks cut off down to the first
        // entry with a row, the anchor at depth `low`, or to the base. The nested Trace Blocks cut off in
        // (low, high] are the event's. A task cut off has no row either, and its scope is not the scope below
        // it on the lane: an event under one has no anchor, and its scope's nested Trace Blocks count it in
        // their lane-less totals instead. So does every scope where a lane has no room for the event.

        /** {@link #occur} at depth {@code k} of the stack, in the scope of the open span there. */
        private void occurAt(int k, int id, int kind, long nanos) {
            Scope s = scope;
            long ss = scopeStamp;
            int at = scopeAt;
            while (k < at) {
                s = outer[at];
                ss = outerStamp[at];
                at = outerAt[at];
            }
            occur(s, ss, at, id, kind, nanos);
        }

        /**
         * An event of {@code kind} (ADD or ADD_WAIT) of name {@code id} for the totals only, of scope {@code s}
         * of stamp {@code ss} entered at depth {@code at}; an {@code at} at or above the stack's depth is a
         * scope entered there without a row. The caller publishes.
         */
        private void occur(Scope s, long ss, int at, int id, int kind, long nanos) {
            int high = at;
            if (id >= ADD_NAMES || eventCount - ROOM >= 4 * rowCount) {
                Scope.each(this, ctx, gen, s, ss, kind == ADD_WAIT ? Scope.WAITED : Scope.TOTAL, id, nanos);
                return;
            }
            Scope x = s;
            long xs = ss;
            while (at >= 0 && at < depth && rowAt[at] == NO_ROW && (stops >>> at & 1) != 0) { // a nested Trace Block cut off
                x = outer[at];
                xs = outerStamp[at];
                at = outerAt[at];
            }
            int anchor = at < 0 || at >= depth ? NO_ROW : rowAt[at];
            if (anchor == NO_ROW && at >= 0 && !x.root) { // under a task cut off: its scope's nested Trace Blocks, lane-less
                Scope.each(this, ctx, gen, x, xs, kind == ADD_WAIT ? Scope.WAITED_NESTED : Scope.TOTAL_NESTED, id, nanos);
            }
            append(anchor, addKey(kind, id, high, at), nanos);
        }

        /**
         * {@link Span#add} of name {@code id} in nested Trace Block {@code sc} of stamp {@code st}, on the
         * calling thread: an event while the thread's lane records inside the nested Trace Block, else to the
         * lane-less totals of it and of every scope enclosing it that still validates.
         */
        static void add(Context ctx, long g, Scope sc, long st, int id, long nanos) {
            Lane l = SLOT.get().current;
            if (l == null || l.ctx != ctx || l.gen != g || !l.add(sc, st, id, nanos)) Scope.each(l, ctx, g, sc, st, Scope.TOTAL, id, nanos);
        }

        /** {@link #add(Context, long, Scope, long, int, long)} on this lane, the caller's; false where {@code sc} is not entered on it. */
        private boolean add(Scope sc, long st, int id, long nanos) {
            Scope s = scope;
            long ss = scopeStamp;
            for (int at = scopeAt; at >= 0; at = outerAt[at]) {
                if (s == sc && ss == st) {
                    occur(s, ss, at, id, ADD, nanos);
                    publish();
                    return true;
                }
                s = outer[at];
                ss = outerStamp[at];
            }
            return false;
        }

        /**
         * Elapsed time of the frame of stamp {@code s} at depth {@code d}: its age while open, its duration once
         * ended, until the depth opens again (then 0). Best effort off the owner.
         */
        long frameElapsed(int d, long s) {
            long[] at = startAt, dur = frameDur;
            if (retired() || at == null || stampAt(d) != s) return 0;
            return d < depth ? Math.max(0, ctx.now() - at[d]) : dur[d];
        }

        /** Start of the frame of stamp {@code s} at depth {@code d} while it is open; 0 once it ended. Best effort off the owner. */
        long frameStart(int d, long s) {
            long[] at = startAt;
            if (retired() || at == null || stampAt(d) != s || d >= depth) return 0;
            return at[d];
        }

        /** Name of the frame of stamp {@code s} at depth {@code d}, until the depth opens again (then null). Best effort off the owner. */
        Name frameName(int d, long s) {
            Name[] n = frameName;
            if (retired() || n == null || stampAt(d) != s) return null;
            return n[d];
        }

        /** The stamp of the latest record opened at depth {@code d}; any thread. */
        long stampAt(int d) { return (long) Handles.LONGS.getOpaque(stampAt, d); }

        /** CPU time since {@link #sampleCpu} of depth {@code k}, read after the end so the read is not timed; -1 if not measured. */
        private long cpuSince(int k) {
            if (cpuMask == 0 || (cpuMask >>> k & 1) == 0) return -1;
            cpuMask &= ~(1L << k);
            long t = ctx.cpuNow();
            return t < 0 ? -1 : Math.max(0, t - cpuAt[k]);
        }

        /** Starts measuring the CPU time of the span at depth {@code d}, unless it is already or the read is -1. */
        void sampleCpu(int d) { if ((cpuMask >>> d & 1) == 0) startCpu(d, ctx.cpuNow()); }

        /** Measures the CPU time of the span at depth {@code d} from {@code t}, a reading of it; -1 is none. */
        void startCpu(int d, long t) {
            if (t < 0) return;
            if (cpuAt == null) cpuAt = new long[MAX_DEPTH];
            cpuAt[d] = t;
            cpuMask |= 1L << d;
        }

        /** Opens a row on top of the stack and hands out the depth's handle; the caller sets the start and publishes. */
        private Trace stack(Name n, int flags) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return NOOP;
            }
            int r = row(n, flags, d == 0 ? NO_ROW : rowAt[d - 1]);
            DUR.setOpaque(rows[r >>> CHUNK_BITS].dur, r & MASK, OPEN);
            rowAt[d] = r;
            depth = d + 1;
            timed &= ~(1L << d);
            return bind(handle(d), d, r);
        }

        /** The handle for a record opening at depth {@code d}: the depth's own, or in a strict trace one lent to it alone. */
        private Trace handle(int d) {
            if (strict) return lend(d);
            Trace h = own[d];
            return h != null ? h : (own[d] = new Trace(this, d));
        }

        /** The spare handles of a strict trace; for tests. */
        int spares() {
            int n = 0;
            for (Trace h = spare; h != null; h = h.link) n++;
            return n;
        }

        /** A handle of its own for a record at depth {@code d} of a strict trace: spare, or new; on lent until the lane retires. */
        private Trace lend(int d) {
            Trace h = spare;
            if (h != null) {
                spare = h.link;
                h.depth = d;
            } else {
                h = new Trace(this, d);
            }
            h.link = lent;
            lent = h;
            return h;
        }

        /**
         * Makes {@code h} the handle of the record opening at depth {@code d}, row {@code r}, with a new stamp,
         * in the lane's scope (for a nested Trace Block its own, entered before).
         */
        private Trace bind(Trace h, int d, int r) {
            long s = ++opens;
            stampAt[d] = s;
            handles[d] = h;
            h.row = r;
            h.scope = scope;
            h.scopeStamp = scopeStamp;
            Span.STAMP.setRelease(h, s);
            return h;
        }

        /** Writes name, parent and flags of a new row, admitted against the limit (or the trace's root). */
        private int row(Name n, int flags, int parent) {
            int r = rowCount;
            Rows[] t = rows;
            int k = r >>> CHUNK_BITS;
            if (k == t.length) ROWS.setRelease(this, t = Arrays.copyOf(t, 2 * k));
            Rows c = t[k];
            if (c == null) t[k] = c = ROW_POOL.take();
            int i = r & MASK;
            c.name[i] = n.id;
            c.parent[i] = parent;
            c.flags[i] = (short) flags;
            rowCount = r + 1;
            return r;
        }

        /** Sets start and duration of a row that is closed from the moment it is published. */
        private void closed(int r, long start, long dur) {
            Rows c = rows[r >>> CHUNK_BITS];
            c.start[r & MASK] = start;
            DUR.setOpaque(c.dur, r & MASK, dur < 0 ? 0L : dur);
        }

        /**
         * Closes the row at depth {@code d}, healing everything above it first: misuse, one for the spans
         * healed and one for each nested Trace Block left open above it. Pops the nested Trace Blocks from
         * {@code d} up and runs their {@code onClose}, the innermost first, and the trace's at its root, which
         * then ends: the trace's lanes retire and its context goes back to the thread's pool.
         */
        void close(int d) { close(d, false); }

        /**
         * {@link #close(int)}; {@code stale}: a trace left open on the thread, closed by {@link Options#fresh()},
         * whose misuse counts in the new trace instead, so nothing here is counted or thrown.
         */
        void close(int d, boolean stale) {
            long now = ctx.now();
            int above = depth - 1 - d, leaked = Long.bitCount(stops >>> d + 1);
            unwind(d, now);
            end(d, now, false);
            depth = d;
            publish();
            long popped = stops >>> d;
            if (popped != 0) closeBlocks(d);
            if (scopeAt >= d) leaveScopes(d);
            stops &= (1L << d) - 1;
            int misused = stale ? 0 : leaked + (above > leaked ? 1 : 0);
            boolean live = ctx.live(gen), top = d == 0 && id == 0 && live;
            if (misused > 0 && live) ctx.misused(gen, misused); // before the consumers: they read the count
            if (d == 0) exitRoot(); // first: what an onClose opens on this thread is not in this lane, closed
            if (top) { // the trace has ended: idle, so its renders read it whole; it retires at its context's close below
                ctx.closing = true;
                idle();
            }
            // strict mode: an onClose's, thrown once the span has closed; all run before the lane retires
            Throwable thrown = popped == 0 ? null : fireBlocks(d, popped);
            if (top) {
                Scope root = ctx.scope;
                Consumer<? super Trace> c = root.onClose;
                List<Consumer<? super Trace>> kept = root.kept;
                root.onClose = null; // the pooled context keeps no consumer
                root.kept = null;
                Throwable t = c == null ? null : fire(c, handles[0]);
                if (thrown == null) thrown = t;
                if (kept != null) for (Consumer<? super Trace> k : kept) k.accept(handles[0]);
                ctx.closing = false;
            }
            if (d == 0 && !top) idle(); // a task lane: may retire now, if its trace has closed
            if (top) {
                Context c = ctx;
                c.close(); // retires this lane, which goes back to the pool, and the others as they go idle
                if (slot != null) slot.giveContext(c);
            }
            if (stale || !strict || !live) return;
            if (thrown != null) throw Context.printerThrew(thrown);
            if (misused > 0) {
                throw new AssertionError("Tempo misuse: " + (leaked > 0 ? "a nested Trace Block left open, closed by an enclosing close"
                        : "span closed while a child span was open"));
            }
        }

        /**
         * Runs the {@code onClose} of the nested Trace Blocks popped at depths {@code d + k}, for the bits
         * {@code k} of {@code popped}, the innermost first; what the first one threw. Each one's record, handle
         * and stamp leave their depth before any runs, so a trace an {@code onClose} opens on this thread takes
         * new ones there and resets no record or handle a consumer was handed; the handle reads its record
         * meanwhile through {@link Scope#firing}. They come back once it ran, unless the depth is open again.
         * Nothing allocates unless a consumer opens a trace at a depth taken off, or several were popped (left
         * open, closed by an enclosing close: a misuse healed).
         */
        private Throwable fireBlocks(int d, long popped) {
            if ((popped & popped - 1) == 0) { // one, closed as it should be: no arrays
                int j = d + Long.numberOfTrailingZeros(popped);
                Scope r = scopes[j];
                if (r.onClose == null && r.kept == null) return null;
                Trace h = handles[j];
                long st = stampAt[j], dur = frameName != null ? frameDur[j] : 0;
                Name fn = frameName != null ? frameName[j] : null;
                scopes[j] = null;
                if (!strict) own[j] = null;
                Throwable t = fireBlock(r, h);
                restore(j, r, h, st, dur, fn);
                return t;
            }
            int n = 64 - Long.numberOfLeadingZeros(popped);
            Scope[] rec = new Scope[n];
            Trace[] hs = new Trace[n];
            long[] st = new long[n], dur = new long[n];
            Name[] fn = new Name[n];
            for (long b = popped; b != 0; b &= b - 1) {
                int k = Long.numberOfTrailingZeros(b), j = d + k;
                rec[k] = scopes[j];
                hs[k] = handles[j];
                st[k] = stampAt[j];
                if (frameName != null) {
                    dur[k] = frameDur[j];
                    fn[k] = frameName[j];
                }
                scopes[j] = null;
                if (!strict) own[j] = null;
            }
            Throwable thrown = null;
            for (long b = popped; b != 0; ) {
                int k = 63 - Long.numberOfLeadingZeros(b), j = d + k;
                b &= ~(1L << k);
                Throwable t = fireBlock(rec[k], hs[k]);
                if (thrown == null) thrown = t;
                restore(j, rec[k], hs[k], st[k], dur[k], fn[k]);
            }
            return thrown;
        }

        /** Runs the {@code onClose} (and a test's kept copies) of record {@code r} with handle {@code h}, dropping it; what it threw. */
        private Throwable fireBlock(Scope r, Trace h) {
            Consumer<? super Trace> c = r.onClose;
            List<Consumer<? super Trace>> kept = r.kept;
            r.onClose = null;
            r.kept = null;
            if (c == null && kept == null) return null;
            r.firing = true;
            try {
                Throwable t = c == null ? null : fire(c, h);
                if (kept != null) for (Consumer<? super Trace> k : kept) k.accept(h);
                return t;
            } finally {
                r.firing = false;
            }
        }

        /** Puts record {@code r}, handle {@code h}, stamp {@code st} (a frame's {@code dur}, {@code fn}) back at depth {@code j} unless open. */
        private void restore(int j, Scope r, Trace h, long st, long dur, Name fn) {
            if (j < depth) return;
            scopes[j] = r;
            handles[j] = h;
            if (!strict) own[j] = h;
            stampAt[j] = st;
            if (fn != null) {
                frameDur[j] = dur;
                frameName[j] = fn;
            }
        }

        /** Runs {@code onClose} consumer {@code c} with handle {@code h}; what it threw, counted as misuse. */
        private Throwable fire(Consumer<? super Trace> c, Trace h) {
            try {
                c.accept(h);
                return null;
            } catch (Throwable t) {
                ctx.misused(gen, 1);
                return t;
            }
        }

        /** Ends every row above depth {@code d}; returns whether one of them was healed. */
        private boolean unwind(int d, long now) {
            boolean healed = false;
            for (int k = depth - 1; k > d; k--) healed |= end(k, now, true);
            depth = d + 1;
            return healed;
        }

        /** Ends the row at depth {@code k} at {@code now}: open phase, flags and events, duration last (commit). */
        private boolean end(int k, long now, boolean heal) {
            if ((timed >>> k & 1) != 0 && phaseAt[k << 1 | ROW] != NO_PHASE) endPhase(k, now, 0);
            int r = rowAt[k];
            if (r == NO_ROW) { // cut off: the totals only
                long dur = Math.max(0, now - startAt[k]);
                occurAt(k, frameName[k].id, ADD, dur);
                frameDur[k] = dur; // from now on the duration
                if ((stops >>> k & 1) != 0) scopes[k].ended(eventCount); // a nested Trace Block: its events end here
                return heal;
            }
            Rows c = rows[r >>> CHUNK_BITS];
            int i = r & MASK;
            if (heal) c.flags[i] |= HEALED;
            long cpu = cpuSince(k);
            if (cpu >= 0) append(r, CPU, cpu);
            long dur = now - c.start[i];
            DUR.setOpaque(c.dur, i, dur < 0 ? 0L : dur);
            return heal;
        }

        // ---- phases (owner thread, the span at depth d is open) ----
        //
        // A phase is a section of its span's timeline, a row under the span that is never on the stack: the
        // span's children stay its children and may cross phase boundaries. The boundaries of a span only
        // move forward: its start, then each phase start and end and named stretch.

        /** Sets up the phase state of the span at depth {@code d}, unless it has one already. */
        private void timing(int d) {
            if ((timed >>> d & 1) != 0) return;
            if (times == null) {
                times = new long[2 * MAX_DEPTH];
                phaseAt = new int[2 * MAX_DEPTH];
            }
            times[d << 1 | MARK] = begunAt(d);
            phaseAt[d << 1 | ROW] = NO_PHASE;
            timed |= 1L << d;
        }

        /** The start of the open span at depth {@code d}: its row's, or a frame's, kept in startAt while open. */
        private long begunAt(int d) {
            int r = rowAt[d];
            return r == NO_ROW ? startAt[d] : rows[r >>> CHUNK_BITS].start[r & MASK];
        }

        /**
         * Starts phase {@code n} of the span at depth {@code d} now, ending the open one at the same instant:
         * a row within the limit; past it, or of a span cut off, cut off, its duration in the totals only.
         */
        void phase(int d, Name n, int flags) {
            boolean drawn = admitPhase(d); // before any change: a strict trace throws past the limit
            timing(d);
            long at = ctx.now();
            if (phaseAt[d << 1 | ROW] != NO_PHASE) endPhase(d, at, 0);
            startPhase(d, n, flags, at, drawn);
            publish();
        }

        /** Whether a phase of the span at depth {@code d} is a row; if not, it is counted as cut off. */
        private boolean admitPhase(int d) {
            Trace h = handles[d]; // its scope is the open span's at d
            if (rowAt[d] != NO_ROW && admit(1, h.scope, h.scopeStamp)) return true;
            countCut(h.scope, h.scopeStamp);
            return false;
        }

        private void startPhase(int d, Name n, int flags, long at, boolean drawn) {
            times[d << 1 | MARK] = at;
            phaseAt[d << 1 | NAME] = n.id;
            times[d << 1 | START] = at;
            if (!drawn) {
                phaseAt[d << 1 | ROW] = ROWLESS;
                return;
            }
            int r = row(n, flags | PHASE, rowAt[d]);
            Rows c = rows[r >>> CHUNK_BITS];
            c.start[r & MASK] = at;
            DUR.setOpaque(c.dur, r & MASK, OPEN);
            phaseAt[d << 1 | ROW] = r;
        }

        /** Ends the open phase at depth {@code d} at {@code at}; one cut off counts in the totals of its scope only. */
        private void endPhase(int d, long at, int flags) {
            int r = phaseAt[d << 1 | ROW];
            long dur = Math.max(0, at - times[d << 1 | START]);
            phaseAt[d << 1 | ROW] = NO_PHASE;
            times[d << 1 | MARK] = at;
            if (r >= 0) {
                Rows c = rows[r >>> CHUNK_BITS];
                c.flags[r & MASK] |= flags;
                DUR.setOpaque(c.dur, r & MASK, dur);
            } else {
                occurAt(d, phaseAt[d << 1 | NAME], ADD, dur);
            }
        }

        /** {@link Span#done(Name)} of the span at depth {@code d}; {@code n} null for none named. */
        void done(int d, Name n, int flags) {
            if (n == null && (timed >>> d & 1) == 0) return; // nothing open, nothing to name
            boolean retro = n != null && ((timed >>> d & 1) == 0 || phaseAt[d << 1 | ROW] == NO_PHASE);
            boolean drawn = retro && admitPhase(d); // before any change: a strict trace throws past the limit
            timing(d);
            long now = ctx.now();
            if (phaseAt[d << 1 | ROW] != NO_PHASE) {
                boolean mismatch = n != null && (flags & MISUSE) == 0 && n.id != phaseAt[d << 1 | NAME];
                if (mismatch) misuse(strict ? "done(" + n + ") while phase " + Name.byId(phaseAt[d << 1 | NAME]) + " is open" : null);
                endPhase(d, now, mismatch ? MISUSE : 0);
            } else if (n != null) {
                long from = times[d << 1 | MARK], dur = Math.max(0, now - from);
                times[d << 1 | MARK] = now;
                if (drawn) closed(row(n, flags | PHASE | RETRO, rowAt[d]), from, dur);
                else occurAt(d, n.id, ADD, dur);
            }
            publish();
        }

        /** {@code n}, not negative, in digits grouped by three with commas, whatever the locale: {@code 1,234}. */
        static String grouped(long n) {
            String d = Long.toString(n);
            StringBuilder b = new StringBuilder(d.length() + d.length() / 3);
            for (int i = 0; i < d.length(); i++) {
                if (i > 0 && (d.length() - i) % 3 == 0) b.append(',');
                b.append(d.charAt(i));
            }
            return b.toString();
        }

        /** Duration {@code dur} of a row that started at {@code start}, or while it is {@link #OPEN} its age at {@code now}. */
        static long duration(long dur, long start, long now) { return dur != OPEN ? dur : Math.max(0, now - start); }

        /** What row {@code r} of directory {@code rows} adds to the totals of {@code id}: its duration, or {@link #OPEN}. */
        static long counted(Rows[] rows, int r, int id) {
            Rows c = rows[r >>> CHUNK_BITS];
            int i = r & MASK;
            return c.name[i] != id || (c.flags[i] & (HANDOFF | UNRUN)) != 0 ? OPEN : (long) DUR.getOpaque(c.dur, i);
        }

        /** The name id of row {@code r} in directory {@code rows}, read after a commit that exposes the row. */
        static int nameOf(Rows[] rows, int r) { return rows[r >>> CHUNK_BITS].name[r & MASK]; }

        /** The name id of row {@code r}. Owner only. */
        int nameOf(int r) { return rows[r >>> CHUNK_BITS].name[r & MASK]; }

        /** Links this lane, its root just opened, into the slot's chain of open lane roots as the current one. */
        private void enterRoot() {
            saved = slot.current;
            slot.current = this;
        }

        /** Unlinks this lane, its root just closed, from the slot's chain of open lane roots, which may close in any order; idle follows. */
        private void exitRoot() {
            if (slot.current == this) {
                slot.current = saved;
            } else {
                for (Lane l = slot.current; l != null; l = l.saved) {
                    if (l.saved == this) {
                        l.saved = saved;
                        break;
                    }
                }
            }
            saved = null;
        }

        /** Flags row {@code r}, also after the lane went idle; false once the lane is retired. */
        boolean flag(int r, int bits) {
            if (!enter()) return false;
            rows[r >>> CHUNK_BITS].flags[r & MASK] |= bits;
            publish();
            leave();
            return true;
        }

        /** Attaches an attribute to row {@code r}, also after the lane went idle; false once the lane is retired. */
        boolean event(int r, int key, long value) {
            if (!enter()) return false;
            if (room()) append(r, key, value);
            else dropped++;
            publish();
            leave();
            return true;
        }

        /** Whether the lane has room for an attribute; see ROOM. */
        private boolean room() { return eventCount - 2 * ROOM < 8 * rowCount; }

        /** Writes an event without publishing it. */
        private void append(int r, int key, long value) {
            int e = eventCount;
            Events[] t = events;
            int k = e >>> CHUNK_BITS;
            if (t == null) EVENTS.setRelease(this, t = new Events[CHUNKS]);
            else if (k == t.length) EVENTS.setRelease(this, t = Arrays.copyOf(t, 2 * k));
            Events c = t[k];
            if (c == null) t[k] = c = EVENT_POOL.take();
            int i = e & MASK;
            c.row[i] = r;
            c.key[i] = key;
            c.value[i] = value;
            eventCount = e + 1;
        }

        /** Owner only: makes a lane whose root has closed writable for a late annotation; false once retired. */
        boolean enter() { return depth > 0 || activate(); }

        void leave() { if (depth == 0) idle(); }

        // The owner stores IDLE then reads retireGen; a close stores retireGen then CASes IDLE->RETIRED. Both
        // accesses are volatile, so at least one side sees the other and retires. The gen makes a request of
        // a closed trace miss the lane once its owner has taken it again for another trace (pooled).
        // The rows of the limit the lane holds go back to the trace first, so no idle lane strands them.
        private void idle() {
            if (credit != 0) {
                ctx.refund(credit, gen);
                credit = 0;
            }
            state = state & ~KIND;
            if (retireGen == gen) retire(gen);
        }

        /** The trace of gen {@code g} has closed: this lane, if still that trace's, retires now or as it goes idle. Any thread. */
        void requestRetire(long g) {
            retireGen = g;
            retire(g);
        }

        /**
         * IDLE -> RETIRED, once, by whichever of the owner and the close gets there, if the lane is still the
         * one of gen {@code g}; then the chunks go back to the pool, a table entry cleared before its chunk is
         * given away, and the lane goes back to its owner's slot, its handles with it, every use of one stale
         * from now on; a strict trace's lent ones go back to its spare ones.
         */
        private void retire(long g) {
            int s = state; // then gen: reset writes the gen before the state
            if ((s & KIND) != IDLE || gen != g || !STATE.compareAndSet(this, s, s | RETIRED)) return;
            Arrays.fill(handles, null);
            for (Trace h = lent, next; h != null; h = next) {
                next = h.link;
                h.link = spare;
                spare = h;
            }
            lent = null;
            Rows[] rs = rows;
            for (int i = 0; i < rs.length && rs[i] != null; i++) {
                Rows c = rs[i];
                rs[i] = null;
                ROW_POOL.give(c);
            }
            Events[] t = events;
            for (int i = 0; t != null && i < t.length && t[i] != null; i++) {
                Events c = t[i];
                t[i] = null;
                EVENT_POOL.give(c);
            }
            if (rs.length > KEEP_CHUNKS) rows = new Rows[CHUNKS];
            if (t != null && t.length > KEEP_CHUNKS) events = null;
            if (slot != null) slot.giveLane(this);
        }

        private void publish() { COMMIT.setRelease(this, (long) rowCount << 32 | eventCount); }

        long committed() { return (long) COMMIT.getAcquire(this); }

        /** The row directory for a reader on any thread, read after {@link #committed()}: it holds every chunk that commit exposes. */
        Rows[] rowChunks() { return (Rows[]) ROWS.getAcquire(this); }

        /** The event directory, as {@link #rowChunks()}; null before the lane's first event. */
        Events[] eventChunks() { return (Events[]) EVENTS.getAcquire(this); }

        // Reads of one row from any thread: the state before (not RETIRED), the row, then the state again; a
        // lane that went idle, retired or was taken again meanwhile may have had the chunk recycled: 0.

        /** Duration of row {@code r}, or its age while open; 0 once retired. Safe from any thread. */
        long elapsed(int r) {
            int st = state;
            Rows k = chunkIn(r, st);
            if (k == null) return 0;
            int i = r & MASK;
            long dur = (long) DUR.getOpaque(k.dur, i), start = k.start[i];
            VarHandle.acquireFence();
            if (state != st) return 0;
            return dur != OPEN ? dur : Math.max(0, ctx.now() - start);
        }

        /** Name id of row {@code r}, or -1 once retired or past the commit. Safe from any thread. */
        int nameIn(int r) {
            int st = state;
            Rows k = chunkIn(r, st);
            if (k == null) return -1;
            int id = k.name[r & MASK];
            VarHandle.acquireFence();
            return state != st ? -1 : id;
        }

        /** Start of row {@code r} from the trace's start, or 0 once retired or past the commit. Safe from any thread. */
        long startIn(int r) {
            int st = state;
            Rows k = chunkIn(r, st);
            if (k == null) return 0;
            long start = k.start[r & MASK];
            VarHandle.acquireFence();
            return state != st ? 0 : start;
        }

        /** The chunk of row {@code r} for any thread, the lane in state {@code st}, or null once retired; the caller checks again after. */
        private Rows chunkIn(int r, int st) {
            if ((st & KIND) == RETIRED) return null;
            long c = committed();
            if (r < 0 || r >= (int) (c >>> 32)) return null;
            return rowChunks()[r >>> CHUNK_BITS];
        }

        /**
         * The phases of row {@code root} and its wall time, read in place with one {@code now}; any thread. A
         * span's phase rows are in start order.
         */
        Tops tops(int root, Tops t) {
            t.clear();
            if (retired()) return t;
            {
                long c = committed();
                int n = (int) (c >>> 32);
                Rows[] rs = rowChunks();
                long now = ctx.now(), base = 0; // the root's start: 0 for a trace's, a nested Trace Block's own
                for (int r = root; r < n; r++) {
                    Rows k = rs[r >>> CHUNK_BITS];
                    int i = r & MASK;
                    if (r != root && (k.parent[i] != root || (k.flags[i] & PHASE) == 0)) continue;
                    long d = (long) DUR.getOpaque(k.dur, i), s = k.start[i];
                    d = duration(d, s, now);
                    if (r == root) {
                        t.total = d;
                        base = s;
                    } else {
                        t.add(k.name[i], s - base, d);
                    }
                }
                return t;
            }
        }
    }

    /**
     * One lane's committed rows and events as a {@link Snapshot} reads them: copied into arrays the shape
     * keeps, so a thread's render reuses them and allocates nothing once they are large enough ({@link
     * Scratch}). The lane's state is read before and after the copy: the owner writes only while ACTIVE and
     * moves to a new epoch whenever it leaves IDLE, so a lane found in the same IDLE state both times was
     * copied complete, final durations and flags included. Otherwise the copy is best effort and its spans
     * are marked {@link SpanView#live}. Every array may be longer than what it holds: {@link #rows} rows,
     * {@code from[rows]} attributes, {@link #sums} events for the totals.
     */
    static final class Shape {
        int lane, rows, sums;
        String thread;
        boolean live;
        long[] start = new long[0], dur = start;
        int[] name = new int[0], parent = name;
        short[] flags = new short[0];
        int[] from = new int[1], attrKey = name; // attributes of row r: [from[r], from[r + 1]), in append order
        long[] attrValue = start;
        long[] link, wait;          // XPARENT and QWAIT by row; null in a lane without tasks (hasLink, hasWait)
        long[] cpu;                 // CPU by row, -1 where not measured; null in a lane without (hasCpu)
        boolean hasLink, hasWait, hasCpu, hasBody, hasHidden;
        int[] sumRow = name, sumKey = name; // the ADD and ADD_WAIT events, for the totals only; of a nested Trace Block
        long[] sumValue = start;            // cut off, those written in it on its lane
        int[] bodyLane, bodyRow;    // by handoff row: the task row linked to it, or -1 (hasBody)
        boolean[] hidden;           // not in its parent's child list: a task drawn at its handoff, or a lost handoff (hasHidden)
        // Child lists over the nodes: the rows and a virtual parent of the lane roots. Entries are nodes of
        // any lane, numbered across the snapshot from each lane's base (Snapshot#laneOf), -1 for none.
        int base;
        int[] first = name, next = name, last = name, prev = name, fill = name; // last, prev, fill: work arrays

        /** A copy of its own, for tests; null for a lane that is retired or whose trace has closed. */
        static Shape of(Lane l) { return of(l, l.state(), null, new Shape()); }

        /** The copy given the state read before it; separate so a test can write in between. */
        static Shape of(Lane l, int before) { return of(l, before, null, new Shape()); }

        /**
         * Lane {@code l} copied into {@code s}, for the snapshot of nested Trace Block {@code block} (null: a whole
         * trace); null as {@link #of(Lane)}.
         */
        static Shape of(Lane l, Scope block, Shape s) { return of(l, l.state(), block, s); }

        private static Shape of(Lane l, int before, Scope block, Shape s) {
            if ((before & Lane.KIND) == Lane.RETIRED || !l.ctx.live(l.gen)) return null;
            s.load(l, l.committed(), block);
            VarHandle.acquireFence(); // the copy's reads stay before the second read of the state
            s.live = (before & Lane.KIND) != Lane.IDLE || l.state() != before;
            return s;
        }

        private static long[] fit(long[] a, int n) { return a != null && a.length >= n ? a : new long[n]; }

        private static int[] fit(int[] a, int n) { return a != null && a.length >= n ? a : new int[n]; }

        private void load(Lane l, long commit, Scope block) {
            lane = l.id;
            thread = l.owner.getName();
            int rows = this.rows = (int) (commit >>> 32), nEvents = (int) commit;
            start = fit(start, rows);
            dur = fit(dur, rows);
            name = fit(name, rows);
            parent = fit(parent, rows);
            if (flags.length < rows) flags = new short[rows];
            hasLink = hasWait = hasCpu = hasBody = hasHidden = false;
            Rows[] rs = l.rowChunks(); // after the commit, read in of()
            for (int o = 0; o < rows; o += Lane.CHUNK) {
                Rows c = rs[o >>> Lane.CHUNK_BITS];
                int n = Math.min(Lane.CHUNK, rows - o);
                System.arraycopy(c.start, 0, start, o, n);
                System.arraycopy(c.name, 0, name, o, n);
                System.arraycopy(c.parent, 0, parent, o, n);
                System.arraycopy(c.flags, 0, flags, o, n);
                for (int i = 0; i < n; i++) dur[o + i] = (long) Lane.DUR.getOpaque(c.dur, i);
            }

            Events[] events = l.eventChunks();
            from = fit(from, rows + 1);
            Arrays.fill(from, 0, rows + 1, 0);
            // of a nested Trace Block cut off, the events from its opening to its end, read with its key's depths
            boolean cut = block != null && block.row == Lane.FRAME;
            int sumFrom = cut ? block.eventsBefore() : 0, sumTo = cut ? block.eventsTo(nEvents) : nEvents, sums = 0;
            for (int e = 0; e < nEvents; e++) {
                Events k = events[e >>> Lane.CHUNK_BITS];
                int i = e & Lane.MASK, kind = k.key[i] & KIND_MASK, r = k.row[i];
                if (kind == ADD || kind == ADD_WAIT) {
                    if (!cut || e >= sumFrom && e < sumTo && addIn(k.key[i], block.depth)) sums++;
                } else if (kind == ATTR_LONG || kind == ATTR_DOUBLE) {
                    from[r + 1]++;
                } else if (kind == XPARENT) {
                    if (!hasLink) Arrays.fill(link = fit(link, rows), 0, rows, -1);
                    hasLink = true;
                    link[r] = k.value[i];
                } else if (kind == QWAIT) {
                    if (!hasWait) Arrays.fill(wait = fit(wait, rows), 0, rows, 0);
                    hasWait = true;
                    wait[r] = k.value[i];
                } else if (kind == CPU) {
                    if (!hasCpu) Arrays.fill(cpu = fit(cpu, rows), 0, rows, -1);
                    hasCpu = true;
                    cpu[r] = k.value[i];
                }
            }
            for (int r = 0; r < rows; r++) from[r + 1] += from[r];
            int attrs = from[rows];
            attrKey = fit(attrKey, attrs);
            attrValue = fit(attrValue, attrs);
            this.sums = sums;
            sumRow = fit(sumRow, sums);
            sumKey = fit(sumKey, sums);
            sumValue = fit(sumValue, sums);
            boolean fills = attrs > 0; // a second pass only for attributes and ADD events
            if (fills) System.arraycopy(from, 0, fill = fit(fill, rows), 0, rows);
            for (int e = 0, n = 0; (fills || n < sums) && e < nEvents; e++) {
                Events k = events[e >>> Lane.CHUNK_BITS];
                int i = e & Lane.MASK, kind = k.key[i] & KIND_MASK;
                if (kind == ADD || kind == ADD_WAIT) {
                    if (cut && (e < sumFrom || e >= sumTo || !addIn(k.key[i], block.depth)) || n == sums) continue;
                    sumRow[n] = k.row[i];
                    sumKey[n] = k.key[i];
                    sumValue[n++] = k.value[i];
                    continue;
                }
                if (!fills || kind != ATTR_LONG && kind != ATTR_DOUBLE) continue;
                int j = fill[k.row[i]]++;
                attrKey[j] = k.key[i];
                attrValue[j] = k.value[i];
            }
        }

        /** Start of a row; of an inline handoff, its task's. */
        long startOf(int r) { return start[inline(r) ? r + 1 : r]; }

        /** Whether handoff row {@code r} ran inline: its task began as the next row, under the handoff's parent. */
        boolean inline(int r) {
            return begun(r) && bodyLane[r] == lane && bodyRow[r] == r + 1 && parent[r + 1] == parent[r]
                    && (flags[r + 1] & UNRUN) == 0;
        }

        void hide(int r) {
            if (!hasHidden) {
                if (hidden == null || hidden.length < rows) hidden = new boolean[rows];
                else Arrays.fill(hidden, 0, rows, false);
                hasHidden = true;
            }
            hidden[r] = true;
        }

        void link(int handoffRow, int laneId, int row) {
            if (!hasBody) {
                Arrays.fill(bodyLane = fit(bodyLane, rows), 0, rows, -1);
                bodyRow = fit(bodyRow, rows);
                hasBody = true;
            }
            bodyLane[handoffRow] = laneId;
            bodyRow[handoffRow] = row;
        }

        boolean begun(int r) { return r < rows && hasBody && bodyLane[r] >= 0; }

        int nodes() { return rows + 1; }

        /** The child lists of this lane's own nodes in start order, numbered from {@code base}. */
        void tree() {
            int top = rows, nodes = nodes();
            int[] last = this.last = fit(this.last, rows + 1), prev = this.prev = fit(this.prev, rows);
            int[] first = this.first = fit(this.first, nodes), next = this.next = fit(this.next, nodes);
            Arrays.fill(first, 0, nodes, -1);
            Arrays.fill(next, 0, nodes, -1);
            Arrays.fill(last, 0, rows + 1, -1);
            for (int r = 0; r < rows; r++) {
                if (hasHidden && hidden[r]) continue;
                int p = parent[r] < 0 ? top : parent[r], a = last[p];
                long s = startOf(r);
                boolean retro = (flags[r] & RETRO) != 0;
                while (a >= 0 && (startOf(a) > s || retro && startOf(a) == s)) a = prev[a];
                int b = a < 0 ? first[p] : next[a]; // r goes between a and b
                prev[r] = a;
                next[r] = b;
                if (a < 0) first[p] = r;
                else next[a] = r;
                if (b < 0) last[p] = r;
                else prev[b] = r;
            }
            for (int x = 0; x < nodes; x++) {
                if (first[x] >= 0) first[x] += base;
                if (next[x] >= 0) next[x] += base;
            }
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * A trace stitched into one tree, as a render reads it: of a nested Trace Block, its subtree, with times
     * from its start. A thread's renders read through one reused in its {@link Scratch} ({@link #read}),
     * whose shapes keep their arrays, so a render allocates nothing once they are large enough; tests take
     * immutable copies of their own ({@link #of(Context)}, {@link Trace#snapshot()}), readable after the
     * trace's close on any thread. A handoff row is drawn as one record with the task linked to it; a handoff
     * without a task, never started.
     */
    static final class Snapshot {
        static final Snapshot EMPTY = new Snapshot(true);

        Shape[] shapes = new Shape[0]; // by lane id, the first lanes of them; null where a lane is not read
        int lanes;                     // the lanes read: shapes[0, lanes)
        private int[] bases = new int[0]; // by lane id: the number of the lane's first node (Shape#base)
        private Totals totals;
        private long now;
        long wall;
        int headerBytes;
        private int dropped, cutOff; // dropped: what a lane dropped and what was cut off
        // The record rendered as the root: lane 0, row 0 for a trace; a nested Trace Block's row, whose subtree
        // alone is rendered, its start (base) the zero point of every time and its thread the first.
        int rootLane, rootRow;
        long base;
        boolean subtree;
        private long cutNanos;       // of a nested Trace Block cut off, which has no row (rootRow < 0): its wall time
        private final boolean frozen; // a copy of its own: its shapes and totals are its alone, and it walks with views of its own
        private boolean[][] rowIn;   // of a frozen nested Trace Block's snapshot: by lane id and row, the rows in its subtree
        private final SpanView view = new SpanView();
        private int[] pathLane = new int[16], pathRow = new int[16], pathId = new int[16]; // the walk's path to its record

        /** A reader to {@link #read} into, or with {@code frozen} a copy's. */
        Snapshot(boolean frozen) { this.frozen = frozen; }

        /** Tests: the trace now, a copy of its own, or {@link #EMPTY} once it has closed. */
        static Snapshot of(Context ctx) { return of(ctx, 0, 0, null); }

        /** Tests: a copy of the subtree of {@code row} in lane {@code lane}, the row of {@code block}; with it null the trace. */
        static Snapshot of(Context ctx, int lane, int row, Scope block) {
            if (ctx.gen <= 0) return EMPTY;
            Snapshot s = new Snapshot(true);
            return s.load(ctx, lane, row, block) ? s : EMPTY;
        }

        /**
         * Reads the subtree of {@code row} in lane {@code lane}, the row of {@code block} (null: the trace), into
         * this reader; false if there is nothing to read, as for {@link #EMPTY}. Inside {@link Context#enterRead},
         * while the trace is open or closing: no lane retires under the read.
         */
        boolean read(Context ctx, int lane, int row, Scope block) { return ctx.gen > 0 && load(ctx, lane, row, block); }

        private boolean load(Context ctx, int lane, int row, Scope block) {
            Scope own = block != null ? block : ctx.scope;
            headerBytes = own.headerBytes;
            int n = ctx.count();
            if (shapes.length < n) shapes = Arrays.copyOf(shapes, frozen ? n : Math.max(n, 2 * shapes.length));
            if (bases.length < n) bases = new int[shapes.length];
            lanes = n;
            // A nested Trace Block's: its own lane and those where a task of it began or was cancelled, as Reach#of reads them;
            // of one cut off, its own lane alone
            int ran = block == null ? -1 : block.row == Lane.FRAME ? 0 : block.lanesRan();
            for (int i = 0; i < n; i++) {
                Lane l = ctx.lane(i);
                Shape s = null;
                if (l != null && (i == lane || (ran & 1 << Math.min(i, 31)) != 0)) {
                    Shape into = frozen ? null : shapes[i];
                    s = Shape.of(l, block, into != null ? into : new Shape());
                }
                if (s == null && !frozen && shapes[i] != null) shapes[i].lane = -1; // kept for its arrays, not read
                if (s != null || frozen) shapes[i] = s;
            }
            now = ctx.now(); // after the copies: whatever they hold (a submit, a start) came before it
            boolean subtree = this.subtree = block != null;
            rootLane = lane;
            rootRow = row;
            Shape top = shape(lane);
            if (subtree && top == null) return false;
            base = subtree && top != null && row >= 0 && row < top.rows ? top.start[row] : 0;
            wall = ctx.wall > 0 ? ctx.wall + base / 1_000_000 : ctx.wall;
            totals = frozen ? own.frozenTotals() : own.totals;
            cutNanos = subtree && row < 0 ? block.frameNanos() : 0;
            // what a lane drops is not known by subtree; what is cut off is, counted per nested Trace Block
            cutOff = subtree ? block.cutOff() : ctx.cutOff();
            dropped = subtree ? cutOff : ctx.dropped() + cutOff;
            rowIn = null;
            for (int i = 0, m = ctx.lostCount(); i < m; i += 2) {
                long x = ctx.lostAt(i);
                Shape s = shape(x);
                int r = (int) x;
                if (s != null && r >= 0 && r < s.rows) s.hide(r);
            }
            // A task whose handoff row is not visible (a live render racing the submit) is left out.
            for (int i = 0; i < n; i++) {
                Shape s = shape(i);
                if (s == null || !s.hasLink) continue;
                for (int r = 0; r < s.rows; r++) {
                    long x = s.link[r];
                    if (x < 0) continue;
                    s.hide(r);
                    Shape t = shape(x);
                    int h = (int) x;
                    if (t != null && h < t.rows && (t.flags[h] & HANDOFF) != 0) t.link(h, s.lane, r);
                }
            }
            for (int i = 0, nodes = 0; i < n; i++) {
                Shape s = shape(i);
                bases[i] = nodes;
                if (s == null) continue;
                s.base = nodes;
                nodes += s.nodes();
                s.tree();
            }
            return true;
        }

        /** The shape of lane {@code id}, if it was read. */
        private Shape shape(int id) {
            Shape s = id >= 0 && id < lanes ? shapes[id] : null;
            return s != null && s.lane == id ? s : null;
        }

        /** The shape of the lane in a {@code laneId << 32 | row} link; null if not read (registered after the read). */
        private Shape shape(long link) { return shape((int) (link >>> 32)); }

        /** Of a frozen nested Trace Block's snapshot, the rows its totals read, by lane id and row; made by the first {@link #total}. */
        private boolean[][] rowIn() {
            boolean[][] in = rowIn;
            if (in != null) return in;
            int[] rows = new int[lanes];
            int[][] parent = new int[lanes][];
            long[][] link = new long[lanes][];
            for (int i = 0; i < lanes; i++) {
                Shape s = shape(i);
                rows[i] = s == null ? 0 : s.rows;
                parent[i] = s == null ? new int[0] : s.parent;
                link[i] = s == null || !s.hasLink ? null : s.link;
            }
            return rowIn = Context.subtree(rootLane, rootRow, rows, parent, link);
        }

        /** The lane of node {@code x}: the last with a base at or below it (lanes not read have no nodes). */
        private int laneOf(int x) {
            int lo = 0, hi = lanes - 1;
            while (lo < hi) {
                int mid = (lo + hi + 1) >>> 1;
                if (bases[mid] <= x) lo = mid;
                else hi = mid - 1;
            }
            return lo;
        }

        private int nextOf(int x) {
            Shape s = shapes[laneOf(x)];
            return s.next[x - s.base];
        }

        /**
         * Visits every recorded span in pre-order with a reused, read-only view, the root first, children in
         * start order. Spans open when the snapshot was taken end at that instant; a handoff is one span on
         * the thread that ran its task. A reader's walk allocates nothing; a copy's makes a view of its own.
         */
        void forEachSpan(SpanVisitor visitor) {
            SpanView v = frozen ? new SpanView() : view;
            int limit = 0; // a record per row at most, whatever the links say
            for (int i = 0; i < lanes; i++) if (shape(i) != null) limit += shapes[i].rows;
            int[] lane = frozen ? new int[16] : pathLane, row = frozen ? new int[16] : pathRow, id = frozen ? new int[16] : pathId;
            int n = 0;
            for (int t = 0; t < lanes; t++) {
                Shape top = shape(t);
                if (top == null || subtree && (top.lane != rootLane || rootRow < 0)) continue;
                for (int g = subtree ? top.base + rootRow : top.first[top.rows]; g >= 0 && n < limit; g = subtree ? -1 : nextOf(g)) {
                    int d = 0;
                    lane[0] = laneOf(g);
                    row[0] = g - shapes[lane[0]].base;
                    id[0] = n;
                    emit(v, shapes[lane[0]], row[0], -1, 0, n++, visitor);
                    while (true) {
                        Shape s = shapes[lane[d]];
                        int p = row[d];
                        if (s.begun(p)) { // a handoff's children are its task's
                            int b = s.bodyLane[p];
                            p = s.bodyRow[p];
                            s = shapes[b];
                        }
                        int c = n < limit ? s.first[p] : -1;
                        if (c < 0) { // no child: the next sibling of this record or of its nearest ancestor
                            for (; d > 0; d--) {
                                c = n < limit ? shapes[lane[d]].next[row[d]] : -1;
                                if (c >= 0) break;
                            }
                            if (c < 0) break;
                            d--;
                        }
                        if (++d == lane.length) {
                            lane = Arrays.copyOf(lane, 2 * d);
                            row = Arrays.copyOf(row, 2 * d);
                            id = Arrays.copyOf(id, 2 * d);
                            if (!frozen) {
                                pathLane = lane;
                                pathRow = row;
                                pathId = id;
                            }
                        }
                        lane[d] = laneOf(c);
                        row[d] = c - shapes[lane[d]].base;
                        id[d] = n;
                        emit(v, shapes[lane[d]], row[d], id[d - 1], d, n++, visitor);
                    }
                }
            }
        }

        private void emit(SpanView v, Shape s, int r, int parent, int depth, int id, SpanVisitor visitor) {
            v.id = id;
            v.parent = parent;
            v.depth = depth;
            v.subShape = s;
            v.row = r;
            int flags = s.flags[r];
            boolean handoff = (flags & HANDOFF) != 0, begun = handoff && s.begun(r);
            Shape b = begun ? shapes[s.bodyLane[r]] : s;
            int br = begun ? s.bodyRow[r] : r;
            long dur = b.dur[br];
            v.shape = b;
            v.live = b.live;
            v.name = Name.byId(b.name[br]);
            v.start = s.start[r];
            v.open = dur == Lane.OPEN;
            v.duration = Lane.duration(dur, b.start[br], now);
            v.flags = begun ? flags | b.flags[br] : flags;
            v.handoff = handoff;
            v.begun = begun;
            v.inline = begun && s.inline(r);
            v.wait = begun ? (b.hasWait ? b.wait[br] : 0) : handoff ? Math.max(0, now - v.start) : 0;
            v.cpu = !b.hasCpu || handoff && !begun ? -1 : b.cpu[br];
            v.attrFrom = b.from[br];
            v.attrTo = b.from[br + 1];
            v.subFrom = begun ? s.from[r] : 0;
            v.subTo = begun ? s.from[r + 1] : 0;
            v.start -= base;
            visitor.visit(v);
        }

        /** Like {@link Trace#total(Name)}; tests. */
        Total total(Name name) {
            if (name == null) return Total.EMPTY;
            int id = name.id;
            long[] sum = Totals.sums();
            boolean[][] rowIn = subtree ? rowIn() : null;
            for (int k = 0; k < lanes; k++) {
                Shape s = shape(k);
                if (s == null) continue;
                boolean[] in = rowIn == null ? null : rowIn[s.lane];
                for (int r = 0; r < s.rows; r++) {
                    int f = s.flags[r];
                    if (s.name[r] != id || (f & HANDOFF) != 0 || in != null && !in[r]) continue;
                    if ((f & TASK) != 0) Totals.waited(sum, s.hasWait ? s.wait[r] : 0);
                    long d = s.dur[r];
                    if (d != Lane.OPEN && (f & UNRUN) == 0) Totals.occurrence(sum, d);
                }
                for (int e = 0; e < s.sums; e++) { // as Trace.total: what only the totals read
                    int r = s.sumRow[e], key = s.sumKey[e];
                    // a nested Trace Block's by its anchor; one cut off has no rows, its events were chosen as they were copied
                    if (addName(key) != id || in != null && !cut() && (r < 0 || r >= in.length || !in[r])) continue;
                    added(key, s.sumValue[e], sum);
                }
            }
            return Totals.merge(totals, id, sum);
        }

        /** {@link #total(Name)} of the name {@code name}; empty for a name never interned. */
        Total total(String name) { return total(Name.find(name)); }

        /** The shape of the root's lane, or null if it has no root. */
        private Shape top() {
            Shape s = shape(rootLane);
            return s == null || rootRow < 0 || rootRow >= s.rows ? null : s; // rootRow < 0: a nested Trace Block cut off
        }

        /** Wall time of the root span: its duration, or while it was open its age when the snapshot was taken. */
        long elapsedNanos() {
            Shape s = top();
            if (s == null) return cutNanos;
            int r = rootRow;
            return Lane.duration(s.dur[r], s.start[r], now);
        }

        /** Like {@link Trace#toHeader()}. */
        String toHeader() { return Header.of(this, headerBytes); }

        /** Like {@link Trace#toHeader(int)}. */
        String toHeader(int maxBytes) { return Header.of(this, maxBytes); }

        /** Like {@link Trace#toLink()}. */
        String toLink() { return toLink(null); }

        /** Like {@link Trace#toLink(String)}. */
        String toLink(String base) { return Link.of(Link.base(base), toHeader()); }

        /** Like {@link Trace#forEachTop}. */
        void forEachTop(TopVisitor visitor) { tops(new Tops()).forEach(visitor); }

        /** Like {@link Trace#toRuntime(int)}. */
        String toRuntime(int digits) { return tops(new Tops()).runtime(digits); }

        /** Like {@link Trace#toRuntime(int, long)}. */
        String toRuntime(int digits, long totalNanos) { return tops(new Tops()).runtime(digits, totalNanos); }

        /** Like {@link Trace#toServerTiming()}. */
        String toServerTiming() { return tops(new Tops()).serverTiming(); }

        /** The root's phases and wall time, into {@code t}. */
        private Tops tops(Tops t) {
            t.clear();
            Shape s = top();
            if (s == null && !cut()) return t;
            t.total = elapsedNanos();
            if (s == null) return t; // cut off: the wall time alone
            for (int r = rootRow + 1; r < s.rows; r++) { // a span's phase rows are in start order, see Lane.tops
                if (s.parent[r] != rootRow || (s.flags[r] & PHASE) == 0) continue;
                t.add(s.name[r], s.start[r] - base, Lane.duration(s.dur[r], s.start[r], now));
            }
            return t;
        }

        int dropped() { return dropped; }

        /** Like {@link Trace#cutOff()}, as the snapshot was taken. */
        int cutOff() { return cutOff; }

        /** Whether this is the snapshot of a nested Trace Block cut off: no row, only its wall time and totals. */
        boolean cut() { return subtree && rootRow < 0; }
    }

    // ---------------------------------------------------------------------------------------------

    /** The root's phases and wall time, for the {@code Runtime} and {@code Server-Timing} renderers. */
    static final class Tops {
        int n;
        long total;
        int[] name = new int[0];
        long[] start = new long[0], dur = new long[0];

        void add(int nameId, long startNanos, long durNanos) {
            if (n == name.length) {
                int m = Math.max(8, 2 * n);
                name = Arrays.copyOf(name, m);
                start = Arrays.copyOf(start, m);
                dur = Arrays.copyOf(dur, m);
            }
            name[n] = nameId;
            start[n] = startNanos;
            dur[n++] = durNanos;
        }

        /** Empties it for the next read. */
        void clear() {
            n = 0;
            total = 0;
        }

        void forEach(TopVisitor visitor) { for (int i = 0; i < n; i++) visitor.visit(Name.byId(name[i]), start[i], dur[i]); }

        String runtime(int digits) { return runtime(digits, total); }

        String runtime(int digits, long totalNanos) { return runtime(digits, totalNanos, new StringBuilder(16 + 32 * n)).toString(); }

        /** The {@code Runtime} text into {@code b}, emptied first. */
        StringBuilder runtime(int digits, long totalNanos, StringBuilder b) {
            b.setLength(0);
            seconds(b, totalNanos, digits).append('s');
            for (int i = 0; i < n; i++) {
                seconds(b.append(i == 0 ? " = " : " + "), dur[i], digits).append("s (");
                b.append(Name.byId(name[i]).text).append(')');
            }
            return b;
        }

        String serverTiming() { return serverTiming(new StringBuilder(16 + 24 * n)).toString(); }

        /** The {@code Server-Timing} value into {@code b}, emptied first. */
        StringBuilder serverTiming(StringBuilder b) {
            b.setLength(0);
            for (int i = 0; i < n; i++) {
                token(b, Name.byId(name[i]).text);
                fixed(b.append(";dur="), dur[i], 6, 3).append(", ");
            }
            return fixed(b.append("total;dur="), total, 6, 3);
        }

        /**
         * Seconds as {@code String.format("%.<digits>f", nanos / 1e9)} would print them in a locale with a
         * decimal point, or for {@code digits < 0} as {@code Double.toString(nanos / 1e9)}. Below 10^15 ns
         * the shortest repr of that double is the exact decimal of the nanoseconds, so rounding the exact
         * value half up is what the formatter does; above, the double's own digits are rounded.
         */
        static StringBuilder seconds(StringBuilder b, long nanos, int digits) {
            if (digits < 0) return b.append(nanos / 1e9);
            if (nanos > -1_000_000_000_000_000L && nanos < 1_000_000_000_000_000L) return fixed(b, nanos, 9, digits);
            return b.append(new BigDecimal(Double.toString(nanos / 1e9)).setScale(digits, RoundingMode.HALF_UP).toPlainString());
        }

        private static final long[] POW10 = {1L, 10L, 100L, 1_000L, 10_000L, 100_000L, 1_000_000L,
                10_000_000L, 100_000_000L, 1_000_000_000L};

        /** {@code value / 10^scale} (scale at most 9) with {@code digits} decimals, rounded half up. */
        static StringBuilder fixed(StringBuilder b, long value, int scale, int digits) {
            if (value < 0) {
                b.append('-');
                value = value == Long.MIN_VALUE ? Long.MAX_VALUE : -value;
            }
            int shown = Math.min(digits, scale);
            long unit = POW10[scale - shown], q = value / unit;
            if (2 * (value % unit) >= unit) q++;
            long p = POW10[shown];
            b.append(q / p);
            if (digits == 0) return b;
            b.append('.');
            for (long f = q % p, m = p / 10; m > 0; m /= 10) b.append((char) ('0' + f / m % 10));
            for (int i = shown; i < digits; i++) b.append('0');
            return b;
        }

        /** The name lower-cased, each run of characters outside {@code [a-z0-9]} replaced by one {@code -}. */
        static void token(StringBuilder b, String text) {
            boolean run = false;
            for (int i = 0; i < text.length(); i++) {
                char c = text.charAt(i);
                if (c >= 'A' && c <= 'Z') c += 'a' - 'A';
                if (c >= 'a' && c <= 'z' || c >= '0' && c <= '9') {
                    b.append(c);
                    run = false;
                } else if (!run) {
                    b.append('-');
                    run = true;
                }
            }
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * Writes a {@link Snapshot} as a {@code Tempo-Timing} v1 value in the canonical form of FORMAT.md §7, in
     * two walks: the first numbers the threads and names, the second writes the records. Records deeper
     * than {@link #MAX_DEPTH} and the lane-level nodes besides the root are left out with their subtrees
     * and counted as dropped, as is what was cut off. A value over its limit goes down the {@link Ladder},
     * whose aggregates are the only ones on the wire.
     */
    static final class Header implements SpanVisitor {
        static final int MAX_DEPTH = 35, MIN_BYTES = 256;
        static final char[] DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz".toCharArray();
        static final char[] HEX = "0123456789ABCDEF".toCharArray(); // upper case, as percent-encoding has it

        private Snapshot snap;
        private int[] nameIndex = new int[64]; // by name id: wire index + 1; -1 for an attribute key not numbered yet
        private int[] laneIndex = new int[8];  // by lane id: wire thread index + 1, 0 for a lane no record uses
        private int[] laneOrder = new int[8];  // lane ids by wire thread index, threads of them
        private int[] order = new int[16], keys = new int[16]; // name ids by wire index; keys by first use
        private int names, nKeys, threads, nameBound;
        private final long[] cur = new long[MAX_DEPTH + 2];
        private final int[] threadAt = new int[MAX_DEPTH + 1];
        private boolean second; // the second walk, which writes the records to out
        private StringBuilder out;
        private int records, skip;
        private long rootDur, left, nonFinite; // left: spans left out
        private long dropped; // x=0.dropped
        private long unwritten; // what the fallback stands for: every span but the root, as dropped

        /** An encoder to {@link #reset}, reused by its thread's renders ({@link Scratch}). */
        Header() {}

        /** Makes this the encoder of {@code snap}, its tables cleared. */
        private Header reset(Snapshot snap) {
            this.snap = snap;
            int bound = nameBound(snap);
            if (nameIndex.length < bound) nameIndex = new int[Math.max(bound, 2 * nameIndex.length)];
            Arrays.fill(nameIndex, 0, bound, 0);
            nameBound = bound;
            if (laneIndex.length < snap.lanes) {
                laneIndex = new int[Math.max(snap.lanes, 2 * laneIndex.length)];
                laneOrder = new int[laneIndex.length];
            }
            Arrays.fill(laneIndex, 0, snap.lanes, 0);
            names = nKeys = threads = records = 0;
            second = false;
            out = null;
            skip = 0;
            rootDur = left = nonFinite = dropped = unwritten = 0;
            return this;
        }

        /** The value of {@code s} in at most {@code maxBytes}, as {@link Trace#toHeader(int)}; empty without a root, unless cut off. */
        static String of(Snapshot s, int maxBytes) {
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                return of(s, maxBytes, x);
            } finally {
                slot.giveBack(x);
            }
        }

        /** {@link #of(Snapshot, int)} with the thread's scratch {@code x}: the value is the one String it allocates. */
        static String of(Snapshot s, int maxBytes, Scratch x) {
            StringBuilder b = write(s, maxBytes, x);
            return b == null ? "" : b.toString();
        }

        /**
         * Writes the value of {@code s} in at most {@code maxBytes} into one of {@code x}'s builders: the whole
         * value if it fits; else, from {@link #MIN_BYTES}, the first step of the ladder that fits; else the
         * fallback. That builder, or null for an empty value.
         */
        static StringBuilder write(Snapshot s, int maxBytes, Scratch x) {
            Header h = x.header.reset(s);
            StringBuilder b = x.text;
            long unwritten, rootDur;
            if (h.write(b)) {
                if (b.length() <= maxBytes) return b;
                if (maxBytes >= MIN_BYTES) {
                    StringBuilder steps = x.steps;
                    if (x.ladder.reset(b).step(maxBytes, steps)) return steps;
                }
                unwritten = h.unwritten;
                rootDur = h.rootDur;
            } else if (s.cut()) { // a nested Trace Block cut off: nothing to draw, so the fallback
                unwritten = s.dropped();
                rootDur = s.elapsedNanos();
            } else {
                return null;
            }
            b.setLength(0);
            b36(b.append("v1;x=0."), unwritten);
            b36(b.append(";T=%3F;N=%3F;S=00.0."), us(rootDur));
            return b.append(";e=1");
        }

        /** More than the largest name id the snapshot uses: span names and attribute keys. */
        private static int nameBound(Snapshot s) {
            int max = -1;
            for (int i = 0; i < s.lanes; i++) {
                Shape p = s.shapes[i];
                if (p == null || p.lane != i) continue;
                for (int r = 0; r < p.rows; r++) max = Math.max(max, p.name[r]);
                for (int a = 0, n = p.from[p.rows]; a < n; a++) max = Math.max(max, p.attrKey[a] >>> KIND_BITS);
            }
            return max + 1;
        }

        /** The first walk: numbers threads and names, counts what is dropped; false without a root. */
        private boolean prepare() {
            snap.forEachSpan(this);
            if (records == 0) return false;
            for (int i = 0; i < nKeys; i++) if (nameIndex[keys[i]] < 0) number(keys[i]);
            // the root's thread is thread 0; the others follow by lane id
            int n = 0, root = snap.rootLane;
            if (laneIndex[root] != 0) laneIndex[laneOrder[n] = root] = ++n;
            for (int l = 0; l < snap.lanes; l++) if (l != root && laneIndex[l] != 0) laneIndex[laneOrder[n] = l] = ++n;
            threads = n;
            dropped = snap.dropped() + left + nonFinite; // what is cut off counts as dropped (snap.dropped)
            unwritten = dropped + records - 1;
            second = true;
            records = 0;
            skip = -1;
            return true;
        }

        /** Writes the whole value into {@code b}; false if the snapshot has no root. */
        private boolean write(StringBuilder b) {
            if (!prepare()) return false;
            b.setLength(0);
            b.append("v1");
            if (snap.wall > 0) b36(b.append(";w="), snap.wall);
            lost(b, 0, dropped);
            boolean live = false;
            for (int i = 0; i < threads; i++) {
                if (!snap.shapes[laneOrder[i]].live) continue;
                b36(b.append(live ? "." : ";l="), i);
                live = true;
            }
            b.append(";T=");
            for (int i = 0; i < threads; i++) name(i == 0 ? b : b.append(':'), snap.shapes[laneOrder[i]].thread);
            b.append(";N=");
            for (int i = 0; i < names; i++) name(i == 0 ? b : b.append(':'), Name.byId(order[i]).text);
            b.append(";S=");
            out = b;
            snap.forEachSpan(this);
            b36(b.append(";e="), records);
            return true;
        }

        @Override
        public void visit(SpanView v) {
            int d = v.depth;
            if (skip >= 0 && d > skip || d > MAX_DEPTH || d == 0 && records > 0) {
                if (skip < 0 || d <= skip) skip = d; // left out with its subtree
                if (!second) left++;
                return;
            }
            skip = -1;
            if (!second) count(v);
            else record(out, v);
            records++;
        }

        /** First walk: numbers the record's thread, name and attribute keys. */
        private void count(SpanView v) {
            if (records == 0) rootDur = v.duration;
            if (!unrun(v)) laneIndex[v.shape.lane] = 1;
            if (nameIndex[v.name.id] <= 0) number(v.name.id);
            for (int i = 0, n = v.attributes(); i < n; i++) {
                if (!first(v, i)) continue;
                int j = last(v, i), key = v.key(j) >>> KIND_BITS;
                if (!finite(v, j)) {
                    nonFinite++;
                } else if (nameIndex[key] == 0) {
                    nameIndex[key] = -1;
                    if (nKeys == keys.length) keys = Arrays.copyOf(keys, 2 * nKeys);
                    keys[nKeys++] = key;
                }
            }
        }

        private void number(int id) {
            if (names == order.length) order = Arrays.copyOf(order, 2 * names);
            order[names++] = id;
            nameIndex[id] = names;
        }

        /** Second walk: {@code depth nameIdx.startDelta.dur [@thread] [~wait] [*cpu] [^flags] [:key=value]}. */
        private void record(StringBuilder b, SpanView v) {
            int d = v.depth;
            if (records > 0) b.append('/');
            long previous = cur[d], start = start(v);
            b36(b36(b36(b.append(DIGITS[d]), nameIndex[v.name.id] - 1).append('.'), start - previous).append('.'), us(v.duration));
            int thread = thread(v);
            if (d > 0 && thread != threadAt[d - 1]) b36(b.append('@'), thread);
            tail(b, v.handoff && !v.inline, false, us(v.wait), 0, v.cpu >= 0 ? us(v.cpu) : -1, 0, 0, 0, 0, 0, flags(v));
            for (int i = 0, n = v.attributes(); i < n; i++) {
                if (!first(v, i)) continue;
                int j = last(v, i);
                if (!finite(v, j)) continue;
                b36(b.append(':'), nameIndex[v.key(j) >>> KIND_BITS] - 1).append('=');
                if ((v.key(j) & KIND_MASK) == ATTR_DOUBLE) number(b, Double.longBitsToDouble(v.value(j)));
                else b.append(v.value(j));
            }
        }

        /**
         * The part of a record after its thread, as {@link #record} and the {@link Ladder} write it: {@code
         * [~wait[.waitMax]] [*cpu] [+count.min.max.extent.maxAt] [^flags]}, the wait if {@code waits}, its
         * maximum and the aggregate fields if {@code aggregate}; times in microseconds, {@code cpu} -1 for
         * none, {@code flags} by bit in {@link #FLAG_TEXT}'s order.
         */
        static void tail(StringBuilder b, boolean waits, boolean aggregate, long wait, long waitMax, long cpu,
                long count, long min, long max, long extent, long maxAt, int flags) {
            if (waits) {
                b36(b.append('~'), wait);
                if (aggregate) b36(b.append('.'), waitMax);
            }
            if (cpu >= 0) b36(b.append('*'), cpu);
            if (aggregate) {
                b36(b36(b36(b.append('+'), count).append('.'), min).append('.'), max);
                b36(b36(b.append('.'), extent).append('.'), maxAt);
            }
            if (flags != 0) b.append('^').append(FLAG_TEXT[flags]);
        }

        /** The {@code ;x=folded.dropped} field of a value, if either is not 0. */
        static void lost(StringBuilder b, long folded, long dropped) {
            if (folded > 0 || dropped > 0) b36(b36(b.append(";x="), folded).append('.'), dropped);
        }

        /** The record's start in microseconds, delta-coded against its previous sibling or parent (FORMAT.md §6.5). */
        private long start(SpanView v) {
            int d = v.depth;
            long start = Math.max(cur[d], us(v.start + (v.inline ? v.wait : 0)));
            cur[d] = cur[d + 1] = start;
            return start;
        }

        /** The record's wire thread index; an unrun task's is its parent's, as the wire omits it. */
        private int thread(SpanView v) {
            int d = v.depth;
            int thread = d == 0 ? 0 : unrun(v) ? threadAt[d - 1] : laneIndex[v.shape.lane] - 1;
            threadAt[d] = thread;
            return thread;
        }

        /** The record's flags, by bit in {@link #FLAG_TEXT}'s order {@code fconwmp}. */
        private static int flags(SpanView v) {
            int f = v.flags;
            return ((f & FAILED) != 0 ? 1 : 0) | ((f & CANCELLED) != 0 ? 2 : 0) | (v.open ? 4 : 0)
                    | (v.neverStarted() ? 8 : 0) | ((f & WAIT) != 0 ? 16 : 0) | ((f & (HEALED | MISUSE)) != 0 ? 32 : 0)
                    | ((f & PHASE) != 0 ? 64 : 0);
        }

        /** The flags of a record on the wire: bit i of {@link #flags} is {@code FLAG_CHARS.charAt(i)}. */
        static final String FLAG_CHARS = "fconwmp";
        /** The flag strings by {@link #flags} bits: {@link #FLAG_CHARS}, in that order. */
        private static final String[] FLAG_TEXT = new String[128];

        static {
            for (int m = 0; m < 128; m++) {
                StringBuilder b = new StringBuilder(7);
                for (int i = 0; i < 7; i++) if ((m & 1 << i) != 0) b.append(FLAG_CHARS.charAt(i));
                FLAG_TEXT[m] = b.toString();
            }
        }

        /** A task cancelled before it began: on its parent's thread (§6.5). */
        private static boolean unrun(SpanView v) { return (v.flags & UNRUN) != 0; }

        /** Whether attribute {@code i} is the first of its key, which is written at its place with the last value. */
        private static boolean first(SpanView v, int i) {
            int key = v.key(i) >>> KIND_BITS;
            for (int k = 0; k < i; k++) if (v.key(k) >>> KIND_BITS == key) return false;
            return true;
        }

        private static int last(SpanView v, int i) {
            int key = v.key(i) >>> KIND_BITS, j = i;
            for (int k = i + 1, n = v.attributes(); k < n; k++) if (v.key(k) >>> KIND_BITS == key) j = k;
            return j;
        }

        private static boolean finite(SpanView v, int j) {
            return (v.key(j) & KIND_MASK) != ATTR_DOUBLE || Double.isFinite(Double.longBitsToDouble(v.value(j)));
        }

        static long us(long nanos) { return nanos <= 0 ? 0 : nanos / 1000; }

        /** Appends {@code v}, at least 0, in lowercase base 36. */
        static StringBuilder b36(StringBuilder b, long v) {
            if (v <= 0) return b.append('0');
            int from = b.length();
            for (; v > 0; v /= 36) b.append(DIGITS[(int) (v % 36)]);
            for (int i = from, j = b.length() - 1; i < j; i++, j--) {
                char c = b.charAt(i);
                b.setCharAt(i, b.charAt(j));
                b.setCharAt(j, c);
            }
            return b;
        }

        /**
         * Appends a name: {@code A-Z a-z 0-9 . -} as themselves, a space as {@code _}, every other UTF-8 byte
         * as {@code %XX}; an unpaired surrogate as {@code ?}, a null name as {@code %3F}, and the empty name
         * (of an unnamed span) as nothing.
         */
        static void name(StringBuilder b, String s) {
            if (s == null) {
                escape(b, '?');
                return;
            }
            for (int i = 0, n = s.length(); i < n; i++) {
                int c = s.charAt(i);
                if (c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '.' || c == '-') {
                    b.append((char) c);
                } else if (c == ' ') {
                    b.append('_');
                } else if (c < 0x80) {
                    escape(b, c);
                } else if (c < 0x800) {
                    escape(b, 0xC0 | c >> 6);
                    escape(b, 0x80 | c & 0x3F);
                } else if (!Character.isSurrogate((char) c)) {
                    escape(b, 0xE0 | c >> 12);
                    escape(b, 0x80 | c >> 6 & 0x3F);
                    escape(b, 0x80 | c & 0x3F);
                } else if (Character.isHighSurrogate((char) c) && i + 1 < n && Character.isLowSurrogate(s.charAt(i + 1))) {
                    int p = Character.toCodePoint((char) c, s.charAt(++i));
                    escape(b, 0xF0 | p >> 18);
                    escape(b, 0x80 | p >> 12 & 0x3F);
                    escape(b, 0x80 | p >> 6 & 0x3F);
                    escape(b, 0x80 | p & 0x3F);
                } else {
                    escape(b, '?');
                }
            }
        }

        private static void escape(StringBuilder b, int octet) { b.append('%').append(HEX[octet >> 4]).append(HEX[octet & 15]); }

        /**
         * Appends a finite double as {@code printf("%.6f")} would, then without trailing zeros and point,
         * {@code -0} as {@code 0}. The six-digit rounding is exact (half to even on the binary value):
         * one fused multiply-add tells whether the product's rounding moved it across a half, and a value
         * at an exact half, or too large for a long, goes through {@link BigDecimal}.
         */
        static void number(StringBuilder b, double v) {
            if (v == Math.rint(v) && Math.abs(v) < 0x1p62) {
                b.append((long) v); // -0.0 is 0
                return;
            }
            long q;
            double r = Math.rint(v * 1e6), e = Math.fma(v, 1e6, -r); // e: the exact v * 1e6 - r, rounded once
            if (Math.abs(r) >= 0x1p52 || Math.abs(e) == 0.5) {
                BigDecimal d = new BigDecimal(v).setScale(6, RoundingMode.HALF_EVEN);
                b.append(d.signum() == 0 ? "0" : d.stripTrailingZeros().toPlainString());
                return;
            }
            q = (long) (e > 0.5 ? r + 1 : e < -0.5 ? r - 1 : r);
            if (q == 0) {
                b.append('0');
                return;
            }
            if (q < 0) {
                b.append('-');
                q = -q;
            }
            b.append(q / 1_000_000);
            long f = q % 1_000_000;
            if (f == 0) return;
            b.append('.');
            for (long m = 100_000; f != 0; m /= 10) {
                b.append((char) ('0' + f / m));
                f %= m;
            }
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * The ladder of FORMAT.md §7.1, for a value over its byte limit. It reads the value as a decoder
     * does (absolute starts in microseconds, threads and names by their index in the value's tables) and
     * walks the steps, writing the value anew after each change and stopping at the first that fits:
     * <ol>
     * <li>fold each group of same-name siblings, handoffs apart from the rest, into one aggregate,
     *     largest group first; failed records and the slowest one stay single;</li>
     * <li>drop the deepest level, one at a time, while it is 3 or deeper;</li>
     * <li>drop the attributes;</li>
     * <li>drop depth 2: the root and its children remain.</li>
     * </ol>
     * The tables shrink to what the remaining records use. A record left out counts as dropped, an
     * aggregate by its count, which then no longer counts as folded. A step with too many records left to
     * fit is not written, so a large value is written only near its last steps. It reads only values
     * {@link Header#write} wrote, so it checks nothing, and those have no aggregates: only its folds make them.
     */
    static final class Ladder {
        private static final int F = 1, P = 64; // failed, phase

        private CharSequence value;
        private int wallFrom = -1, wallTo;  // the w= digits in value, or -1
        private int threads, names;         // T and N entries, as ranges of value
        private int[] threadFrom = new int[8], threadTo = new int[8], nameFrom = new int[8], nameTo = new int[8];
        private boolean[] live = new boolean[8]; // by thread index
        private long folded, dropped;
        private int n;
        private int pos, attrs, end;
        private int[] depth = new int[0], parent = depth, name = depth, thread = depth, flags = depth, attrFrom = depth, attrTo = depth;
        // wait: -1 for none (an aggregate's wait sum); cpu: -1 for none; count: 0 for a single record
        private long[] start = new long[0], dur = start, wait = start, cpu = start, count = start, key = start;
        // An aggregate's other fields, FIELDS longs from agg[record] in aggs: only aggregates have them, few of the records
        private static final int MIN = 0, MAX = 1, EXTENT = 2, MAX_AT = 3, WAIT_MAX = 4, FIELDS = 5;
        private int[] agg = depth; // by record: where its aggregate fields start in aggs, while its count is not 0
        private long[] aggs = new long[16 * FIELDS];
        private int aggsUsed;
        private int[] attrKey = new int[16], valueFrom = new int[16], valueTo = new int[16];
        private boolean[] removed = new boolean[0];
        private int[] kept = depth; // the records not removed as of the last compact(), in order: keptCount of them
        private int keptCount, alive; // alive: the records not removed
        private boolean attributes = true, prune = true;
        private List<String> tried; // tests: every value written
        private int[] nameNew = new int[8], nameOrder = new int[8], threadNew = new int[8];
        private final int[] threadAt = new int[Header.MAX_DEPTH + 1], path = new int[Header.MAX_DEPTH + 1];
        private final long[] cur = new long[Header.MAX_DEPTH + 2];
        // step 1's groups: the records by (parent, name, waits) in ord; the groups as runs of it in groupFrom/groupTo
        private int[] ord = depth, groupFrom = depth, groupTo = depth, groupFirst = depth, groupSize = depth, groupSlowest = depth;
        private int[] groupOrder = depth, members = depth;

        /** A ladder to {@link #reset}, reused by its thread's renders ({@link Scratch}). */
        Ladder() {}

        /** Tests: the ladder of {@code value}. */
        Ladder(CharSequence value) { reset(value); }

        private static int[] fit(int[] a, int n) { return a.length >= n ? a : new int[Math.max(n, 2 * a.length)]; }

        private static long[] fit(long[] a, int n) { return a.length >= n ? a : new long[Math.max(n, 2 * a.length)]; }

        /** Reads {@code value}, a whole value {@link Header#write} wrote, for {@link #run}. */
        Ladder reset(CharSequence value) {
            this.value = value;
            wallFrom = -1;
            folded = dropped = 0;
            threads = names = attrs = aggsUsed = 0;
            attributes = prune = true;
            tried = null;
            int s = indexOf(value, ";S=", 0), e = lastIndexOf(value, ";e=");
            end = e;
            int lFrom = -1, lTo = -1, tFrom = 0, tTo = 0, nFrom = 0, nTo = 0;
            for (int i = 3, j; i < s; i = j + 1) { // the fields after "v1;"
                j = indexOf(value, ";", i);
                int f = i + 2; // the field's value: [f, j)
                switch (value.charAt(i)) {
                    case 'w':
                        wallFrom = f;
                        wallTo = j;
                        break;
                    case 'x':
                        pos = f;
                        folded = num();
                        pos++;
                        dropped = num();
                        break;
                    case 'l':
                        lFrom = f;
                        lTo = j;
                        break;
                    case 'T':
                        tFrom = f;
                        tTo = j;
                        break;
                    default:
                        nFrom = f;
                        nTo = j;
                }
            }
            for (int i = tFrom; ; ) { // an empty name is one too
                int j = i;
                while (j < tTo && value.charAt(j) != ':') j++;
                if (threads == threadFrom.length) {
                    threadFrom = Arrays.copyOf(threadFrom, 2 * threads);
                    threadTo = Arrays.copyOf(threadTo, 2 * threads);
                }
                threadFrom[threads] = i;
                threadTo[threads++] = j;
                if (j == tTo) break;
                i = j + 1;
            }
            for (int i = nFrom; ; ) {
                int j = i;
                while (j < nTo && value.charAt(j) != ':') j++;
                if (names == nameFrom.length) {
                    nameFrom = Arrays.copyOf(nameFrom, 2 * names);
                    nameTo = Arrays.copyOf(nameTo, 2 * names);
                }
                nameFrom[names] = i;
                nameTo[names++] = j;
                if (j == nTo) break;
                i = j + 1;
            }
            if (live.length < threads) live = new boolean[Math.max(threads, 2 * live.length)];
            Arrays.fill(live, 0, threads, false);
            for (pos = lFrom; lFrom >= 0 && pos < lTo; pos++) live[(int) num()] = true; // pos++: past the '.'
            int records = 1;
            for (int i = s + 3; i < e; i++) if (value.charAt(i) == '/') records++;
            n = records;
            depth = fit(depth, n);
            parent = fit(parent, n);
            name = fit(name, n);
            thread = fit(thread, n);
            flags = fit(flags, n);
            attrFrom = fit(attrFrom, n);
            attrTo = fit(attrTo, n);
            start = fit(start, n);
            dur = fit(dur, n);
            wait = fit(wait, n);
            cpu = fit(cpu, n);
            count = fit(count, n);
            agg = fit(agg, n);
            if (removed.length < n) removed = new boolean[Math.max(n, 2 * removed.length)];
            Arrays.fill(removed, 0, n, false);
            Arrays.fill(count, 0, n, 0L);
            Arrays.fill(flags, 0, n, 0);
            if (nameNew.length < names) {
                nameNew = new int[Math.max(names, 2 * nameNew.length)];
                nameOrder = new int[nameNew.length];
            }
            if (threadNew.length < threads) threadNew = new int[Math.max(threads, 2 * threadNew.length)];
            pos = s + 3;
            for (int i = 0; i < n; i++, pos++) { // pos++: past the '/' or ';' that ends the record
                int d = Character.digit(value.charAt(pos++), 36);
                depth[i] = d;
                parent[i] = d == 0 ? -1 : path[d - 1];
                path[d] = i;
                name[i] = (int) num();
                pos++;
                start[i] = cur[d] + num();
                cur[d] = cur[d + 1] = start[i];
                pos++;
                dur[i] = num();
                thread[i] = d == 0 ? 0 : thread[parent[i]];
                wait[i] = cpu[i] = -1;
                if (at('@')) thread[i] = at('_') ? -1 : (int) num();
                if (at('~')) wait[i] = num();
                if (at('*')) cpu[i] = num();
                if (at('^')) for (int k; pos < e && (k = Header.FLAG_CHARS.indexOf(value.charAt(pos))) >= 0; pos++) flags[i] |= 1 << k;
                attrFrom[i] = attrs;
                while (at(':')) {
                    if (attrs == attrKey.length) {
                        attrKey = Arrays.copyOf(attrKey, 2 * attrs);
                        valueFrom = Arrays.copyOf(valueFrom, 2 * attrs);
                        valueTo = Arrays.copyOf(valueTo, 2 * attrs);
                    }
                    attrKey[attrs] = (int) num();
                    valueFrom[attrs] = ++pos; // past '='
                    for (char c; (c = value.charAt(pos)) != '/' && c != ';' && c != ':'; ) pos++;
                    valueTo[attrs++] = pos;
                }
                attrTo[i] = attrs;
            }
            kept = fit(kept, n);
            for (int i = 0; i < n; i++) kept[i] = i;
            keptCount = alive = n;
            return this;
        }

        private static int indexOf(CharSequence v, String part, int from) {
            for (int i = from, m = v.length() - part.length(); i <= m; i++) if (startsWith(v, part, i)) return i;
            return -1;
        }

        private static int lastIndexOf(CharSequence v, String part) {
            for (int i = v.length() - part.length(); i >= 0; i--) if (startsWith(v, part, i)) return i;
            return -1;
        }

        private static boolean startsWith(CharSequence v, String part, int at) {
            for (int k = 0; k < part.length(); k++) if (v.charAt(at + k) != part.charAt(k)) return false;
            return true;
        }

        /** Tests: writes every step, also those too long to fit, and adds each value written to {@code tried} (if not null). */
        Ladder unpruned(List<String> tried) {
            prune = false;
            this.tried = tried;
            return this;
        }

        private boolean at(char c) {
            if (value.charAt(pos) != c) return false;
            pos++;
            return true;
        }

        /** A base-36 number at {@code pos}. */
        private long num() {
            long v = 0;
            for (char c; pos < value.length() && ((c = value.charAt(pos)) >= '0' && c <= '9' || c >= 'a' && c <= 'z'); pos++) {
                v = v * 36 + Character.digit(c, 36);
            }
            return v;
        }

        /** The first step whose value is at most {@code maxBytes} long, written into {@code b}; null if none is. */
        String run(int maxBytes, StringBuilder b) { return step(maxBytes, b) ? b.toString() : null; }

        /** Writes the first step whose value is at most {@code maxBytes} long into {@code b}; false if none is. */
        boolean step(int maxBytes, StringBuilder b) {
            int groups = groups();
            for (int k = 0; k < groups; k++) {
                int g = groupOrder[k];
                if (fold(g) && fits(maxBytes, b)) return true;
            }
            for (int d; (d = deepest()) >= 3; ) if (drop(d) && fits(maxBytes, b)) return true;
            if (attrs > 0) {
                attributes = false;
                if (fits(maxBytes, b)) return true;
            }
            return drop(2) && fits(maxBytes, b);
        }

        /**
         * Whether the step fits, written into {@code b} unless it cannot: a record takes at least 6 bytes and
         * a '/' before the next, the fields around the records at least 15, so a value of {@code alive}
         * records is longer than {@code 7 * alive + 13} and is not written.
         */
        private boolean fits(int maxBytes, StringBuilder b) {
            if (prune && 7L * alive + 13 > maxBytes) return false;
            write(b);
            if (tried != null) tried.add(b.toString());
            return b.length() <= maxBytes;
        }

        private boolean waits(int r) { return wait[r] >= 0; }

        /** New aggregate fields for record {@code r}, which a fold makes an aggregate: where they start in {@code aggs}. */
        private int slot(int r) {
            if (aggsUsed == aggs.length) aggs = Arrays.copyOf(aggs, 2 * aggs.length);
            agg[r] = aggsUsed;
            aggsUsed += FIELDS;
            return agg[r];
        }

        /**
         * Step 1's groups: the children of one parent with one name, handoffs (records with a queue wait)
         * apart from the rest, phases never. Each folds into its first record those it folds: all but the
         * failed records and the slowest one (the first of equals). Only groups that fold two or more, the
         * most first, then by their first record (groupOrder); their number. No record is an aggregate yet,
         * and none is in two groups, so each fold folds single records only.
         */
        private int groups() {
            // The records but phases, ordered by (parent, name, waits), then by record: equal keys are runs in record order.
            key = fit(key, n);
            ord = fit(ord, n);
            int m = 0;
            for (int i = 1; i < n; i++) {
                if ((flags[i] & P) != 0) continue;
                key[i] = (long) parent[i] << 32 | (long) name[i] << 1 | (waits(i) ? 1 : 0);
                ord[m++] = i;
            }
            sort(ord, m, false);
            groupFrom = fit(groupFrom, m);
            groupTo = fit(groupTo, m);
            groupFirst = fit(groupFirst, m);
            groupSize = fit(groupSize, m);
            groupSlowest = fit(groupSlowest, m);
            int groups = 0;
            for (int i = 0, j; i < m; i = j) {
                for (j = i + 1; j < m && key[ord[j]] == key[ord[i]]; j++) ;
                int slowest = -1;
                for (int k = i; k < j; k++) {
                    int r = ord[k];
                    if (slowest < 0 || dur[r] > dur[slowest]) slowest = r;
                }
                int size = 1;
                for (int k = i; k < j; k++) if (folds(ord[k], slowest)) size++;
                if (size <= 2) continue;
                groupFrom[groups] = i;
                groupTo[groups] = j;
                groupFirst[groups] = ord[i];
                groupSize[groups] = size;
                groupSlowest[groups++] = slowest;
            }
            groupOrder = fit(groupOrder, groups);
            for (int g = 0; g < groups; g++) groupOrder[g] = g;
            sort(groupOrder, groups, true);
            return groups;
        }

        /**
         * Whether {@code a} goes before {@code b}: records by key then record, or with {@code byGroups} groups by
         * size (most first) then first record.
         */
        private boolean before(int a, int b, boolean byGroups) {
            if (byGroups) return groupSize[a] != groupSize[b] ? groupSize[a] > groupSize[b] : groupFirst[a] < groupFirst[b];
            return key[a] != key[b] ? key[a] < key[b] : a < b;
        }

        /** Sorts the first {@code m} of {@code a} by {@link #before}, in place (a heap sort: no allocation, as Arrays.sort may). */
        private void sort(int[] a, int m, boolean byGroups) {
            for (int i = m / 2 - 1; i >= 0; i--) sift(a, i, m, byGroups);
            for (int e = m - 1; e > 0; e--) {
                int t = a[0];
                a[0] = a[e];
                a[e] = t;
                sift(a, 0, e, byGroups);
            }
        }

        private void sift(int[] a, int i, int m, boolean byGroups) {
            for (int c; (c = 2 * i + 1) < m; i = c) {
                if (c + 1 < m && before(a[c], a[c + 1], byGroups)) c++;
                if (!before(a[i], a[c], byGroups)) return;
                int t = a[i];
                a[i] = a[c];
                a[c] = t;
            }
        }

        /** Whether record {@code r} of a group folds: all but the failed records and the group's slowest one. */
        private boolean folds(int r, int slowest) { return r != slowest && (flags[r] & F) == 0; }

        /** Folds group {@code g}, single records, into its first record, dropping their subtrees; false if already dropped. */
        private boolean fold(int g) {
            int len = 0;
            members = fit(members, groupSize[g]);
            int[] m = members;
            m[len++] = groupFirst[g];
            for (int k = groupFrom[g]; k < groupTo[g]; k++) if (folds(ord[k], groupSlowest[g])) m[len++] = ord[k];
            int t = m[1], th = thread[t], fl = -1;
            if (removed[t]) return false;
            long sum = 0, lo = Long.MAX_VALUE, hi = -1, end = 0, slowAt = 0, waitSum = 0, waitHi = 0, cpuSum = -1;
            for (int k = 1; k < len; k++) {
                int r = m[k];
                if (dur[r] > hi) {
                    hi = dur[r];
                    slowAt = start[r];
                }
                sum += dur[r];
                lo = Math.min(lo, dur[r]);
                end = Math.max(end, start[r] + Math.max(0, wait[r]) + dur[r]);
                if (waits(r)) {
                    waitSum += wait[r];
                    waitHi = Math.max(waitHi, wait[r]);
                }
                if (cpu[r] >= 0) cpuSum = Math.max(0, cpuSum) + cpu[r];
                if (thread[r] != th) th = -1;
                fl &= flags[r];
                for (int i = r + 1; i < n && depth[i] > depth[r]; i++) if (!removed[i]) remove(i);
                if (r != t) {
                    removed[r] = true;
                    alive--;
                }
            }
            int a = slot(t);
            count[t] = len - 1;
            folded += count[t];
            dur[t] = sum;
            aggs[a + MIN] = lo;
            aggs[a + MAX] = hi;
            aggs[a + EXTENT] = end - start[t];
            aggs[a + MAX_AT] = slowAt - start[t];
            if (waits(t)) {
                wait[t] = waitSum;
                aggs[a + WAIT_MAX] = waitHi;
            }
            cpu[t] = cpuSum;
            thread[t] = th;
            flags[t] = fl;
            attrTo[t] = attrFrom[t];
            return true;
        }

        /** Leaves record {@code i} out: dropped, an aggregate by its count, which is no longer folded. */
        private void remove(int i) {
            removed[i] = true;
            alive--;
            dropped += count[i] > 0 ? count[i] : 1;
            if (count[i] > 0) folded = Math.max(0, folded - count[i]);
        }

        /** Leaves the records removed since the last call out of {@code kept}. */
        private void compact() {
            int m = 0;
            for (int k = 0; k < keptCount; k++) if (!removed[kept[k]]) kept[m++] = kept[k];
            keptCount = m;
        }

        private int deepest() {
            compact();
            int d = 0;
            for (int k = 0; k < keptCount; k++) d = Math.max(d, depth[kept[k]]);
            return d;
        }

        /** Leaves out the records at depth {@code d}, which have no children; whether there were any. */
        private boolean drop(int d) {
            boolean any = false;
            for (int k = 0; k < keptCount; k++) {
                int i = kept[k];
                if (removed[i] || depth[i] != d) continue;
                remove(i);
                any = true;
            }
            return any;
        }

        /** Writes the remaining records in canonical form, the tables reduced to what they use. */
        private void write(StringBuilder b) {
            compact();
            Arrays.fill(nameNew, 0, names, -1);
            Arrays.fill(threadNew, 0, threads, -1);
            int nNames = 0, records = 0;
            for (int k = 0; k < keptCount; k++) {
                int i = kept[k];
                if (nameNew[name[i]] < 0) nameOrder[nameNew[name[i]] = nNames++] = name[i];
                if (thread[i] >= 0) threadNew[thread[i]] = 0;
            }
            for (int k = 0; k < keptCount && attributes; k++) {
                int i = kept[k];
                for (int a = attrFrom[i]; a < attrTo[i]; a++) {
                    if (nameNew[attrKey[a]] < 0) nameOrder[nameNew[attrKey[a]] = nNames++] = attrKey[a];
                }
            }
            for (int j = 0, k = 0; j < threads; j++) if (threadNew[j] == 0) threadNew[j] = k++;

            b.setLength(0);
            b.append("v1");
            if (wallFrom >= 0) b.append(";w=").append(value, wallFrom, wallTo);
            Header.lost(b, folded, dropped);
            boolean any = false;
            for (int j = 0; j < threads; j++) {
                if (threadNew[j] < 0 || !live[j]) continue;
                Header.b36(b.append(any ? "." : ";l="), threadNew[j]);
                any = true;
            }
            b.append(";T=");
            any = false;
            for (int j = 0; j < threads; j++) {
                if (threadNew[j] < 0) continue;
                (any ? b.append(':') : b).append(value, threadFrom[j], threadTo[j]);
                any = true;
            }
            b.append(";N=");
            for (int k = 0; k < nNames; k++) (k > 0 ? b.append(':') : b).append(value, nameFrom[nameOrder[k]], nameTo[nameOrder[k]]);
            b.append(";S=");
            for (int k = 0; k < keptCount; k++) {
                int i = kept[k];
                int d = depth[i];
                if (records++ > 0) b.append('/');
                long delta = start[i] - (d == 0 ? 0 : cur[d]);
                cur[d] = cur[d + 1] = start[i];
                Header.b36(b.append(Header.DIGITS[d]), nameNew[name[i]]).append('.');
                Header.b36(Header.b36(b, delta).append('.'), dur[i]);
                threadAt[d] = thread[i];
                if (d > 0 && thread[i] != threadAt[d - 1]) {
                    if (thread[i] < 0) b.append("@_");
                    else Header.b36(b.append('@'), threadNew[thread[i]]);
                }
                if (count[i] > 0) {
                    int a = agg[i];
                    Header.tail(b, waits(i), true, wait[i], aggs[a + WAIT_MAX], cpu[i], count[i], aggs[a + MIN], aggs[a + MAX],
                            aggs[a + EXTENT], aggs[a + MAX_AT], flags[i]);
                } else {
                    Header.tail(b, waits(i), false, wait[i], -1, cpu[i], 0, 0, 0, 0, 0, flags[i]);
                }
                for (int a = attrFrom[i]; a < attrTo[i] && attributes; a++) {
                    Header.b36(b.append(':'), nameNew[attrKey[a]]).append('=').append(value, valueFrom[a], valueTo[a]);
                }
            }
            Header.b36(b.append(";e="), records);
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * One request's recording, and its outermost span: {@code t.span(n)} opens a child as {@code
     * Tempo.span(n)} does. It is read (rendered, totalled) on its own thread while it is open, or in its
     * {@link Options#onClose} consumer as it closes; its close hands it back to the thread's pools, and its
     * handle is stale from then on. A render ends the spans still open at one instant.
     *
     * <p><b>Nested Trace Blocks.</b> A trace started on a thread inside another trace joins it as a
     * subtree, a nested Trace Block, a stop-point which works for that subtree as if it were top-level: its
     * totals and renders are the subtree's, its tasks on other threads included (a task belongs with
     * everything in it to where it was submitted, wherever it runs), and its {@link Options} {@code cpu} and
     * {@code headerBytes} hold in the subtree. The outer trace still counts and draws everything. The limit is
     * the outer trace's, and a nested Trace Block's row counts against it; its own {@code limit} is a sub-cap
     * on the rows in it. Past either, or opened under a span cut off, the nested Trace Block is cut off with
     * all it opens, and its renders show only its wall time and, as dropped, what it cut off; its totals stay
     * exact. Opening one allocates nothing: its handle is the one of its depth, as a span's, and it reads only
     * on its thread, until a span or nested Trace Block opens at its depth again or the trace closes.
     *
     * <p>While a nested Trace Block is open, a handle of a span outside it records nothing: a span opened on
     * it is {@link Tempo#NOOP}, and {@code set}, {@code fail} and {@code phase} on it are ignored, each counted
     * as misuse. Closing it closes the nested Trace Blocks left open above it first, each counted as misuse.
     *
     * <pre>{@code
     * static final Tempo.Options INDEXER = Tempo.Options.DEFAULTS.headerBytes(1024);
     *
     * try (Tempo.Trace in = Tempo.trace("rebuild-index", INDEXER)) { // top-level, or a nested Trace Block of the caller's
     *     index.rebuild();
     *     log.info(in.toRuntime(3) + ", " + in.total("load").count() + " loads"); // its own subtree's
     * }
     * }</pre>
     */
    public static final class Trace extends Span {

        /** The handle of depth {@code depth} of {@code lane}; {@link #NOOP} without a lane. */
        Trace(Lane lane, int depth) { super(lane, depth); }

        /** {@link Tempo#trace}: {@code zero} the clock read first, {@code text} the name when given as a String. */
        static Trace open(Name name, String text, Options options, long zero) {
            ThreadSlot slot = SLOT.get();
            int stale = 0;
            if (options.fresh) {
                for (Lane l; (l = slot.current) != null; stale++) l.close(0, true); // the innermost lane root first
            }
            Lane cur = slot.current;
            if (cur != null && cur.ctx.live(cur.gen)) {
                Name n = cur.ctx.nameOf(name, text, cur.gen);
                return cur.nest(n, Context.nameFlags(name, text, n), options);
            }
            Context ctx = slot.takeContext();
            ctx.start(options, zero); // zero: the root's start
            // Right after: CPU covers the root like its wall time, and the first CPU read of a JVM (it loads
            // the management bean, milliseconds) happens here, counted in the root's own time.
            long cpu = ctx.scope.cpu ? ctx.cpuNow() : -1;
            Name n = ctx.nameOf(name, text, ctx.gen);
            Lane lane = slot.takeLane(ctx, ctx.gen);
            ctx.register(lane, lane.gen);
            ctx.scope.lane = lane;
            Trace h = lane.openRoot(n, Context.nameFlags(name, text, n), cpu);
            if (stale > 0) {
                ctx.misused(stale);
                if (ctx.strict) throw new AssertionError("Tempo misuse: stale trace closed (" + stale + ")");
            }
            return h;
        }

        /** Whether this is the handle of a trace's root: of its first lane, at depth 0. */
        private boolean isRoot() { return depth == 0 && lane.id == 0; }

        /**
         * The scope record this handle reads: the trace's for its root, or its nested Trace Block's, on its
         * owner thread until its depth opens again, and while its {@code onClose} runs. Null for {@link #NOOP}
         * and once the trace has closed (a nested Trace Block on a task's lane outliving its trace included);
         * null and counted as misuse for a span's handle, after its depth opened again or on a foreign thread.
         * A read of the lanes it returns goes through {@link #enterRead()}.
         */
        Scope stop() {
            Lane l = lane;
            if (l == null) return null;
            if (Thread.currentThread() != l.owner) {
                misuse("trace read on a foreign thread");
                return null;
            }
            int d = depth;
            long s = stamp;
            boolean firing = firing();
            if (l.retired() || !l.ctx.live(l.gen) || !firing && l.stampAt[d] != s) {
                misuse("trace read after close");
                return null;
            }
            if (isRoot()) {
                if (d < l.depth || l.ctx.closing) return l.ctx.scope;
                misuse("trace read after close");
                return null;
            }
            if (firing) return scope; // its record, off its depth while its onClose runs (Lane#fireBlocks)
            Scope[] a = l.scopes;
            Scope r = a == null ? null : a[d];
            if (r != null && l.stampAt[d] == s && r.stamp == s) return r;
            misuse("not a trace: a span, or a nested Trace Block whose depth opened again");
            return null;
        }

        /**
         * Enters a read of the lanes of this handle's trace, after {@link #stop()}: the trace's close waits for
         * it before it retires them, which matters for a nested Trace Block on a task's lane, whose trace closes
         * on another thread. False if that trace closed meanwhile; then there is nothing to read.
         */
        private boolean enterRead() { return lane.ctx.enterRead(lane.gen); }

        private void exitRead() { lane.ctx.exitRead(); }

        /**
         * Tests: runs {@code c} as the trace closes, after its {@code onClose}, while it is readable, with this
         * handle; with {@code root}, as the trace's root closes, with the root's handle.
         */
        void keep(Consumer<? super Trace> c, boolean root) {
            Scope r = stop();
            if (r == null) return;
            if (root) r = lane.ctx.scope;
            if (r.kept == null) r.kept = new ArrayList<>();
            r.kept.add(c);
        }

        /** Tests: whether a read of this trace reads it, as {@link #stop()} without the misuse. */
        boolean readable() {
            Lane l = lane;
            if (l == null || Thread.currentThread() != l.owner || l.retired() || !l.ctx.live(l.gen)) return false;
            if (firing()) return true;
            if (l.stampAt[depth] != stamp) return false;
            if (isRoot()) return depth < l.depth || l.ctx.closing;
            Scope[] a = l.scopes;
            Scope r = a == null ? null : a[depth];
            return r != null && r.stamp == stamp;
        }

        // ---- the public API ----

        /**
         * Count, sum, mean and extremes of every timed occurrence of {@code name} that ended (spans and
         * tasks, drawn or cut off, phases and {@link Span#add}), and the queue waits of its tasks, begun or
         * cancelled: the same whatever the trace drew. A task past the {@link Options#lanes(int) lane limit} is
         * one exception: it counts only with its queue wait and its body's run (none for {@link Task#tryBegin()}),
         * and nothing that opens in it counts. The depth cap is the other: a span, task or nested Trace Block
         * opened while 35 records of the trace are open on its thread is dropped and counts not at all but for
         * a task's queue wait. Exact once the contributing threads are done, best effort while they run. Reads
         * the lanes in place, in time linear in the trace's rows and events; a nested Trace Block's read is as
         * large as the nested Trace Block.
         */
        public Total total(Name name) {
            Scope r = stop();
            if (r == null || name == null || !enterRead()) return Total.EMPTY;
            try {
                return r.root ? lane.ctx.total(name.id) : lane.ctx.total(name.id, r);
            } finally {
                exitRead();
            }
        }

        /** Like {@link #total(Name)}; empty for a name never interned. */
        public Total total(String name) { return total(Name.find(name)); }

        /** The {@code Tempo-Timing} header value in at most {@link Options#headerBytes}; see {@link #toHeader(int)}. */
        public String toHeader() { return render(OWN, null); }

        /**
         * The {@code Tempo-Timing} header value in at most {@code maxBytes} bytes: whole if it fits, else the
         * first step of the ladder of FORMAT.md §7.1 that fits, what is left out counted in {@code x=}; below
         * 256 bytes, if no step fits, or for a nested Trace Block cut off, which has nothing to draw, the
         * fallback {@code v1;x=0.<n>;T=%3F;N=%3F;S=00.0.<dur>;e=1}. The
         * {@code Runtime} and {@code Server-Timing} headers and this one share a limit like this:
         *
         * <pre>{@code
         * String runtime = t.toRuntime(3), timing = t.toServerTiming();
         * int left = limit - runtime.length() - timing.length(); // minus the header names, if the limit counts them
         * response.header("Runtime", runtime).header("Server-Timing", timing).header("Tempo-Timing", t.toHeader(left));
         * }</pre>
         */
        public String toHeader(int maxBytes) { return render(maxBytes, null); }

        /**
         * The {@code Tempo-Link} header value (FORMAT.md section 9): a URL of the web viewer whose fragment
         * carries {@link #toHeader()} compressed, so the trace never reaches the viewer's server. The viewer
         * is the system property {@code tempo.linkBase}, else the base the library was built with ({@code
         * -PlinkBase}, else the GitHub Pages site of the repository it was built from), else {@code
         * https://dualuse.github.io/tempo/}.
         */
        public String toLink() { return render(OWN, Link.base(null)); }

        /**
         * Like {@link #toLink()}, to the viewer at {@code base}; null for the default.
         *
         * @throws IllegalArgumentException if {@code base} is not an absolute URL, or has a {@code #}, a
         *                                  {@code ,}, whitespace or a non-ASCII character
         */
        public String toLink(String base) { return render(OWN, Link.base(base)); }

        /**
         * Visits every recorded span in pre-order with a reused, read-only view, the root first, children in
         * start order; the spans still open end at the walk's instant, and a handoff is one span on the thread
         * that ran its task.
         */
        public void forEachSpan(SpanVisitor visitor) {
            Scope r = stop();
            if (r == null) return;
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                if (read(x.reader, r)) x.reader.forEachSpan(visitor); // the visitor walks the copy, outside the read
            } finally {
                slot.giveBack(x);
            }
        }

        /** {@link #toHeader(int)} at the trace's own limit. */
        private static final int OWN = Integer.MIN_VALUE;

        /**
         * The header value of this trace in at most {@code maxBytes} ({@link #OWN}: its own limit), or with
         * {@code linkBase} its link: read into the thread's scratch, so the value is the one String it allocates.
         */
        private String render(int maxBytes, String linkBase) {
            Scope r = stop();
            if (r == null) return "";
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                Snapshot s = x.reader;
                if (!read(s, r)) return "";
                StringBuilder b = Header.write(s, maxBytes == OWN ? s.headerBytes : maxBytes, x);
                if (b == null) return "";
                return (linkBase == null ? b : Link.of(linkBase, b, x)).toString();
            } finally {
                slot.giveBack(x);
            }
        }

        /**
         * Reads the trace, or the subtree of nested Trace Block {@code r}, its record, into reader {@code s}, a
         * copy the walks read afterwards, so only the copy is inside {@link #enterRead()}.
         */
        private boolean read(Snapshot s, Scope r) {
            if (!enterRead()) return false;
            try {
                return r.root ? s.read(lane.ctx, lane.id, row, null) : s.read(lane.ctx, lane.id, r.row, r);
            } finally {
                exitRead();
            }
        }



        /** Tests: an immutable copy of the trace as it is now, readable after its close; of a nested Trace Block, its subtree. */
        Snapshot snapshot() {
            Scope r = stop();
            if (r == null || !enterRead()) return Snapshot.EMPTY;
            try {
                return r.root ? Snapshot.of(lane.ctx, lane.id, row, null) : Snapshot.of(lane.ctx, lane.id, r.row, r);
            } finally {
                exitRead();
            }
        }

        /** Visits the phases of the trace's root in start order. */
        public void forEachTop(TopVisitor visitor) {
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                tops(x.tops).forEach(visitor);
            } finally {
                slot.giveBack(x);
            }
        }

        /**
         * The {@code Runtime} text {@code <total>s = <d1>s (<name1>) + ... + <dn>s (<namen>)}, or {@code
         * <total>s} without phases (see {@link #forEachTop}). The total is the trace's wall time,
         * up to now while it is open. Durations are seconds with {@code digits} fixed decimals, rounded half
         * up, or with {@code digits = -1} as {@code Double.toString(nanos / 1e9)} prints them.
         */
        public String toRuntime(int digits) { return runtime(digits, false, 0); }

        /** {@link #toRuntime(int)} with the total given, so it can match a total read once for several headers. */
        public String toRuntime(int digits, long totalNanos) { return runtime(digits, true, totalNanos); }

        /** {@code Runtime} with {@code digits}, of the trace's total or, if {@code given}, of {@code totalNanos}, rendered in the scratch. */
        private String runtime(int digits, boolean given, long totalNanos) {
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                Tops t = tops(x.tops);
                return t.runtime(digits, given ? totalNanos : t.total, x.text).toString();
            } finally {
                slot.giveBack(x);
            }
        }

        /**
         * A W3C {@code Server-Timing} value: one {@code <token>;dur=<ms>} per phase of the root, then {@code
         * total;dur=<ms>}, joined by {@code ", "}; the token is the phase's name lower-cased, each run outside
         * {@code [a-z0-9]} a {@code -}; milliseconds with three decimals, rounded half up.
         */
        public String toServerTiming() {
            ThreadSlot slot = SLOT.get();
            Scratch x = slot.borrow();
            try {
                return tops(x.tops).serverTiming(x.text).toString();
            } finally {
                slot.giveBack(x);
            }
        }

        /** The phases and wall time into {@code t}; of a nested Trace Block cut off, which has no row, the wall time alone. */
        Tops tops(Tops t) {
            Scope r = stop();
            t.clear();
            if (r == null) return t;
            if (r.root || r.row != Lane.FRAME) {
                if (!enterRead()) return t;
                try {
                    return lane.tops(r.root ? row : r.row, t);
                } finally {
                    exitRead();
                }
            }
            t.total = r.frameNanos();
            return t;
        }

        /**
         * Passes {@code <label>: } and the {@link #toRuntime(int) toRuntime(-1)} text to {@code out} as one
         * line when the trace closes, or at once if it has closed; no prefix for a {@code null} label. If
         * records were cut off past the limit of rows, the line ends in {@code ; 1,234 spans cut off at the
         * limit of 100,000} (spans, phases, nested Trace Blocks and tasks alike); if tasks were cut off past the
         * lane limit, then in {@code ; 3 tasks cut off at the limit of 256 lanes}; the two add up to {@link
         * #cutOff()}. The numbers are grouped by commas whatever the locale. Owner thread only; a throwable from
         * {@code out} is misuse, thrown in strict mode once the trace has closed.
         */
        public Trace printOnClose(Consumer<String> out, String label) {
            Lane l = lane;
            if (l == null) return this;
            if (out == null) {
                misuse("null printer");
                return this;
            }
            if (Thread.currentThread() != l.owner) {
                misuse("printer added on a foreign thread");
                return this;
            }
            Scope r = stop();
            if (r == null) return this;
            Printer p = new Printer(out, -1, Printer.Form.RUNTIME, label, false);
            if (open()) {
                r.onClose = p;
                return this;
            }
            try {
                p.accept(this);
            } catch (Throwable t) {
                l.ctx.misused(l.gen, 1);
                if (l.strict) throw Context.printerThrew(t);
            }
            return this;
        }

        /**
         * The {@link #toRuntime(int)} text with {@code digits}, then, if records were cut off past the limit of
         * rows, {@code ; 1,234 spans cut off at the limit of 100,000}, and if tasks were cut off past the lane
         * limit, {@code ; 3 tasks cut off at the limit of 256 lanes}: the line of {@link Printer}'s RUNTIME form.
         */
        String runtimeLine(int digits) {
            Lane l = lane;
            String line = toRuntime(digits);
            if (l == null) return line;
            Context ctx = l.ctx;
            int rows = rowCuts(), tasks = laneCuts(); // each read once: stragglers add
            if (rows > 0) {
                line += "; " + Lane.grouped(rows) + (rows == 1 ? " span" : " spans") + " cut off at the limit of " + Lane.grouped(ctx.limit);
            }
            if (tasks > 0) {
                line += "; " + Lane.grouped(tasks) + (tasks == 1 ? " task" : " tasks") + " cut off at the limit of "
                        + Lane.grouped(ctx.maxLanes) + (ctx.maxLanes == 1 ? " lane" : " lanes");
            }
            return line;
        }

        /** The name of the trace's root or nested Trace Block, as {@link Printer} prefixes it; {@code ?} where it cannot be read. */
        String label() {
            Scope r = stop();
            if (r == null) return "?";
            if (row == Lane.FRAME) {
                Name n = lane.frameName(depth, stamp);
                return n == null ? "?" : n.text;
            }
            if (!enterRead()) return "?";
            try {
                Name n = Name.byId(lane.nameOf(row));
                return n == null ? "?" : n.text;
            } finally {
                exitRead();
            }
        }

        int misuses() { return ctx().misuses(); }

        int dropped() { return ctx().dropped(); }

        /** Whether a span opening now in this scope has its CPU time measured; for tests. */
        boolean measuresCpu() {
            Scope r = stop();
            return r != null && r.cpu;
        }

        /**
         * The records cut off so far, open ones included: spans, phases, nested Trace Blocks and tasks (at
         * their submit) past the {@link Options#limit(int) limit} or under a record cut off, and tasks begun
         * or cancelled on a thread past the {@link Options#lanes(int) lane limit}; of a nested Trace Block,
         * those in it, past its sub-cap too. They are counted as dropped ({@code x=}), not drawn, and in the
         * totals, a task past the lane limit only with its queue wait and its body's run ({@link
         * #total(Name)}). A record past the depth cap is dropped, not cut off, and not counted here. 0 once
         * the trace has closed.
         */
        public int cutOff() {
            Scope r = stop();
            return r == null ? 0 : r.root ? lane.ctx.cutOff() : r.cutOff();
        }

        /** What {@link #cutOff()} counts past the limit of rows. */
        int rowCuts() {
            Scope r = stop();
            return r == null ? 0 : r.root ? lane.ctx.rowCuts() : r.rowCuts();
        }

        /** What {@link #cutOff()} counts past the lane limit: the tasks of this scope, nested Trace Blocks in it included. */
        int laneCuts() {
            Scope r = stop();
            return r == null ? 0 : r.laneCuts();
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * An {@link Options#onClose} consumer that writes one line per trace: the trace's name, {@code ": "}, and
     * the trace in one of four forms ({@link Form}). Immutable: every setter returns a copy, so a printer
     * configured once is a constant.
     *
     * <pre>{@code
     * static final Tempo.Options LOGGED = Tempo.Options.DEFAULTS.onClose(
     *         Tempo.Printer.DEFAULT.to(log::info).form(Tempo.Printer.Form.LINK));
     * }</pre>
     */
    public static final class Printer implements Consumer<Trace> {
        /** What a printer writes of the trace. */
        public enum Form {
            /** {@link Trace#toRuntime(int)} with the printer's digits, then what was cut off past a limit, if anything. */
            RUNTIME,
            /** {@link Trace#toServerTiming()}. */
            SERVER_TIMING,
            /** {@link Trace#toLink()}. */
            LINK,
            /** {@link Trace#toHeader()}. */
            HEADER
        }

        /** {@code <trace name>: <toRuntime(-1)>} to {@code System.err}, as it is when the trace closes. */
        public static final Printer DEFAULT = new Printer(null, -1, Form.RUNTIME, null, true);

        private final Consumer<String> out; // null: System.err, read at each line
        private final int digits;
        private final Form form;
        private final String label;         // in place of the trace's name, if not null
        private final boolean named;        // the line starts with the label or the trace's name

        Printer(Consumer<String> out, int digits, Form form, String label, boolean named) {
            this.out = out;
            this.digits = digits;
            this.form = form;
            this.label = label;
            this.named = named || label != null;
        }

        /** A printer that writes its lines to {@code out}; null for {@code System.err}. */
        public Printer to(Consumer<String> out) { return new Printer(out, digits, form, label, named); }

        /** A printer of {@link Form#RUNTIME} times with {@code digits} decimals; -1 as {@code Double.toString} prints them (the default). */
        public Printer digits(int digits) { return new Printer(out, Math.max(-1, digits), form, label, named); }

        /** A printer of {@code form}; null for {@link Form#RUNTIME}. */
        public Printer form(Form form) { return new Printer(out, digits, form == null ? Form.RUNTIME : form, label, named); }

        /** Writes the line of {@code trace}, which must be readable: open, or closing. */
        @Override
        public void accept(Trace trace) {
            if (trace == null) return;
            String body;
            switch (form) {
                case SERVER_TIMING: body = trace.toServerTiming(); break;
                case LINK: body = trace.toLink(); break;
                case HEADER: body = trace.toHeader(); break;
                default: body = trace.runtimeLine(digits);
            }
            String line = named ? (label != null ? label : trace.label()) + ": " + body : body;
            if (out != null) out.accept(line);
            else System.err.println(line);
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * Anything timed: a {@link Span} or a {@link Task}. Its reads work on any thread, best
     * effort off the owner, and are 0 or null on a no-op and once the trace has closed.
     */
    public abstract static class Timing {
        Timing() {}

        /** The name. */
        public abstract Name name();

        /** The start, in nanoseconds from the trace's start. */
        public abstract long startNanos();

        /** Attaches a number. */
        public abstract Timing set(Name key, long value);

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        public abstract Timing set(String key, long value);

        /** Attaches a number. */
        public abstract Timing set(Name key, double value);

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        public abstract Timing set(String key, double value);

        /** Marks it failed. */
        public abstract Timing fail();

        /** Marks it failed; only the flag is recorded, not the throwable. */
        public abstract Timing fail(Throwable cause);

        /** Running time while open, the duration once ended; of a task, its queue wait. */
        public abstract long elapsedNanos();
    }

    /**
     * Same-thread handle to a span (see {@link Tempo}, "Handles"). Only {@link #add} and {@link #elapsedNanos}
     * work after close, and on any thread; every other call after close is misuse, ignored, and the methods
     * that open spans then return {@link #NOOP}. A call through a handle kept past its close acts on the
     * span opened at its depth since, undetected outside strict mode: keep a handle inside the code block
     * that opened it.
     *
     * <p>A span opens children only as the innermost open span of its thread: opening one under a span with
     * others open above it closes those first, flagged healed (misuse). Its {@link #phase phases} section
     * its own timeline and open nothing, so they work at any time while it is open.
     */
    public static class Span extends Timing implements AutoCloseable {
        static final VarHandle STAMP = Handles.field(Span.class, "stamp", long.class);

        static final String STALE = "span used after its trace closed";

        // Written by the owner as the handle is bound to a record (Lane#bind): row and scope, then the stamp
        // with release, so a reader on another thread that reads the same stamp before and after them, and
        // finds it the latest at the handle's depth (Lane#stampAt), read them whole. Every handle is a Trace.
        final Lane lane;  // null for NOOP
        Scope scope;      // the scope its record opens in, with its stamp, for an add; a nested Trace Block's is its own
        long scopeStamp;
        int depth;        // final but for a strict trace's handle, lent again at another depth
        int row;          // Lane.FRAME for a span or task cut off, a frame
        long stamp;       // via STAMP: the record's open, see Lane#bind
        Trace link;       // the next handle on its lane's lent or spare list (strict traces)

        Span(Lane lane, int depth) {
            this.lane = lane;
            this.depth = depth;
        }

        /** The context of its trace; {@link Context#NONE} for {@link #NOOP}. */
        Context ctx() {
            Lane l = lane;
            return l == null ? Context.NONE : l.ctx;
        }

        /**
         * Counts a misuse of this handle in its lane's trace; strict mode throws. Dropped once the context
         * serves another trace ({@link Context#misuse(long, String)}).
         */
        void misuse(String what) {
            Lane l = lane;
            if (l == null) Context.NONE.misuse(what);
            else l.misuse(what);
        }

        /** Whether this is a nested Trace Block's handle whose {@code onClose} runs now ({@link Scope#firing}). Owner. */
        final boolean firing() {
            Scope r = scope;
            long s = stamp;
            return r != null && r.firing && r.stamp == s && scopeStamp == s && r.lane == lane && r.depth == depth;
        }

        /** Owner thread, and open: the record at its depth is still open and still the one it was bound to. */
        final boolean open() {
            Lane l = lane;
            int d = depth;
            return l != null && Thread.currentThread() == l.owner && d < l.depth && l.stampAt[d] == stamp;
        }

        /** Opens a child span, as {@link Tempo#span(Name)} does. */
        public Span span(Name name) {
            Lane l = top();
            return l == null ? NOOP : l.openSpan(name, 0);
        }

        /** Like {@link #span(Name)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span span(String name) {
            Lane l = top();
            return l == null ? NOOP : l.openSpan(name);
        }

        /** An unnamed child span, labelled only by its phases. */
        public Span span() { return span(Name.EMPTY); }

        /**
         * The lane, for a child to open on top: null unless {@link #live()}; spans open above closed, healed.
         * Null under a nested Trace Block open above it, misuse.
         */
        private Lane top() {
            if (!live()) return null;
            Lane l = lane;
            if (l.depth - 1 != depth) {
                if (blocked()) return null;
                l.healAbove(depth);
            }
            return l;
        }

        /** Whether a nested Trace Block is open above this open span, which then records nothing: misuse. */
        private boolean blocked() {
            if (lane.stops >>> depth + 1 == 0) return false;
            misuse("span used under a nested Trace Block open above it");
            return true;
        }

        /** {@link #live()}, and no nested Trace Block open above it ({@link #blocked()}). */
        private boolean writable() { return live() && !blocked(); }

        /** Runs {@code body} inside a child span; a throwable flags the span failed and is rethrown unwrapped. */
        public <E extends Exception> void run(Name name, ThrowingRunnable<E> body) throws E { Tempo.run(span(name), body); }

        /** Like {@link #run(Name, ThrowingRunnable)}, the name looked up as for {@link Tempo#span(String)}. */
        public <E extends Exception> void run(String name, ThrowingRunnable<E> body) throws E { Tempo.run(span(name), body); }

        /** Like {@link #run(Name, ThrowingRunnable)} for a body with a result. */
        public <T, E extends Exception> T call(Name name, ThrowingSupplier<T, E> body) throws E { return Tempo.call(span(name), body); }

        /** Like {@link #call(Name, ThrowingSupplier)}, the name looked up as for {@link Tempo#span(String)}. */
        public <T, E extends Exception> T call(String name, ThrowingSupplier<T, E> body) throws E { return Tempo.call(span(name), body); }

        /**
         * Starts a phase of this span: a section of its timeline, not a parent of anything. It ends the open
         * phase at the same instant; otherwise the time since the last boundary stays unphased. The span's
         * children may cross phase boundaries. A phase counts towards the totals of its name, also on a span
         * cut off, which draws none. The phases of a trace's root are the parts of {@link Trace#toRuntime}
         * and {@link Trace#toServerTiming}, under their names. Returns this span.
         */
        public Span phase(Name name) { return phase(name, 0); }

        /** Like {@link #phase(Name)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span phase(String name) {
            if (lane == null) return this;
            Name n = lane.ctx.nameOf(name, lane.gen);
            return phase(n, n != null && Name.overflowed(n, name) ? MISUSE : 0);
        }

        private Span phase(Name name, int flags) {
            if (!writable()) return this;
            if (name != null) lane.phase(depth, name, flags);
            else lane.phase(depth, nullName(), MISUSE);
            return this;
        }

        /** Ends the open phase now; no phase opens in its place. Without one open it does nothing. Returns this span. */
        public Span done() {
            if (writable()) lane.done(depth, null, 0);
            return this;
        }

        /** Like {@link #done()}. */
        public Span lap() { return done(); }

        /**
         * Ends the open phase, which must be {@code name}: another one open ends under its own name, flagged
         * (misuse). With none open, it names the time since the last boundary (a phase start or end, or the
         * span's start) as a phase {@code name}. Returns this span.
         */
        public Span done(Name name) {
            if (writable()) {
                if (name != null) lane.done(depth, name, 0);
                else lane.done(depth, nullName(), MISUSE);
            }
            return this;
        }

        /** Like {@link #done(Name)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span done(String name) {
            if (lane == null) return this;
            Name n = lane.ctx.nameOf(name, lane.gen);
            if (n == null) return done((Name) null);
            if (writable()) lane.done(depth, n, Name.overflowed(n, name) ? MISUSE : 0);
            return this;
        }

        /** Like {@link #done(Name)}. */
        public Span lap(Name name) { return done(name); }

        /** Like {@link #done(String)}. */
        public Span lap(String name) { return done(name); }

        /** Measures the thread's CPU time until the span closes, if the trace measures CPU ({@link Options#cpu}). */
        public Span cpu() {
            if (writable() && row != Lane.FRAME && lane.cpu(scope, scopeStamp)) lane.sampleCpu(depth); // a span cut off draws none
            return this;
        }

        private Name nullName() { return lane.ctx.unnamed(lane.gen); }

        /** Attaches a number to this open span; ignored on a span cut off, dropped past the {@link Options#limit(int) room}. */
        public Span set(Name key, long value) { return event(key, ATTR_LONG, value); }

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        public Span set(String key, long value) { return lane == null ? this : set(lane.ctx.nameOf(key, lane.gen), value); }

        public Span set(Name key, double value) { return event(key, ATTR_DOUBLE, Double.doubleToRawLongBits(value)); }

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        public Span set(String key, double value) { return lane == null ? this : set(lane.ctx.nameOf(key, lane.gen), value); }

        /** An attribute of kind {@code kind} with value bits {@code bits} on this span's row: {@link #set(Name, long)}. */
        private Span event(Name key, int kind, long bits) {
            if (writable() && row != Lane.FRAME) lane.event(row, lane.ctx.attrKey(key, lane.gen) << KIND_BITS | kind, bits);
            return this;
        }

        /**
         * Adds one occurrence of {@code name} lasting {@code nanos}, measured elsewhere, to the totals ({@link
         * Trace#total}) of the trace and of the nested Trace Block this span is in. Any thread, also after
         * close, until the span's depth opens again.
         */
        public Span add(Name name, long nanos) {
            // Any thread: it reads the binding between two reads of the stamp, and the stamp must still be the
            // latest at the handle's depth (see Lane#bind). A binding torn by a new open there acts on the new
            // record, the accepted use of a recycled handle.
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int d = depth;
            Scope sc = scope;
            long st = scopeStamp;
            VarHandle.loadLoadFence();
            if (l == null) return this;
            Context c = l.ctx;
            if (s != (long) STAMP.getOpaque(this) || s != l.stampAt(d) || l.retired()) {
                l.misuse(STALE);
                return this;
            }
            if (!c.live(l.gen)) return this; // a task still running after its trace closed
            long v = Math.max(0, nanos);
            int id = c.attrKey(name, l.gen);
            Lane.add(c, l.gen, sc, st, id, v);
            return this;
        }

        /** Like {@link #add(Name, long)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span add(String name, long nanos) {
            if (lane == null) return this;
            return add(lane.ctx.nameOf(name, lane.gen), nanos);
        }

        /** Marks the open span failed; ignored on a span cut off. */
        public Span fail() { return flag(FAILED); }

        /** Like {@link #fail()}; only the flag is recorded, not the throwable. */
        public Span fail(Throwable cause) { return flag(FAILED); }

        /** Marks the open span cancelled or rejected, like {@link #fail()}. */
        public Span cancel() { return flag(CANCELLED); }

        /** Marks the open span as a blocking wait (join, take, get). */
        public Span waiting() { return flag(WAIT); }

        private Span flag(int bits) {
            if (writable() && row != Lane.FRAME) lane.flag(row, bits);
            return this;
        }

        /** Running time while open, the duration once closed, until its depth opens again. Any thread. */
        public long elapsedNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row, d = depth;
            VarHandle.loadLoadFence();
            if (l == null || s != (long) STAMP.getOpaque(this)) return 0;
            return r == Lane.FRAME ? l.frameElapsed(d, s) : l.elapsed(r);
        }

        /** The span's name; of a span cut off, null once its depth opened again. */
        @Override
        public Name name() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row, d = depth;
            VarHandle.loadLoadFence();
            if (l == null || s != (long) STAMP.getOpaque(this)) return null;
            if (r == Lane.FRAME) return l.frameName(d, s);
            int id = l.nameIn(r);
            return id < 0 ? null : Name.byId(id);
        }

        /** The span's start, in nanoseconds from the trace's start; 0 for a span cut off once it closed. */
        @Override
        public long startNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row, d = depth;
            VarHandle.loadLoadFence();
            if (l == null || s != (long) STAMP.getOpaque(this)) return 0;
            return r == Lane.FRAME ? l.frameStart(d, s) : l.startIn(r);
        }

        /** Whether this span records into a trace: not {@link #NOOP}, and its trace not closed. */
        public boolean recording() {
            Lane l = lane;
            return l != null && !l.retired();
        }

        /**
         * Ends the span and any span still open above it (healed, misuse), nested Trace Blocks left open
         * there included (each misuse); closing a trace or nested Trace Block again does nothing.
         */
        @Override
        public void close() {
            if (open()) lane.close(depth);
            else if (lane != null && (Thread.currentThread() != lane.owner || !lane.stopped(depth, stamp) && !firing())) live(); // the misuse
        }

        /** Owner thread and still open; else counts the misuse. */
        private boolean live() {
            if (open()) return true;
            Lane l = lane;
            if (l == null) return false;
            misuse(Thread.currentThread() != l.owner ? "span used on a foreign thread" : l.retired() ? STALE : "span used after close");
            return false;
        }
    }

    // ---------------------------------------------------------------------------------------------

    @FunctionalInterface
    public interface SpanVisitor {
        void visit(SpanView span);
    }

    /** Receives the phases of a trace's root, see {@link Trace#forEachTop}. */
    @FunctionalInterface
    public interface TopVisitor {
        void visit(Name name, long startNanos, long durationNanos);
    }

    /** Read-only view of one recorded span, reused across {@link SpanVisitor#visit} calls. */
    public static final class SpanView {
        Shape shape, subShape; // the span's lane; for a begun handoff the submitter's, whose attributes come first
        int row; // its row in subShape (for a handoff, the handoff row)
        int id, parent, depth, flags, attrFrom, attrTo, subFrom, subTo;
        Name name;
        long start, duration, wait, cpu;
        boolean open, live, handoff, begun;
        // A handoff run inline (caller-runs): begun on the submitting thread under the handoff's parent before
        // that thread recorded anything else; never a task cancelled or rejected before it began.
        boolean inline;

        SpanView() {}

        /** Index in visiting order; the root is 0. */
        public int id() { return id; }

        /** Id of the parent span, -1 for the root. */
        public int parent() { return parent; }

        public int depth() { return depth; }

        public Name name() { return name; }

        /** Nanoseconds from the trace start; for a {@link #handoff()} the submit time. */
        public long startNanos() { return start; }

        /** Duration, of an open span up to the walk's {@code now}; of a handoff its run. */
        public long durationNanos() { return duration; }

        /** A {@link Task} drawn at its submit, {@link #startNanos()}: it waited, then ran on {@link #thread()}. */
        public boolean handoff() { return handoff; }

        /** A handoff whose task has not begun (yet): no thread ran it, nor cancelled it. */
        public boolean neverStarted() { return handoff && !begun; }

        /** Queue wait of a handoff, submit to begin or cancel, counting on if it never started. */
        public long waitNanos() { return wait; }

        public boolean open() { return open; }

        /** CPU time of the thread while the span ran, -1 if not measured ({@link Options#cpu}). */
        public long cpuNanos() { return cpu; }

        /** The span's lane was recording when the walk reached it, so its rows are best effort. */
        boolean live() { return live; }

        public boolean failed() { return (flags & FAILED) != 0; }

        /** Cancelled, or for a handoff: cancelled or rejected before it began. */
        public boolean cancelled() { return (flags & CANCELLED) != 0; }

        public boolean waiting() { return (flags & WAIT) != 0; }

        /** Closed implicitly by an ancestor's close. */
        public boolean healed() { return (flags & HEALED) != 0; }

        /** Recorded through a misused call, e.g. with a null name or a {@code done} that names another phase. */
        public boolean misuse() { return (flags & MISUSE) != 0; }

        /** A phase of its parent ({@link Span#phase} or {@link Span#done(Name)}), never the parent of anything. */
        public boolean phase() { return (flags & PHASE) != 0; }

        /** The thread that ran the span (a handoff never started: the submitter's). */
        public String thread() { return shape.thread; }

        /** Attributes; a handoff has those set at submit ({@link Task#set}) first, then its task's. */
        public int attributes() { return (subTo - subFrom) + (attrTo - attrFrom); }

        public Name attributeKey(int i) { return Name.byId(key(i) >>> KIND_BITS); }

        public boolean attributeIsDouble(int i) { return (key(i) & KIND_MASK) == ATTR_DOUBLE; }

        /** The value of a long attribute, or a double attribute truncated. */
        public long longAttribute(int i) {
            long v = value(i);
            return attributeIsDouble(i) ? (long) Double.longBitsToDouble(v) : v;
        }

        public double doubleAttribute(int i) {
            long v = value(i);
            return attributeIsDouble(i) ? Double.longBitsToDouble(v) : v;
        }

        private int key(int i) {
            int j = index(i);
            return i < subTo - subFrom ? subShape.attrKey[j] : shape.attrKey[j];
        }

        private long value(int i) {
            int j = index(i);
            return i < subTo - subFrom ? subShape.attrValue[j] : shape.attrValue[j];
        }

        private int index(int i) {
            if (i < 0 || i >= attributes()) throw new IndexOutOfBoundsException("attribute " + i);
            int sub = subTo - subFrom;
            return i < sub ? subFrom + i : attrFrom + i - sub;
        }
    }

    /**
     * Work submitted on one thread to run on another, made by {@link Tempo#task}, {@link Tempo#runnable},
     * {@link Tempo#callable}, {@link Tempo#supplier} or a {@link Tempo#executor}. Its parent is the
     * innermost open span of the thread that made it, and its queue wait runs from then until it begins.
     * A task runs at most once and is never reused, so a straggler cannot record into another request.
     * Like a span, it is counted in the totals of its name, with its queue wait, and drawn within the
     * limit, which it takes two rows of: a record at its submit, with its run on the thread that ran it;
     * past the limit, or under a record cut off, it is cut off with all that opens in it, wherever it runs;
     * begun or cancelled on a thread past the {@link Options#lanes(int) lane limit} too, where only its queue
     * wait and a body's run are counted.
     *
     * <p>Begin and {@link #cancel()} race for the task, and exactly one of them wins, inside a trace or
     * not: {@code cancel()} returns {@code true} when the body will not run. So an early exit stops what
     * has not begun with no lock and no help from the executor:
     *
     * <pre>{@code
     * for (Tempo.RunnableTask t : pending) t.cancel(); // true: it will not run, and is recorded cancelled
     * }</pre>
     *
     * A task made by {@link Tempo#task} has no body: a hand-written worker begins it with {@link #tryBegin()}.
     * {@link #set} and {@link #fail()} apply to its record at the submit, on the submitting thread, unless
     * the task was cut off.
     */
    public static class Task extends Timing {
        // state: row << ROW | flag bits | NEW, BEGUN or ENDED (cancelled or rejected), with the state of the
        // Future of a TaskFuture in FUTURE. row: the task's record at the submit in lane; -1 cut off. LOST:
        // begun on a thread past the lane limit, without a record, so the caller of a body times its run.
        static final int NEW = 0, BEGUN = 1, ENDED = 2, STATES = 3, LOST = 1 << 2,
                FUTURE = 3, FUTURE_MASK = 7 << FUTURE, WAITERS = 1 << 6, QUIET = 1 << 7, ROW = 8;
        private static final VarHandle STATE = Handles.field(Task.class, "state", int.class);

        // Written by the submitting thread before the task is handed on; null lane: outside a trace. Its trace
        // is the one of ctx while ctx's gen is still gen: a straggler, begun or cancelled after the trace closed,
        // records nothing, also once the context and the lanes are pooled again.
        Lane lane;
        Context ctx;
        long gen;
        Name name;
        long submit;
        volatile int state;
        // The scope it was submitted in, the record of the innermost nested Trace Block or the trace's own
        // root with its stamp, which it carries to the lane where it runs (Lane#task).
        Scope scope;
        long scopeStamp;
        long wait;  // the queue wait, once it began or was cancelled; best effort off that thread

        /** A task of {@code name}, or of {@code text} looked up as for {@link Tempo#span(String)}. */
        Task(Name name, String text, int bits) { this(SLOT.get().current, name, text, bits); }

        /** A task submitted under the innermost open span of {@code l}, the calling thread's current lane. */
        Task(Lane l, Name name, String text, int bits) {
            if (l != null && l.ctx.live(l.gen)) {
                l.submit(this, name, text, bits);
            } else {
                this.name = text != null ? Name.find(text) : name; // not added to the table outside a trace
                STATE.set(this, bits); // published with the task itself, so no fence
            }
        }

        /** Lane.submit: the record at the submit, in scope {@code scope} of stamp {@code stamp}. */
        void init(Lane l, int row, int bits, long now, Scope scope, long stamp) {
            lane = l;
            ctx = l.ctx;
            gen = l.gen;
            submit = now;
            this.scope = scope;
            scopeStamp = stamp;
            STATE.set(this, row << ROW | bits);
        }

        int row() { return state >> ROW; }

        boolean hasBody() { return false; }

        /** Neither begun nor cancelled (nor rejected) yet; any thread. */
        boolean waiting() { return (state & STATES) == NEW; }

        private void misuse(String what) { if (ctx != null) ctx.misuse(gen, what); }

        /** Whether the task is of a trace that is still open. Any thread. */
        private boolean live() { return ctx != null && ctx.live(gen); }

        /**
         * Begins the task on the calling thread and returns its span, which the caller closes; {@code null}
         * if it was cancelled or rejected first, or began before (misuse), so the work is skipped; {@link
         * Tempo#NOOP} when nothing is recorded, as on a thread past the {@link Options#lanes(int) lane limit},
         * where the task is cut off and its run not counted. On a thread already inside the trace (caller runs)
         * the span is a child of that thread's innermost open span, otherwise the root of the thread's lane.
         *
         * <pre>{@code
         * Tempo.Span s = task.tryBegin();
         * if (s == null) return; // cancelled before it began: recorded so, nothing to do
         * try (s) {
         *     work();
         * }
         * }</pre>
         *
         * A task with a body begins when it runs; calling this on it is misuse.
         */
        public Span tryBegin() {
            if (hasBody()) {
                misuse("tryBegin on a task with a body");
                return null;
            }
            return begin();
        }

        /** {@link #tryBegin()} without the body check: null unless this call won the task. */
        final Span begin() {
            int s;
            do {
                s = state;
                if ((s & STATES) != NEW) {
                    if ((s & STATES) == BEGUN) misuse("task begun twice");
                    return null;
                }
            } while (!STATE.compareAndSet(this, s, s | BEGUN));
            return live() ? record(true) : NOOP;
        }

        /**
         * Cancels the task before it begins, e.g. on an early exit; any thread, also outside a trace. True if
         * this call won the race with the begin: the body will not run, the task is recorded as cancelled
         * with its queue wait until now, and its future completes as cancelled. False if the task has begun,
         * or was cancelled or rejected already.
         */
        public boolean cancel() { return end(); }

        /** Marks the task rejected by its executor; returns, and is recorded, like {@link #cancel()}. */
        public boolean reject() { return end(); }

        private boolean end() {
            int s;
            do {
                s = state;
                if ((s & STATES) != NEW) return false;
            } while (!STATE.compareAndSet(this, s, s | ENDED));
            try {
                if (live()) record(false);
            } finally {
                ended();
            }
            return true;
        }

        /** Called once a cancel or reject won the task. */
        void ended() {}

        /** Right after a begin or cancel won the task: the first clock read ends the queue wait, before lane setup. */
        private Span record(boolean run) {
            Context ctx = this.ctx;
            long now = ctx.now(); // before the lane lookup: a thread's first task sets its lane up, which is run time
            wait = Math.max(0, now - submit);
            Lane l = laneHere(ctx);
            if (l == null) return pastLanes(ctx, run);
            Span s = l.task(this, run, now);
            if (s != null) return s;
            ctx.lost(this, false); // the depth cap: dropped there
            return NOOP;
        }

        /**
         * Begun or cancelled on a thread past the lane limit, which gets no lane: cut off, counted so unless cut
         * off at its submit (counted there), its queue wait in the totals, and its run once a body it begins
         * ends ({@link #lostAt}). A strict trace throws instead, after completing the future of a begun task
         * with the throwable ({@link #end} cancels a cancelled one's); the row reserved for its run goes back.
         */
        private Span pastLanes(Context ctx, boolean run) {
            if (!ctx.live(gen)) return NOOP; // closed meanwhile: no lane for the straggler, and nothing recorded
            if (lane.strict) {
                ctx.misused(gen, 1);
                if (row() >= 0) ctx.refund(1, gen);
                String lanes = ctx.maxLanes + (ctx.maxLanes == 1 ? " lane" : " lanes");
                AssertionError e = new AssertionError("Tempo misuse: a task past the limit of " + lanes);
                if (run) refused(e); // a cancel completes the future as cancelled (end)
                throw e;
            }
            if (run) STATE.getAndBitwiseOr(this, LOST);
            ctx.lost(this, row() >= 0);
            return NOOP;
        }

        /** A strict trace refused the begin past the lane limit with {@code e}, which is thrown next. */
        void refused(Throwable e) {}

        /** As a body starts: the clock if the task was begun past the lane limit, whose run its caller times; else {@link Long#MIN_VALUE}. */
        final long lostAt() { return (state & LOST) == 0 ? Long.MIN_VALUE : ctx.now(); }

        /**
         * As a body begun past the lane limit starts at {@code at} ({@link #lostAt}): leaves the thread's current
         * lane, of another trace or none, which {@link #lostRan} restores, so the body runs outside any trace and
         * nothing it opens is drawn or counted. That lane, or null.
         */
        static Lane outside(long at) {
            if (at == Long.MIN_VALUE) return null;
            ThreadSlot slot = SLOT.get();
            Lane outer = slot.current;
            slot.current = null;
            return outer;
        }

        /**
         * As the body started at {@code at} ({@link #lostAt}) ends: a run past the lane limit goes to the totals
         * of the task's name, and the thread is back in {@code outer}, the lane it left ({@link #outside}).
         */
        final void lostRan(long at, Lane outer) {
            if (at == Long.MIN_VALUE) return;
            long ran = Math.max(0, ctx.now() - at);
            SLOT.get().current = outer;
            Scope.each(null, ctx, gen, scope, scopeStamp, Scope.TOTAL, name.id, ran);
        }

        /** The calling thread's lane for the task: its current one in this trace, else an idle one, not the root's. */
        private Lane laneHere(Context ctx) {
            ThreadSlot slot = SLOT.get();
            Lane cur = slot.current;
            if (cur != null && cur.ctx == ctx && cur.gen == gen) return cur;
            Lane l = lane;
            int st = l.state(); // the fields between two reads of the state, as Context#idleLane reads them
            if ((st & Lane.KIND) != Lane.RETIRED && l.owner == Thread.currentThread() && l.gen == gen && l.depth == 0 && l.id != 0
                    && l.state() == st) return l;
            return slot.lane(ctx, gen);
        }

        /** Attaches a number to the task's record at the submit, dropped past the {@link Options#limit(int) room}; see {@link Task}. */
        public Task set(Name key, long value) { return event(key, ATTR_LONG, value); }

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        public Task set(String key, long value) { return ctx == null ? this : set(ctx.nameOf(key, gen), value); }

        public Task set(Name key, double value) { return event(key, ATTR_DOUBLE, Double.doubleToRawLongBits(value)); }

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        public Task set(String key, double value) { return ctx == null ? this : set(ctx.nameOf(key, gen), value); }

        private Task event(Name key, int kind, long value) {
            Lane l = lane;
            int s = state;
            if (atRecord(l, s) && !l.event(s >> ROW, l.ctx.attrKey(key, gen) << KIND_BITS | kind, value)) misuse(Span.STALE);
            return this;
        }

        /** Marks the task's record at the submit failed; its own span is marked when its body throws. */
        public Task fail() {
            Lane l = lane;
            int s = state;
            if (atRecord(l, s) && !l.flag(s >> ROW, FAILED)) misuse(Span.STALE);
            return this;
        }

        /** Whether the task has a record at the submit and this is its lane's owner; a foreign thread is misuse. */
        private boolean atRecord(Lane l, int s) {
            if (l == null || s >> ROW < 0) return false; // nothing recorded at the submit
            if (!live()) {
                misuse(Span.STALE); // dropped: its trace has closed
                return false;
            }
            if (Thread.currentThread() == l.owner) return true;
            misuse("task used on a foreign thread");
            return false;
        }

        /** Like {@link #fail()}; only the flag is recorded, not the throwable. */
        public Task fail(Throwable cause) { return fail(); }

        /** The task's name; any thread. */
        @Override public Name name() { return name; }

        /** The submit, in nanoseconds from the trace's start. */
        @Override
        public long startNanos() { return live() ? submit : 0; }

        /** The queue wait, {@link #waitNanos()}; the run is timed by the task's span. */
        @Override public long elapsedNanos() { return waitNanos(); }

        /** The queue wait: from the submit until now while waiting, until the begin or cancel once it came. */
        public long waitNanos() {
            if (!live()) return 0;
            return waiting() ? Math.max(0, ctx.now() - submit) : wait;
        }

        /** Whether a {@link #begin()} that returned null lost to an earlier begin (misuse), not to a cancel. */
        final boolean begunBefore() { return (state & STATES) == BEGUN; }

        static CancellationException cancelled() { return new CancellationException("Tempo task cancelled before it began"); }

        @SuppressWarnings("unchecked")
        static <T extends Throwable> T sneaky(Throwable t) throws T { throw (T) t; }

        /** After the constructor has recorded the submit: a null body is misuse there. */
        final void checkBody(Object body) { if (body == null) misuse("null task body"); }
    }

    /**
     * A task with a body that is also its {@link Future}, as a {@link java.util.concurrent.FutureTask} is:
     * the body runs at most once. A throwable from the body marks the task's span failed, completes the
     * future with it, and is thrown on to the caller, as from the plain body (a {@link Tempo#executor}'s
     * {@code submit} keeps it in the future only, as {@code ExecutorService.submit} does). The span closes
     * before the future completes. {@link #cancel(boolean)} first cancels the task ({@link Task#cancel()});
     * once the task has begun it cancels only the future, and the span is marked cancelled when it ends.
     */
    abstract static class TaskFuture<V> extends Task implements Future<V> {
        // The Future's state, in Task's FUTURE bits; as java.util.concurrent.FutureTask's.
        static final int PENDING = 0, COMPLETING = 1, NORMAL = 2, EXCEPTIONAL = 3, CANCELLED = 4,
                INTERRUPTING = 5, INTERRUPTED = 6;

        private Object outcome; // the result or the throwable; read after the state says so
        volatile Thread runner; // while it runs the body, for cancel(true)

        TaskFuture(Name name, String text, int bits) { super(name, text, bits); }

        TaskFuture(Lane l, Name name, int bits) { super(l, name, null, bits); }

        abstract V body() throws Exception;

        /** The result of an executor's {@code submit(task, result)}, kept in the outcome before the task begins. */
        final void preset(Object result) { if (waiting() && future() == PENDING) outcome = result; }

        @Override final boolean hasBody() { return true; }

        /** Begins the task and runs the body, unless it was cancelled or rejected first, or began before. */
        final void exec() {
            Span s = begin();
            if (s == null) return;
            runner = Thread.currentThread();
            long lost = lostAt();
            Lane outer = outside(lost);
            Object o = null;
            int f = NORMAL;
            try {
                if (future() == PENDING) o = body(); // a cancel of the future may have come since the begin
                if (o == null) o = outcome;          // a result preset by submit(task, result), or null
            } catch (Throwable t) {
                s.fail();
                o = t;
                f = EXCEPTIONAL;
            }
            finish(s, lost, outer, f, o);
            if (f == EXCEPTIONAL && (state & QUIET) == 0) throw Task.<RuntimeException>sneaky((Throwable) o);
        }

        /**
         * Ends span {@code s} of the body, or times its run past the lane limit from {@code lost} and returns to
         * lane {@code outer} ({@link #lostRan}), then completes the future with {@code o}.
         */
        final void finish(Span s, long lost, Lane outer, int f, Object o) {
            try {
                if (future() >= CANCELLED) s.cancel(); // the future was cancelled while the body ran
                s.close();
                lostRan(lost, outer);
            } finally {
                complete(f, o);
                runner = null;
                while (future() == INTERRUPTING) Thread.yield(); // let cancel(true) interrupt this task, not the next
            }
        }

        final int future() { return (state & FUTURE_MASK) >>> FUTURE; }

        private void complete(int f, Object o) {
            if (!future(PENDING, COMPLETING)) return;
            outcome = o;
            future(COMPLETING, f);
            wake();
        }

        /** Keeps a throwable of the body in the future only: {@code ExecutorService.submit} does so. */
        final void quiet() {
            int s;
            do {
                s = state;
            } while ((s & QUIET) == 0 && !Task.STATE.compareAndSet(this, s, s | QUIET));
        }

        /** Moves the future from {@code from} to {@code to}; false if it was not in {@code from}. */
        private boolean future(int from, int to) {
            int s;
            do {
                s = state;
                if ((s & FUTURE_MASK) >>> FUTURE != from) return false;
            } while (!Task.STATE.compareAndSet(this, s, s & ~FUTURE_MASK | to << FUTURE));
            return true;
        }

        /** Wakes the threads in {@link #get()}; they set WAITERS before they read the state, this reads it after. */
        private void wake() {
            if ((state & WAITERS) != 0) {
                synchronized (this) {
                    notifyAll();
                }
            }
        }

        @Override void ended() { if (future(PENDING, CANCELLED)) wake(); }

        /** The future completes with {@code e}, so no {@link #get()} waits for a body that never runs. */
        @Override void refused(Throwable e) { complete(EXCEPTIONAL, e); }

        /** Cancels the task if it has not begun; otherwise, as a {@code FutureTask}, the future while the body runs. */
        @Override
        public boolean cancel(boolean mayInterruptIfRunning) {
            if (cancel()) return true;
            if (!future(PENDING, mayInterruptIfRunning ? INTERRUPTING : CANCELLED)) return false;
            if (mayInterruptIfRunning) {
                try {
                    Thread t = runner;
                    if (t != null) t.interrupt();
                } finally {
                    future(INTERRUPTING, INTERRUPTED);
                }
            }
            wake();
            return true;
        }

        @Override public boolean isCancelled() { return future() >= CANCELLED; }

        @Override public boolean isDone() { return future() != PENDING; }

        @Override
        public V get() throws InterruptedException, ExecutionException {
            int f = future();
            if (f <= COMPLETING) f = await(false, 0L);
            return report(f);
        }

        @Override
        public V get(long timeout, TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
            if (unit == null) throw new NullPointerException();
            int f = future();
            if (f <= COMPLETING && (f = await(true, unit.toNanos(timeout))) <= COMPLETING) throw new TimeoutException();
            return report(f);
        }

        private int await(boolean timed, long nanos) throws InterruptedException {
            long deadline = timed ? System.nanoTime() + nanos : 0L;
            synchronized (this) {
                int s;
                do {
                    s = state;
                } while ((s & WAITERS) == 0 && !Task.STATE.compareAndSet(this, s, s | WAITERS));
                int f;
                while ((f = future()) <= COMPLETING) {
                    if (!timed) {
                        wait();
                    } else {
                        long left = deadline - System.nanoTime();
                        if (left <= 0L) return f;
                        TimeUnit.NANOSECONDS.timedWait(this, left);
                    }
                }
                return f;
            }
        }

        @SuppressWarnings("unchecked")
        private V report(int f) throws ExecutionException {
            if (f == NORMAL) return (V) outcome;
            if (f >= CANCELLED) throw new CancellationException();
            throw new ExecutionException((Throwable) outcome);
        }
    }

    /** A {@link Runnable} task from {@link Tempo#runnable}, and its {@link Future} (see {@link Task}). */
    public static final class RunnableTask extends TaskFuture<Void> implements RunnableFuture<Void> {
        private final Runnable body;

        RunnableTask(Name name, String text, Runnable body, int bits) {
            super(name, text, bits);
            this.body = body;
            checkBody(body);
        }

        /** A task submitted in lane {@code l}, the thread's current lane already read (null: outside a trace). */
        RunnableTask(Lane l, Name name, Runnable body) {
            super(l, name, 0);
            this.body = body;
            checkBody(body);
        }

        @Override
        Void body() {
            if (body != null) body.run();
            return null;
        }

        /** Begins the task and runs the body, unless it was cancelled or rejected first, or began before (misuse). */
        @Override public void run() { exec(); }
    }

    /**
     * A {@link Callable} task from {@link Tempo#callable}, and its {@link Future} (see {@link Task}): hand it
     * to an executor's {@code submit}, which calls {@link #call()}, or to a {@link Tempo#executor}.
     */
    public abstract static class CallableTask<V> extends TaskFuture<V> implements Callable<V> {
        private final Callable<V> body;

        CallableTask(Name name, String text, Callable<V> body, int bits) {
            super(name, text, bits);
            this.body = body;
            checkBody(body);
        }

        @Override V body() throws Exception { return body == null ? null : body.call(); }

        /**
         * Begins the task and calls the body; a throwable marks the span failed and is rethrown. Throws
         * {@link CancellationException} if the task was cancelled or rejected first. A second call is misuse:
         * it calls the body again, unrecorded.
         */
        @Override
        public V call() throws Exception {
            Span s = begin();
            if (s == null) {
                if (!begunBefore()) throw cancelled();
                return body();
            }
            runner = Thread.currentThread();
            long lost = lostAt();
            Lane outer = outside(lost);
            V v;
            try {
                v = body();
            } catch (Throwable t) {
                s.fail();
                finish(s, lost, outer, EXCEPTIONAL, t);
                throw t;
            }
            finish(s, lost, outer, NORMAL, v);
            return v;
        }
    }

    /** A {@link Supplier} task from {@link Tempo#supplier}, e.g. for {@code CompletableFuture.supplyAsync}. */
    public static final class SupplierTask<V> extends Task implements Supplier<V> {
        private final Supplier<V> body;

        SupplierTask(Name name, String text, Supplier<V> body) {
            super(name, text, 0);
            this.body = body;
            checkBody(body);
        }

        @Override boolean hasBody() { return true; }

        /**
         * Begins the task and gets the body's value; a throwable marks the span failed and is rethrown. Throws
         * {@link CancellationException} if the task was cancelled or rejected first. A second call is misuse:
         * it gets the body's value again, unrecorded.
         */
        @Override
        public V get() {
            Span s = begin();
            if (s == null) {
                if (!begunBefore()) throw cancelled();
                return body == null ? null : body.get();
            }
            long lost = lostAt();
            Lane outer = outside(lost);
            try {
                return body == null ? null : body.get();
            } catch (Throwable t) {
                s.fail();
                throw t;
            } finally {
                s.close();
                lostRan(lost, outer);
            }
        }
    }

    /** The class of every {@link CallableTask}: a {@link RunnableFuture} whose static type is no {@code Runnable}. */
    static final class CallTask<V> extends CallableTask<V> implements RunnableFuture<V> {
        CallTask(Name name, String text, Callable<V> body, int bits) { super(name, text, body, bits); }

        @Override public void run() { exec(); }
    }

    /** The task of an executor's {@code submit(Runnable, result)}: a runnable body with a set result. */
    static final class ResultTask<V> extends TaskFuture<V> implements RunnableFuture<V> {
        private final Runnable body;
        private final V result;

        ResultTask(Name name, Runnable body, V result) {
            super(name, null, QUIET);
            this.body = body;
            this.result = result;
            checkBody(body);
        }

        @Override
        V body() {
            if (body != null) body.run();
            return result;
        }

        @Override public void run() { exec(); }
    }

    /** {@link Tempo#executor}; {@code invokeAll} and {@code invokeAny} are its own, one task per element. */
    static final class TaskExecutor extends AbstractExecutorService {
        private final ExecutorService pool;
        private final Name name;

        TaskExecutor(ExecutorService pool, Name name) {
            this.pool = pool;
            this.name = name;
        }

        /** Runs {@code r} as a task; a throwable from it is thrown on the pool thread, as from a plain runnable. */
        @Override public void execute(Runnable r) { start(ours(r) ? (RunnableFuture<?>) r : new RunnableTask(SLOT.get().current, name, r)); }

        /** Submits {@code r} as a task, which is the future returned; a throwable from it stays in the future. */
        @Override public Future<?> submit(Runnable r) { return start(task(r, null)); }

        @Override public <T> Future<T> submit(Runnable r, T result) { return start(task(r, result)); }

        @Override public <T> Future<T> submit(Callable<T> c) { return start(task(c)); }

        /** A task that is its own future and runnable: one made by {@link Tempo#runnable}, {@link Tempo#callable}, or this executor. */
        private static boolean ours(Object r) { return r instanceof TaskFuture && r instanceof RunnableFuture; }

        /** {@code r} itself if it is a task (its throwable kept in the future, {@code result} its result), else a new task. */
        @SuppressWarnings("unchecked")
        private <T> RunnableFuture<T> task(Runnable r, T result) {
            if (!ours(r)) return result == null ? (RunnableFuture<T>) new RunnableTask(name, null, r, Task.QUIET)
                    : new ResultTask<>(name, r, result);
            TaskFuture<?> t = (TaskFuture<?>) r;
            t.quiet();
            if (result != null) t.preset(result);
            return (RunnableFuture<T>) r;
        }

        /** {@code c} itself if it is a task (its throwable kept in the future), else a new task. */
        @SuppressWarnings("unchecked")
        private <T> RunnableFuture<T> task(Callable<T> c) {
            if (!ours(c)) return new CallTask<>(name, null, c, Task.QUIET);
            ((TaskFuture<?>) c).quiet();
            return (RunnableFuture<T>) c;
        }

        private <F extends Runnable> F start(F t) {
            try {
                pool.execute(t);
            } catch (RejectedExecutionException e) {
                if (t instanceof Task) ((Task) t).reject();
                throw e;
            }
            return t;
        }

        /** As the JDK's: one task per element, all started, then awaited; a throwable cancels them all. */
        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks) throws InterruptedException {
            List<Future<T>> fs = new ArrayList<>(tasks.size());
            try {
                for (Callable<T> c : tasks) fs.add(start(task(c)));
                for (Future<T> f : fs) {
                    if (f.isDone()) continue;
                    try {
                        f.get();
                    } catch (CancellationException | ExecutionException ignored) {
                        // done, as invokeAll returns it
                    }
                }
                return fs;
            } catch (Throwable t) {
                cancel(fs, 0);
                throw t;
            }
        }

        /** As the JDK's: one task per element, started while time is left, awaited until the deadline. */
        @Override
        public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException {
            long nanos = unit.toNanos(timeout), deadline = System.nanoTime() + nanos;
            List<Future<T>> fs = new ArrayList<>(tasks.size());
            try {
                for (Callable<T> c : tasks) fs.add(task(c));
                int j = 0, n = fs.size();
                boolean late = false;
                for (int i = 0; i < n && !late; i++) {
                    if (i == 0 ? nanos <= 0 : deadline - System.nanoTime() <= 0) late = true;
                    else start((RunnableFuture<T>) fs.get(i));
                }
                for (; !late && j < n; j++) {
                    Future<T> f = fs.get(j);
                    if (f.isDone()) continue;
                    try {
                        f.get(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
                    } catch (CancellationException | ExecutionException ignored) {
                        // done, as invokeAll returns it
                    } catch (TimeoutException timedOut) {
                        late = true;
                        break;
                    }
                }
                if (late) cancel(fs, j);
                return fs;
            } catch (Throwable t) {
                cancel(fs, 0);
                throw t;
            }
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks) throws InterruptedException, ExecutionException {
            try {
                return any(tasks, false, 0);
            } catch (TimeoutException cannot) {
                throw new AssertionError(cannot);
            }
        }

        @Override
        public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
                throws InterruptedException, ExecutionException, TimeoutException {
            return any(tasks, true, unit.toNanos(timeout));
        }

        /**
         * One task per element, each in a runner that wakes this thread as it ends; the result of the first
         * to end normally, else the exception of the last. The others are cancelled.
         */
        private <T> T any(Collection<? extends Callable<T>> tasks, boolean timed, long nanos)
                throws InterruptedException, ExecutionException, TimeoutException {
            int n = tasks.size();
            if (n == 0) throw new IllegalArgumentException("no tasks");
            long deadline = timed ? System.nanoTime() + nanos : 0;
            List<RunnableFuture<T>> fs = new ArrayList<>(n);
            Object ended = new Object(); // notified as each task ends
            try {
                for (Callable<T> c : tasks) {
                    RunnableFuture<T> t = task(c);
                    fs.add(t);
                    Runnable runner = () -> {
                        try {
                            t.run();
                        } finally {
                            synchronized (ended) {
                                ended.notifyAll();
                            }
                        }
                    };
                    try {
                        pool.execute(runner);
                    } catch (RejectedExecutionException e) {
                        ((Task) t).reject();
                        throw e;
                    }
                }
                synchronized (ended) {
                    while (true) {
                        ExecutionException failed = null;
                        int done = 0;
                        for (RunnableFuture<T> f : fs) {
                            if (!f.isDone()) continue;
                            done++;
                            try {
                                return f.get();
                            } catch (ExecutionException e) {
                                failed = e;
                            } catch (CancellationException e) {
                                failed = new ExecutionException(e);
                            }
                        }
                        if (done == n) throw failed;
                        if (!timed) {
                            ended.wait();
                        } else {
                            long left = deadline - System.nanoTime();
                            if (left <= 0) throw new TimeoutException();
                            TimeUnit.NANOSECONDS.timedWait(ended, left);
                        }
                    }
                }
            } finally {
                cancel(fs, 0);
            }
        }

        /** Cancels the futures from index {@code from} on, interrupting those that run. */
        private static void cancel(List<? extends Future<?>> fs, int from) { for (int i = from; i < fs.size(); i++) fs.get(i).cancel(true); }

        @Override public void shutdown() { pool.shutdown(); }

        @Override public List<Runnable> shutdownNow() { return pool.shutdownNow(); }

        @Override public boolean isShutdown() { return pool.isShutdown(); }

        @Override public boolean isTerminated() { return pool.isTerminated(); }

        @Override
        public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            return pool.awaitTermination(timeout, unit);
        }

        @Override public String toString() { return "Tempo.executor(" + pool + ", " + (name == null ? null : name.text) + ")"; }
    }

    /** Tempo-Link (FORMAT.md section 9): {@code <base>#t=z.<base64url(raw DEFLATE(value))>}. */
    static final class Link {
        /** The viewer a link points at when neither the build nor {@code -Dtempo.linkBase} name one. */
        static final String DEFAULT_LINK_BASE = "https://dualuse.github.io/tempo/";
        static final String RESOURCE = "link-base.txt"; // next to Tempo.class

        /** The base the library was built with, read once when a link first needs it. */
        static final class Built {
            static final String BASE = read(Tempo.class.getResourceAsStream(RESOURCE));
        }

        /** {@code -Dtempo.linkBase} when it is a valid base, else the base the library was built with. */
        static String base() {
            String p = System.getProperty("tempo.linkBase");
            return p != null && valid(p) ? p : Built.BASE;
        }

        /** The base in a resource (closed here), or {@link #DEFAULT_LINK_BASE} if there is none or it is not valid. */
        static String read(InputStream resource) {
            try (InputStream in = resource) {
                String b = in == null ? "" : new String(in.readAllBytes(), StandardCharsets.UTF_8).trim();
                return valid(b) ? b : DEFAULT_LINK_BASE;
            } catch (IOException | RuntimeException e) {
                return DEFAULT_LINK_BASE;
            }
        }

        /** {@code base}, or the default for null. */
        static String base(String base) {
            if (base == null) return base();
            if (!valid(base)) throw new IllegalArgumentException("not a Tempo-Link base: " + base);
            return base;
        }

        /** An absolute URL of printable ASCII without {@code #} or {@code ,}. */
        static boolean valid(String base) {
            int colon = base.indexOf(':');
            if (colon < 1 || !isAsciiLetter(base.charAt(0))) return false;
            for (int i = 0; i < base.length(); i++) {
                char c = base.charAt(i);
                if (c <= ' ' || c >= 0x7F || c == '#' || c == ',') return false;
                if (i < colon && !isAsciiLetter(c) && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.') return false;
            }
            return true;
        }

        private static boolean isAsciiLetter(char c) { return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z'; }

        /** The link to {@code value} (ASCII) at {@code base}, one raw DEFLATE stream at level 9; empty for an empty value. */
        static String of(String base, String value) {
            if (value.isEmpty()) return "";
            Scratch x = new Scratch();
            try {
                return of(base, value, x).toString();
            } finally {
                if (x.deflater != null) x.deflater.end();
            }
        }

        /**
         * {@link #of(String, String)} of {@code value} in {@code x}'s scratch: the value's bytes, deflated by the
         * thread's pooled {@link Deflater} (reset), encoded into the link builder, which it returns.
         */
        static StringBuilder of(String base, CharSequence value, Scratch x) {
            int n = value.length();
            byte[] in = x.in;
            if (in.length < n) x.in = in = new byte[Math.max(n, 2 * in.length)];
            for (int i = 0; i < n; i++) in[i] = (byte) value.charAt(i); // ASCII
            Deflater d = x.deflater;
            if (d == null) x.deflater = d = new Deflater(Deflater.BEST_COMPRESSION, true);
            else d.reset();
            d.setInput(in, 0, n);
            d.finish();
            byte[] out = x.deflated;
            int m = 0;
            while (!d.finished()) {
                if (m == out.length) x.deflated = out = Arrays.copyOf(out, 2 * m);
                m += d.deflate(out, m, out.length - m);
            }
            StringBuilder b = x.link;
            b.setLength(0);
            b.append(base).append("#t=z.");
            base64(out, m, b);
            return b;
        }

        private static final char[] URL64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_".toCharArray();

        /** Appends {@code n} bytes of {@code in} as base64url without padding, as {@link Base64#getUrlEncoder()} writes them. */
        static void base64(byte[] in, int n, StringBuilder b) {
            int i = 0;
            for (; i + 2 < n; i += 3) {
                int v = (in[i] & 0xFF) << 16 | (in[i + 1] & 0xFF) << 8 | in[i + 2] & 0xFF;
                b.append(URL64[v >>> 18]).append(URL64[v >>> 12 & 63]).append(URL64[v >>> 6 & 63]).append(URL64[v & 63]);
            }
            if (i + 1 == n) {
                int v = (in[i] & 0xFF) << 16;
                b.append(URL64[v >>> 18]).append(URL64[v >>> 12 & 63]);
            } else if (i + 2 == n) {
                int v = (in[i] & 0xFF) << 16 | (in[i + 1] & 0xFF) << 8;
                b.append(URL64[v >>> 18]).append(URL64[v >>> 12 & 63]).append(URL64[v >>> 6 & 63]);
            }
        }
    }

    /** A trace's totals of one name ({@link Trace#total}), in nanoseconds, with its tasks' queue waits. */
    public static final class Total {
        static final Total EMPTY = new Total(0, 0, 0, 0, 0, 0);

        private final long count, sum, min, max, waitSum, waitMax;

        Total(long count, long sum, long min, long max, long waitSum, long waitMax) {
            this.count = count;
            this.sum = sum;
            this.min = min;
            this.max = max;
            this.waitSum = waitSum;
            this.waitMax = waitMax;
        }

        public long count() { return count; }

        public long sum() { return sum; }

        /** {@link #sum()} / {@link #count()}, 0 when nothing was counted. */
        public long mean() { return count == 0 ? 0 : sum / count; }

        public long min() { return min; }

        public long max() { return max; }

        /** Queue waits of the name's tasks, begun or cancelled; independent of {@link #count()}. */
        public long waitSum() { return waitSum; }

        public long waitMax() { return waitMax; }

        @Override
        public String toString() {
            return "count=" + count + " sum=" + sum + " mean=" + mean() + " min=" + min + " max=" + max
                    + " waitSum=" + waitSum + " waitMax=" + waitMax;
        }
    }

    @FunctionalInterface
    public interface ThrowingRunnable<E extends Exception> {
        void run() throws E;
    }

    @FunctionalInterface
    public interface ThrowingSupplier<T, E extends Exception> {
        T get() throws E;
    }
}
