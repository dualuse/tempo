package io.github.dualuse.tempo;

import java.io.IOException;
import java.io.InputStream;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.lang.ref.WeakReference;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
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
 * Tempo.Trace t = Tempo.trace("GET /search");
 * try (t) {
 *     try (Tempo.Span s = Tempo.span(DECODE)) {
 *         s.set("bytes", image.length);
 *     }
 * }
 * response.header("Tempo-Timing", t.toHeader()); // after the block: the root has closed
 * t.release();
 * }</pre>
 *
 * <p><b>Budget.</b> Every span and task is timed and counts in the totals of its name ({@link
 * Trace#total}). It is drawn while the trace has budget ({@link Options#budget}), first come, first
 * served; past it, a span is cut off with everything under it: not drawn, but still counted in the
 * totals; a task folds into the summary row of its name under its parent ({@link SpanView#aggregate()}).
 *
 * <p><b>Handles.</b> A {@link Span} is a handle that only its lane's owner thread may use. A recorded
 * span has a handle of its own for the whole trace, so {@code set}, {@code fail} and {@code cancel} after
 * close, as in a catch block right after, reach that span until the trace is released; then the thread
 * pools the handle for a span of a later trace. Spans cut off past the budget share one handle per depth.
 *
 * <p><b>Misuse.</b> Recording never throws into the caller. Misuse (a null name, a call on a closed,
 * foreign or released handle, a span closed out of order, a second begin) is healed and counted; with
 * {@link Options#strict} it throws an {@link AssertionError} at the call instead, and no handle is ever
 * pooled. The one exception is {@link #executor} over a null pool. Outside a trace every span is the
 * no-op {@link #NOOP}; after {@link Trace#release()} every read is empty and never throws.
 *
 * <p><b>Cost.</b> A span, drawn or cut off, allocates nothing once warm; a task allocates itself (see
 * CONTRIBUTING.md, "Four cost promises").
 *
 * <p>Work for another thread is a {@link Task}: {@link #runnable}, {@link #callable} or {@link
 * #supplier} where it is submitted, or a {@link #executor} that makes one of every submit; it records its
 * queue wait. A trace started inside another one is a self-contained block (see {@link Trace}). Build
 * with {@code -Xlint} and a span opened by try-with-resources but not used in its block warns; {@code
 * @SuppressWarnings("try")} silences it, or {@link #run} and {@link #call} are the compact form.
 */
public final class Tempo {

    // Row flag bits (16-bit column). RETRO: a phase named after the fact (done(name) with none open), which
    // the render puts before the spans that started with it. LABELED: a phase with a label, for Runtime.
    static final int PHASE = 1, RETRO = 1 << 1, HANDOFF = 1 << 2, WAIT = 1 << 3, FAILED = 1 << 4,
            CANCELLED = 1 << 5, HEALED = 1 << 6, MISUSE = 1 << 7, LABELED = 1 << 8, TASK = 1 << 9,
            UNRUN = 1 << 10; // UNRUN: a task cancelled before it began
    static final int NEVER = 1 << 11; // in an aggregate's flags only: no handoff of it started

    // Event kinds, in the low KIND_BITS of an event's key; the rest is a Name id for attributes.
    static final int KIND_BITS = 4, KIND_MASK = (1 << KIND_BITS) - 1,
            XPARENT = 1, QWAIT = 2, CPU = 3, ATTR_LONG = 4, ATTR_DOUBLE = 5, LABEL = 6;

    static final LongSupplier SYSTEM_CLOCK = System::nanoTime;

    static final ThreadLocal<ThreadSlot> SLOT = ThreadLocal.withInitial(ThreadSlot::new);

    /** The handle that records nothing. Every method on it returns at once; never {@code null}. */
    public static final Span NOOP = new Span(null, Context.NONE, 0);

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
     * On a thread inside a trace already it opens a self-contained block of that trace instead (see {@link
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
    public static ExecutorService executor(ExecutorService pool, Name name) { return new TaskExecutor(pool(pool), name); }

    /** Like {@link #executor(ExecutorService, Name)}; the name is added to the global table if new. */
    public static ExecutorService executor(ExecutorService pool, String name) {
        return new TaskExecutor(pool(pool), name == null ? null : Name.intern(name, false));
    }

    private static ExecutorService pool(ExecutorService pool) {
        if (pool == null) throw new NullPointerException("pool");
        return pool;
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
     * static final Tempo.Options BLOCK = Tempo.Options.DEFAULTS.budget(64).strict(true);
     * static final Tempo.Options DEBUG = BLOCK.cpu(true); // BLOCK still takes the trace's CPU setting
     * }</pre>
     *
     * A self-contained block (see {@link Trace}) takes {@code clock} and {@code lanes} from the outer trace;
     * the rest holds for its own subtree and its tasks. Its {@code budget} is a sub-budget, taken from what
     * the outer trace has left; {@code strict} only widens. What a block leaves unset it takes from the
     * outer trace, and without a {@code budget} it draws from what the outer trace has left.
     */
    public static final class Options {
        /** The defaults, what a trace takes without {@code Options}: derive a configuration from it. */
        public static final Options DEFAULTS = new Options();
        // Bits of `set`: the settings given by a setter, which a block takes instead of the outer trace's.
        static final int BUDGET = 1, HEADER_BYTES = 1 << 1, CPU = 1 << 2;

        final int budget, headerBytes, lanes;
        final boolean cpu, strict;
        final LongSupplier clock, cpuClock; // cpuClock: tests only; null reads the thread's CPU time
        final LongSupplier wallClock;       // tests only
        final int set;                      // BUDGET, HEADER_BYTES, CPU: given by a setter

        /** The defaults: a budget of 512, 3,000 header bytes, 256 lanes, no CPU time, lenient. */
        public Options() { this(512, 3000, 256, false, false, SYSTEM_CLOCK, null, System::currentTimeMillis, 0); }

        private Options(int budget, int headerBytes, int lanes, boolean cpu, boolean strict, LongSupplier clock,
                LongSupplier cpuClock, LongSupplier wallClock, int set) {
            this.budget = budget;
            this.headerBytes = headerBytes;
            this.lanes = lanes;
            this.cpu = cpu;
            this.strict = strict;
            this.clock = clock;
            this.cpuClock = cpuClock;
            this.wallClock = wallClock;
            this.set = set;
        }

        /** Whether setting {@code bit} was given by a setter. */
        boolean isSet(int bit) { return (set & bit) != 0; }

        /**
         * Spans and tasks drawn individually per trace, default 512, first come, first served. Past it a
         * span is cut off with everything under it, counted in the totals only and as dropped ({@code x=});
         * a task folds into the summary row of its name under its parent ({@link SpanView#aggregate()}) with
         * its queue wait. Lanes take the budget in blocks of {@code max(1, budget / 64)} and give back what
         * they did not use when their task ends.
         */
        public Options budget(int spans) {
            return new Options(Math.max(0, spans), headerBytes, lanes, cpu, strict, clock, cpuClock, wallClock,
                    set | BUDGET);
        }

        /**
         * Thread CPU time, off by default. With {@code true} it is measured for the trace's root and each
         * block's, for every task begun on another thread (a lane root), and for the spans that ask with
         * {@link Span#cpu()}; see {@link SpanView#cpuNanos()}. The first read in a JVM sets the clock up (it
         * loads the management bean: milliseconds); a trace that measures CPU pays it on the thread that
         * starts it, in the root's time, so no task's queue wait or run time ever includes it.
         */
        public Options cpu(boolean on) { return new Options(budget, headerBytes, lanes, on, strict, clock, cpuClock, wallClock, set | CPU); }

        /** A fake CPU clock for tests, read on the calling thread like the real one; -1 is "not measured". */
        Options cpuClock(LongSupplier cpuNanos) { return new Options(budget, headerBytes, lanes, cpu, strict, clock, cpuNanos, wallClock, set); }

        /** A fake wall clock in epoch milliseconds for tests, read once when the trace starts. */
        Options wallClock(LongSupplier millis) { return new Options(budget, headerBytes, lanes, cpu, strict, clock, cpuClock, millis, set); }

        /** Byte limit of {@link Trace#toHeader()} and of the value {@link Trace#toLink()} carries; default 3000. */
        public Options headerBytes(int max) {
            return new Options(budget, Math.max(0, max), lanes, cpu, strict, clock, cpuClock, wallClock,
                    set | HEADER_BYTES);
        }

        /** Nanosecond clock for every timestamp of the trace; default {@code System::nanoTime}. For tests. */
        public Options clock(LongSupplier nanoClock) {
            return new Options(budget, headerBytes, lanes, cpu, strict, nanoClock == null ? SYSTEM_CLOCK : nanoClock,
                    cpuClock, wallClock, set);
        }

        /**
         * Lanes of one trace, the root's included; default 256, at least 1. A lane is one thread's record of
         * the trace, so a pool of platform threads stays far below the cap; with a thread per task (virtual
         * threads) the tasks begun past it are not recorded but counted as dropped, their queue waits in
         * {@link Trace#total(Name)}.
         */
        public Options lanes(int max) {
            return new Options(budget, headerBytes, Math.max(1, max), cpu, strict, clock, cpuClock, wallClock, set);
        }

        /** Throws {@link AssertionError} at the offending call on misuse instead of healing silently. */
        public Options strict(boolean on) { return new Options(budget, headerBytes, lanes, cpu, on, clock, cpuClock, wallClock, set); }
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

    /** Per-trace settings, counters and the lane registry; lanes and tasks reference this, not the {@link Trace}. */
    static final class Context {
        private static final AtomicLong IDS = new AtomicLong();
        private static final VarHandle LANES = Handles.field(Context.class, "lanes", Lane.class),
                DROPPED = Handles.field(Context.class, "dropped", int.class),
                UNATTRIBUTED = Handles.field(Context.class, "unattributed", int.class);

        static final Context NONE = new Context();

        final long id, epoch, wall; // wall: epoch milliseconds at the start
        final LongSupplier clock, cpuClock;
        final int maxLanes;
        private volatile int unattributed; // occurrences of blocks kept in an enclosing scope's entry (Lane#aggregate)
        final AtomicInteger misuses = new AtomicInteger();
        /** The trace's own scope, its root {@link Trace}, where every block's chain ({@link Trace#up}) ends. */
        final Trace root;
        volatile boolean released;
        private volatile Lane lanes;    // CAS-linked registry, newest first
        private volatile int dropped;   // tasks left unrecorded at the lane cap
        private long[] lost;            // guarded by this: (laneId << 32 | row, submit) of handoffs whose task has no record
        private int lostCount;

        private Context() {
            id = -1;
            epoch = wall = 0;
            // Not Tempo.SYSTEM_CLOCK: this runs in Context's class initializer, which must not start Tempo's,
            // or Tempo.NOOP would be built while Context.NONE is still null.
            clock = System::nanoTime;
            cpuClock = null;
            maxLanes = 0;
            root = new Trace(this);
        }

        /** {@code zero}: the clock read as {@link Tempo#trace} was entered, the zero point and the root's start. */
        Context(Options o) { // tests: a context without a trace, its zero point now
            this(o, o.clock.getAsLong());
        }

        Context(Options o, long zero) {
            epoch = zero;
            wall = o.wallClock.getAsLong();
            id = IDS.incrementAndGet();
            clock = o.clock;
            cpuClock = o.cpuClock;
            maxLanes = o.lanes;
            root = new Trace(this, o);
        }

        long now() { return clock.getAsLong() - epoch; }

        long cpuNow() { return cpuClock == null ? Cpu.now() : cpuClock.getAsLong(); }

        static AssertionError printerThrew(Throwable t) { return new AssertionError("Tempo misuse: a printer threw " + t, t); }

        boolean full() {
            Lane head = lanes;
            return head != null && head.id + 1 >= maxLanes;
        }

        /** Adds a lane to the registry; null when the trace has its maximum of lanes. */
        Lane register(Lane lane) {
            Lane head;
            do {
                head = lanes;
                if (head != null && head.id + 1 >= maxLanes) return null;
                lane.next = head;
                lane.id = head == null ? 0 : head.id + 1;
            } while (!LANES.compareAndSet(this, head, lane));
            // release() stores released, then walks the registry; this CASed the registry, then reads released
            if (released) lane.requestRetire();
            return lane;
        }

        /** A task lane of {@code owner} whose root is closed; called by the owner, which alone writes depth. */
        Lane idleLane(Thread owner) {
            for (Lane l = lanes; l != null; l = l.next) {
                if (l.owner == owner && l.id != 0 && l.depth == 0 && !l.retired()) return l;
            }
            return null;
        }

        Lane[] lanesById() {
            Lane head = lanes;
            Lane[] out = new Lane[head == null ? 0 : head.id + 1];
            for (Lane l = head; l != null; l = l.next) out[l.id] = l;
            return out;
        }

        /** The lane with id {@code id}, or null. */
        Lane lane(int id) {
            for (Lane l = lanes; l != null; l = l.next) if (l.id == id) return l;
            return null;
        }

        void release() {
            if (released) return;
            released = true;
            for (Lane l = lanes; l != null; l = l.next) l.requestRetire();
        }

        int dropped() {
            int n = dropped;
            for (Lane l = lanes; l != null; l = l.next) n += l.dropped;
            return n;
        }

        int folded() {
            int n = 0;
            for (Lane l = lanes; l != null; l = l.next) n += l.folded;
            return n;
        }

        int cutOff() {
            int n = 0;
            for (Lane l = lanes; l != null; l = l.next) n += l.cutOff;
            return n;
        }

        /** Occurrences in blocks kept in an enclosing scope's aggregate entry, for want of room; see {@link Lane#aggregate}. */
        int unattributedCount() { return unattributed; }

        /** Counts one such occurrence; any lane, rarely (past a lane's room for blocks). */
        void unattributed() { UNATTRIBUTED.getAndAdd(this, 1); }

        /** {@link Snapshot#total} read in place; a read racing {@link #release()} is thrown away, as a Snapshot's. */
        Total total(int id) {
            if (released) return Total.EMPTY;
            long count = 0, sum = 0, min = Long.MAX_VALUE, max = 0, waitSum = 0, waitMax = 0;
            try {
                for (Lane l = lanes; l != null; l = l.next) {
                    if (l.retired()) continue;
                    long commit = l.committed();
                    int rows = (int) (commit >>> 32), events = (int) commit;
                    Rows[] rs = l.rowChunks();
                    Events[] es = l.eventChunks();
                    for (int r = 0; r < rows; r++) {
                        long d = Lane.counted(rs[r >>> Lane.CHUNK_BITS], r & Lane.MASK, id);
                        if (d == Lane.OPEN) continue;
                        count++;
                        sum += d;
                        min = Math.min(min, d);
                        max = Math.max(max, d);
                    }
                    for (int e = 0; e < events; e++) { // every task row, begun or cancelled, has one QWAIT
                        Events c = es[e >>> Lane.CHUNK_BITS];
                        int i = e & Lane.MASK;
                        if ((c.key[i] & KIND_MASK) != QWAIT || Lane.nameOf(rs, c.row[i]) != id) continue;
                        long w = c.value[i];
                        waitSum += w;
                        waitMax = Math.max(waitMax, w);
                    }
                    Aggs a = (Aggs) Lane.AGGS.getAcquire(l);
                    for (int e = 0, n = a == null ? 0 : a.size(); e < n; e++) {
                        if (!Aggs.counts(a.keys, a.cells, e, id)) continue;
                        int b = e * Aggs.CELLS, kind = a.keys[e * Aggs.KEY + Aggs.KIND];
                        if (kind != Aggs.UNRUN) { // a folded or undrawn task that ran, an add in a nested Trace Block
                            count += a.cells[b + Aggs.COUNT];
                            sum += a.cells[b + Aggs.SUM];
                            min = Math.min(min, a.cells[b + Aggs.MIN]);
                            max = Math.max(max, a.cells[b + Aggs.MAX_DUR]);
                        }
                        if (kind == Aggs.RAN || kind == Aggs.UNRUN) { // folded tasks, run or cancelled, waited
                            waitSum += a.cells[b + Aggs.WAIT_SUM];
                            waitMax = Math.max(waitMax, a.cells[b + Aggs.WAIT_MAX]);
                        }
                    }
                }
            } catch (RuntimeException e) {
                VarHandle.acquireFence();
                if (released) return Total.EMPTY;
                throw e;
            }
            VarHandle.acquireFence();
            return released ? Total.EMPTY : Totals.merge(root.totals, id, count, sum, min, max, waitSum, waitMax);
        }

        /** The totals of {@code id} in block {@code block}, read via {@link Reach}; as racy as {@link #total(int)}. */
        Total total(int id, Trace block) {
            if (released) return Total.EMPTY;
            long[] sum = {0, 0, Long.MAX_VALUE, 0, 0, 0}; // count, sum, min, max, waitSum, waitMax
            try {
                if (block.row == Lane.FRAME) { // cut off: no rows, only the aggregates of its scope
                    for (Lane l = lanes; l != null; l = l.next) if (!l.retired()) aggregates(l, 0, Integer.MAX_VALUE, id, block, sum);
                } else {
                    Reach in = Reach.of(block);
                    if (in != null) in.sum(id, sum);
                }
            } catch (RuntimeException e) {
                VarHandle.acquireFence();
                if (released) return Total.EMPTY;
                throw e;
            }
            VarHandle.acquireFence();
            return released ? Total.EMPTY : Totals.merge(block.totals, id, sum[0], sum[1], sum[2], sum[3], sum[4], sum[5]);
        }

        /** Adds to {@code sum} the entries of {@code id} of lane {@code l} in {@code [from, to)} within block. */
        static void aggregates(Lane l, int from, int to, int id, Trace block, long[] sum) {
            Aggs a = (Aggs) Lane.AGGS.getAcquire(l);
            if (a == null) return;
            for (int e = from, n = Math.min(a.size(), to); e < n; e++) {
                if (!Aggs.counts(a.keys, a.cells, e, id) || !Trace.within(a.scopes[e], block)) continue;
                int b = e * Aggs.CELLS, kind = a.keys[e * Aggs.KEY + Aggs.KIND];
                if (kind != Aggs.UNRUN) {
                    sum[0] += a.cells[b + Aggs.COUNT];
                    sum[1] += a.cells[b + Aggs.SUM];
                    sum[2] = Math.min(sum[2], a.cells[b + Aggs.MIN]);
                    sum[3] = Math.max(sum[3], a.cells[b + Aggs.MAX_DUR]);
                }
                if (kind == Aggs.RAN || kind == Aggs.UNRUN) {
                    sum[4] += a.cells[b + Aggs.WAIT_SUM];
                    sum[5] = Math.max(sum[5], a.cells[b + Aggs.WAIT_MAX]);
                }
            }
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

        /** Tests: the trace's own budget not handed out to a lane. */
        int unspent() { return root.unspent(); }

        /** A task begun or cancelled without a record, at the lane cap ({@code count}) or another; its wait counts. */
        void lost(Task h, boolean count) {
            if (count) DROPPED.getAndAdd(this, 1);
            if (released) return;
            h.scope().addTotal(h.name.id, true, h.wait);
            if (h.undrawn()) return;
            int row = h.row();
            synchronized (this) {
                if (lost == null) lost = new long[8];
                else if (lostCount == lost.length) lost = Arrays.copyOf(lost, 2 * lostCount);
                lost[lostCount++] = (long) h.lane.id << 32 | row & 0xFFFF_FFFFL;
                lost[lostCount++] = h.submit;
            }
        }

        /** Pairs of {@code (laneId << 32 | row, submit)}; a folded task's row is {@code ~entry}. */
        synchronized long[] lost() {
            return lost == null ? new long[0] : Arrays.copyOf(lost, lostCount);
        }
    }

    /**
     * The rows of a block's subtree, read for its totals on the lanes they can be on: its own lane from its
     * row to where it ended (to the commit while it is open, or once a task of it ran there after it
     * ended), and each lane where a task of it began or was cancelled, whole ({@link Trace#lanesRan}). A
     * row is in as {@link Context#subtree} decides. One bit per row read, so the read is as large as the
     * block, not the trace; links are followed until nothing changes.
     */
    static final class Reach {
        final Trace block;
        final Lane[] lane;
        final int[] from, to, events, eventsTo, aggs, aggsTo;
        final long[][] in;
        int n;

        private Reach(Trace block, int lanes) {
            this.block = block;
            lane = new Lane[lanes];
            from = new int[lanes];
            to = new int[lanes];
            events = new int[lanes];
            eventsTo = new int[lanes];
            aggs = new int[lanes];
            aggsTo = new int[lanes];
            in = new long[lanes][];
        }

        /** The subtree of block {@code block}, its rows decided; null if its row is not published yet. */
        static Reach of(Trace block) {
            Lane own = block.lane;
            Context ctx = own.ctx;
            long commit = own.committed();
            int rows = (int) (commit >>> 32), r = block.row;
            if (own.retired() || r >= rows) return null;
            int ran = block.lanesRan(), mine = 1 << Math.min(own.id, 31);
            long closed = block.closedAt();
            int lanes = 1 + Integer.bitCount(ran & ~mine & 0x7FFF_FFFF);
            if (ran < 0) lanes += Math.max(0, (ctx.lanes == null ? 0 : ctx.lanes.id + 1) - 31);
            Reach x = new Reach(block, lanes);
            Aggs a = (Aggs) Lane.AGGS.getAcquire(own);
            int size = a == null ? 0 : a.size();
            if (closed != 0 && (ran & mine) == 0) { // ended, and none of its tasks ran here since: up to its end
                x.add(own, r, Math.min(rows, (int) (closed & 0x1F_FFFF) - 1), block.eventsBefore(),
                        Math.min((int) commit, (int) (closed >>> 21 & 0x1F_FFFF)), block.aggsBefore(), Math.min(size, (int) (closed >>> 42)));
            } else {
                x.add(own, r, rows, block.eventsBefore(), (int) commit, block.aggsBefore(), size);
            }
            for (Lane l = ctx.lanes; l != null && ran != 0; l = l.next) {
                if (l == own || l.retired() || (ran & 1 << Math.min(l.id, 31)) == 0) continue;
                long c = l.committed();
                Aggs t = (Aggs) Lane.AGGS.getAcquire(l);
                x.add(l, 0, (int) (c >>> 32), 0, (int) c, 0, t == null ? 0 : t.size());
            }
            while (x.pass()) { }
            return x;
        }

        private void add(Lane l, int rowsFrom, int rowsTo, int eventsFrom, int eventsTo, int aggsFrom, int aggsTo) {
            if (n == lane.length) return; // a lane registered after the count
            lane[n] = l;
            from[n] = rowsFrom;
            to[n] = Math.max(rowsFrom, rowsTo);
            events[n] = eventsFrom;
            this.eventsTo[n] = Math.max(eventsFrom, eventsTo);
            aggs[n] = aggsFrom;
            this.aggsTo[n] = Math.max(aggsFrom, aggsTo);
            in[n] = new long[(to[n] - rowsFrom + 63) >>> 6];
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
                        y = true; // the block's own row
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

        /** Adds to {@code sum} what {@link Context#total(int, Trace)} counts of {@code id} on the lanes read. */
        void sum(int id, long[] sum) {
            for (int k = 0; k < n; k++) {
                Lane l = lane[k];
                Rows[] rs = l.rowChunks(); // after the commit, read in of()
                Events[] es = l.eventChunks();
                for (int r = from[k]; r < to[k]; r++) {
                    if (!has(k, r)) continue;
                    long d = Lane.counted(rs[r >>> Lane.CHUNK_BITS], r & Lane.MASK, id);
                    if (d == Lane.OPEN) continue;
                    sum[0]++;
                    sum[1] += d;
                    sum[2] = Math.min(sum[2], d);
                    sum[3] = Math.max(sum[3], d);
                }
                for (int e = events[k]; e < eventsTo[k]; e++) { // every task row, begun or cancelled, has one QWAIT
                    Events c = es[e >>> Lane.CHUNK_BITS];
                    int i = e & Lane.MASK, r = c.row[i];
                    if ((c.key[i] & KIND_MASK) != QWAIT || !has(k, r) || Lane.nameOf(rs, r) != id) continue;
                    long w = c.value[i];
                    sum[4] += w;
                    sum[5] = Math.max(sum[5], w);
                }
                Context.aggregates(l, aggs[k], aggsTo[k], id, block, sum);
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
                NEXT = Handles.field(Totals.class, "next", Totals.class);

        private final int[] keys;   // name id + 1; 0 is a free slot
        private final long[] cells; // CELLS per slot; MIN holds Long.MAX_VALUE - min, so every extreme is a max from 0
        private volatile Totals next;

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
        }

        /** A copy that no later add changes. */
        Totals copy() { return new Totals(this); }

        void add(int id, boolean wait, long nanos) {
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
     * Pool threads interleave tasks of concurrent traces, so the slot remembers its lanes of the last
     * four traces; a lane found retired or collected is dropped at the next lookup. A miss reuses the
     * thread's idle lane from the trace's registry before it registers a new one, so a trace holds at
     * most one idle lane per thread. The references are weak: a lane reaches its trace's registry, so a
     * strong one would keep an unreleased trace alive for as long as the thread idles.
     *
     * <p>The slot also pools the handles of the thread's recorded spans and phases, which a lane gives
     * back when it retires, and the arrays of its retired lanes. Pooled handles reach no lane and no trace.
     */
    static final class ThreadSlot {
        private static final VarHandle RETURNED = Handles.field(ThreadSlot.class, "returned", Span.class),
                RETURNED_PHASES = Handles.field(ThreadSlot.class, "returnedPhases", Phase.class),
                RETURNED_KITS = Handles.field(ThreadSlot.class, "returnedKits", Kit.class);

        Lane current;
        StringBuilder text; // the header encoder's, reused while it stays small (Header.KEEP)
        @SuppressWarnings("unchecked")
        final WeakReference<Lane>[] lanes = new WeakReference[4];
        private int victim;
        // Pooled handles, linked by Span.link: spare is the owner's own list; returned is a stack that a
        // retiring lane pushes its handles onto from any thread, and that the owner takes whole.
        private Span spare;
        @SuppressWarnings("unused") private volatile Span returned;
        // The same for the phase handles, linked by Phase.link, and for the lanes' arrays, linked by Kit.link.
        private Phase sparePhase;
        @SuppressWarnings("unused") private volatile Phase returnedPhases;
        private Kit spareKit;
        @SuppressWarnings("unused") private volatile Kit returnedKits;

        /** Owner only: a pooled handle, or null if there is none. */
        Span take() {
            Span h = spare;
            if (h == null) {
                if (RETURNED.getAcquire(this) == null) return null;
                h = (Span) RETURNED.getAndSet(this, null);
            }
            spare = h.link;
            return h;
        }

        /** Any thread: pools the handles from {@code head} to {@code tail}, linked by {@link Span#link}. */
        void give(Span head, Span tail) {
            Span top;
            do {
                top = (Span) RETURNED.getVolatile(this);
                tail.link = top;
            } while (!RETURNED.compareAndSet(this, top, head));
        }

        /** Owner only: a pooled phase handle, or null if there is none. */
        Phase takePhase() {
            Phase p = sparePhase;
            if (p == null) {
                if (RETURNED_PHASES.getAcquire(this) == null) return null;
                p = (Phase) RETURNED_PHASES.getAndSet(this, null);
            }
            sparePhase = p.link;
            return p;
        }

        /** Any thread: pools the phase handles from {@code head} to {@code tail}, linked by {@link Phase#link}. */
        void givePhases(Phase head, Phase tail) {
            Phase top;
            do {
                top = (Phase) RETURNED_PHASES.getVolatile(this);
                tail.link = top;
            } while (!RETURNED_PHASES.compareAndSet(this, top, head));
        }

        /** Owner only: the arrays of a lane this thread had before, or null if there are none. */
        Kit takeKit() {
            Kit k = spareKit;
            if (k == null) {
                if (RETURNED_KITS.getAcquire(this) == null) return null;
                k = (Kit) RETURNED_KITS.getAndSet(this, null);
            }
            spareKit = k.link;
            k.link = null;
            return k;
        }

        /** Any thread: pools the arrays of a retired lane of this thread. */
        void giveKit(Kit k) {
            Kit top;
            do {
                top = (Kit) RETURNED_KITS.getVolatile(this);
                k.link = top;
            } while (!RETURNED_KITS.compareAndSet(this, top, k));
        }

        /** Handles pooled, span and phase handles; for tests, while no thread uses the slot. */
        int pooled() {
            int n = 0;
            for (Span h = spare; h != null; h = h.link) n++;
            for (Span h = returned; h != null; h = h.link) n++;
            for (Phase p = sparePhase; p != null; p = p.link) n++;
            for (Phase p = returnedPhases; p != null; p = p.link) n++;
            return n;
        }

        /** An idle lane of this thread for the trace: cached, found in the registry, or new; null at the lane cap. */
        Lane lane(Context ctx) {
            int free = -1;
            for (int i = 0; i < lanes.length; i++) {
                WeakReference<Lane> w = lanes[i];
                Lane l = w == null ? null : w.get();
                if (l == null || l.retired()) {
                    lanes[i] = null;
                    if (free < 0) free = i;
                } else if (l.ctx == ctx && l.depth == 0) {
                    return l;
                }
            }
            Lane l = ctx.idleLane(Thread.currentThread());
            if (l == null && !ctx.full()) {
                Lane fresh = new Lane(ctx, this);
                if ((l = ctx.register(fresh)) == null) fresh.giveBack(); // the cap was reached in between
            }
            if (l != null) lanes[free >= 0 ? free : victim++ & 3] = l.ref();
            return l;
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * The arrays of a lane: its chunk tables, open stack, frame and phase state and aggregates. A thread's
     * slot pools them from one of its lanes to the next, so a thread's lane in its next trace allocates only
     * itself (see {@link Lane#retire}). A lane retired races readers on other threads as its chunks do: a
     * reader of a released trace may see the arrays in use by a later lane, and discards what it read.
     */
    static final class Kit {
        /** Aggregates up to this many entries (152 B each) are pooled with the kit; a larger table goes to the GC. */
        static final int KEEP_AGGS = 512;
        /** Chunk directories up to this many entries (131,072 rows or events) are pooled with the kit; a larger one goes to the GC. */
        static final int KEEP_CHUNKS = 512;

        Rows[] rows;     // null: a new one of Lane.CHUNKS entries
        Events[] events; // null: a new one with the lane's first event
        final int[] rowAt = new int[Lane.MAX_DEPTH];
        final Span[] handles = new Span[Lane.MAX_DEPTH];
        Span[] frames;
        Aggs aggs;
        long[] times, cpuAt;
        int[] phaseAt;
        Phase[] rowless;
        Trace[] outer;
        int[] outerAt;
        Lane[] crossLane;
        int[] crossRow;
        Kit link; // the next kit in its slot's pool

        Kit() {
        }

        /** Tests: directories of {@code chunks} entries to begin with, so that a few rows and events grow them. */
        Kit(int chunks) {
            rows = new Rows[chunks];
            events = new Events[chunks];
        }
    }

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
        // CHUNKS: the entries a chunk directory starts with; it doubles as the rows or events need. The caps
        // keep a lane's rows + 1 and events within the 21 bits each that Trace#closed packs them in.
        static final int CHUNK_BITS = 8, CHUNK = 1 << CHUNK_BITS, MASK = CHUNK - 1, CHUNKS = 64,
                MAX_ROWS = 1 << 20, MAX_EVENTS = 1 << 20, MAX_DEPTH = 35;
        // state = epoch * EPOCH + kind; the epoch counts the owner's IDLE -> ACTIVE moves, so a reader that
        // finds the same IDLE state before and after its reads knows nothing was written in between.
        static final int IDLE = 0, ACTIVE = 1, RETIRED = 2, KIND = 3, EPOCH = 4, FRAME = -1;
        // rowAt values without a row: NO_ROW in a cut-off span or nested Trace Block, and in a folded task
        // begun outside the trace; CROSS in a task whose spans hang from row crossRow[d] of lane crossLane[d], where it was
        // submitted: an undrawn task begun outside the trace, or an undrawn or folded task begun inline in
        // another scope than its own.
        static final int NO_ROW = -1, CROSS = -2;
        static final long OPEN = Long.MIN_VALUE;

        private static final VarHandle COMMIT = Handles.field(Lane.class, "commit", long.class),
                STATE = Handles.field(Lane.class, "state", int.class),
                LABELS = Handles.field(Lane.class, "labels", String[].class),
                ROWS = Handles.field(Lane.class, "rows", Rows[].class),
                EVENTS = Handles.field(Lane.class, "events", Events[].class),
                AGGS = Handles.field(Lane.class, "aggs", Aggs.class),
                DUR = Handles.LONGS;

        /** The lane of a pooled handle: retired from the start, so every use of such a handle is stale. */
        static final Lane POOLED = new Lane(Context.NONE, null);

        static {
            POOLED.state = RETIRED;
        }

        final Context ctx;
        final Thread owner;
        final ThreadSlot slot;
        int id;
        Lane next; // trace registry link, set before the lane is published

        // Chunk directories: a chunk is stored in its directory before the commit that exposes its first
        // element. A full directory grows into a copy of twice the entries, stored via ROWS or EVENTS
        // .setRelease before that commit, like a new one: a reader on another thread acquires the commit
        // first, then the directory, once (rowChunks, eventChunks), which then holds every chunk the commit
        // exposes. The owner reads the fields plainly. The directories and the arrays below come from the
        // kit, the owner thread's arrays of an earlier lane.
        private final Kit kit;
        private WeakReference<Lane> ref; // this lane in its owner's slot, made once
        Rows[] rows;
        Events[] events;

        // Open stack: rowAt[d] is the open row at depth d < depth (or NO_ROW, CROSS), handles[d] its handle:
        // a recorded span's own, from the slot's pool (issued, linked by Span.link, until the lane retires),
        // or a trace's or nested Trace Block's Trace. A span without a row is a frame: its handle is its
        // depth's in frames (a cut-off nested Trace Block's is its Trace), its row FRAME. A cut-off span or
        // nested Trace Block (agg -1) has NO_ROW in rowAt, so all that opens under it is cut off too, as under
        // an undrawn task without a row; a folded or undrawn task's frame holds the row of the nearest
        // recorded span below, or under a record cut off the row it was submitted from.
        final int[] rowAt;
        final Span[] handles;
        private Span[] frames; // created with the first frame
        private Span issued, issuedTail;
        int depth, rowCount, eventCount, dropped;
        int credit, folded, cutOff; // budget held by this lane; tasks folded and spans cut off for want of it

        // Folded and undrawn tasks and the occurrences only the totals read (Lane#hidden); replaced by a grown
        // copy via AGGS.setRelease, like labels.
        private Aggs aggs;

        // While rowAt[d] is CROSS: the lane and row that spans opened at d + 1 hang from (linked by XPARENT),
        // so they count where the task was submitted. From the kit, created with the lane's first.
        private Lane[] crossLane;
        private int[] crossRow;

        // CPU time at open of the rows at the depths whose bit is set in cpuMask; created on first use.
        long cpuMask;
        long[] cpuAt;

        // The scope: the innermost block open here, or the trace's own root, which the spans at depths >=
        // scopeAt belong to and record by. A block switches it at its depth, and so does a task submitted in
        // another scope: outer[d] and outerAt[d] keep the scope and scopeAt from before the switch at depth
        // d, until the span there closes. Without blocks scopeAt stays -1 and nothing here is touched.
        Trace scope;
        int scopeAt = -1;
        private Trace[] outer;
        private int[] outerAt;

        // Phases of the open span at depth d, valid while bit d of timed is set: opening a span at d clears
        // the bit, and its first phase or done sets the state up (the arrays come with the lane's first).
        // times, at d * 2: MARK the last boundary, the span's start before the first one; START the open
        // phase's start. phaseAt, at d * 2: ROW the open phase's row (NO_PHASE: none open; ROWLESS: one
        // without a row, of a frame or past the row cap), NAME its name.
        static final int NO_PHASE = -1, ROWLESS = -2, MARK = 0, START = 1, ROW = 0, NAME = 1;
        long timed;
        private long[] times;
        private int[] phaseAt;
        private Phase[] rowless;                       // the handle the rowless phases at depth d share
        private Phase issuedPhases, issuedPhasesTail; // phase handles taken from the slot, as issued above

        // Phase labels, referenced by LABEL events. Grown by copy and stored via LABELS.setRelease, so a
        // reader that acquires the commit and then the array sees every label that commit exposes, even
        // in a copy stored after that commit. The owner reads the field plainly.
        private String[] labels;
        int labelCount;

        @SuppressWarnings("unused") // via COMMIT: (rowCount << 32) | eventCount
        private long commit;
        private volatile int state;
        private volatile boolean retireRequested;
        private Lane saved; // slot.current when the lane root opened

        Lane(Context ctx, ThreadSlot slot) {
            this.ctx = ctx;
            this.owner = Thread.currentThread();
            this.slot = slot;
            Kit k = slot == null ? null : slot.takeKit();
            kit = k = k == null ? new Kit() : k;
            rows = k.rows != null ? k.rows : new Rows[CHUNKS];
            rowAt = k.rowAt;
            handles = k.handles;
            events = k.events;
            frames = k.frames;
            times = k.times;
            cpuAt = k.cpuAt;
            phaseAt = k.phaseAt;
            rowless = k.rowless;
            outer = k.outer;
            outerAt = k.outerAt;
            crossLane = k.crossLane;
            crossRow = k.crossRow;
            scope = ctx.root;
        }

        /** Makes {@code s} the scope from depth {@code d} up until the span there closes; held budget goes back. */
        private void enterScope(Trace s, int d) {
            if (outer == null) {
                outer = new Trace[MAX_DEPTH];
                outerAt = new int[MAX_DEPTH];
            }
            refundCredit();
            outer[d] = scope;
            outerAt[d] = scopeAt;
            scope = s;
            scopeAt = d;
        }

        /** Tells the blocks from depth {@code d} up, just ended, where they end on this lane ({@link Trace#closed}). */
        private void closeBlocks(int d) {
            for (int at = scopeAt; at >= d; at = outerAt[at]) {
                Span h = handles[at];
                if (h instanceof Trace && ((Trace) h).up != null && h.row != FRAME) ((Trace) h).closed(rowCount, eventCount, aggregates());
            }
        }

        /** A task of scope {@code sc} begins or is cancelled here: marks this lane on its blocks, for their totals. */
        private void ran(Trace sc) {
            for (Trace s = sc; s.up != null; s = s.up) {
                if (s.lane == this && s.depth < depth && handles[s.depth] == s) continue;
                s.ran(id);
            }
        }

        /** Gives the budget held for the current scope back to it. */
        private void refundCredit() {
            if (credit != 0) {
                scope.refund(credit);
                credit = 0;
            }
        }

        /** Restores the scope from before every switch at depth {@code d} or above; the spans there have ended. */
        private void leaveScopes(int d) {
            while (scopeAt >= d) {
                refundCredit();
                int at = scopeAt;
                scope = outer[at];
                scopeAt = outerAt[at];
                outer[at] = null;
            }
        }

        /** The scope of the open span at depth {@code d}. */
        Trace scopeOf(int d) {
            Trace s = scope;
            for (int at = scopeAt; d < at; at = outerAt[at]) s = outer[at];
            return s;
        }

        /** This lane, weakly, for its owner's slot; made once, so a lane found again costs nothing. Owner only. */
        WeakReference<Lane> ref() {
            WeakReference<Lane> r = ref;
            return r != null ? r : (ref = new WeakReference<>(this));
        }

        /** A lane that was never registered (at the lane cap): its kit goes back to the slot. */
        void giveBack() { if (slot != null) slot.giveKit(kit); }

        boolean retired() { return (state & KIND) == RETIRED; }

        int state() { return state; }

        /** Owner only: IDLE -> ACTIVE in a new epoch; false once retired. */
        private boolean activate() {
            int s = state;
            return (s & KIND) == IDLE && STATE.compareAndSet(this, s, s + EPOCH + ACTIVE);
        }

        /** The submit of task {@code t}: a record against the budget, past it a TASKS aggregate's, at a cap undrawn. */
        void submit(Task t, Name given, String text, int bits) {
            Trace sc = scope;
            Name n = sc.nameOf(given, text);
            int flags = Trace.nameFlags(given, text, n);
            t.name = n;
            int p = rowAt[depth - 1];
            if (p >= 0 && (credit != 0 || (credit = sc.credits()) != 0)) {
                int r = row(n, flags | HANDOFF, p);
                if (r >= 0) {
                    credit--;
                    long now = ctx.now();
                    closed(r, now, 0);
                    publish();
                    t.init(this, r, bits, now, sc);
                    return;
                }
            } else {
                boolean cut = p == NO_ROW && underCut(); // cut off with what it is under: undrawn, and counted
                if (cut) countCut();
                int e = cut ? -1 : entry(n);
                if (e >= 0) {
                    long now = ctx.now();
                    aggs.submit(e, now);
                    folded++;
                    t.init(this, ~e, bits, now, sc);
                    return;
                }
            }
            Lane at = this;
            if (p == CROSS) {
                at = crossLane[depth - 1];
                p = crossRow[depth - 1];
            }
            t.init(at, p < 0 ? NO_ROW : p, bits | Task.UNDRAWN, ctx.now(), sc);
        }

        /**
         * Records task {@code h} on this, the calling thread's lane: a lane root, or inline a child of the
         * innermost open span. The row is linked to the task's record at the submit and carries the queue
         * wait, which ends at {@code now}, read as the begin or cancel won the task. A cancelled task is a
         * closed zero-length row. The task's span ({@link #NOOP} if cancelled or retired), or null at a cap.
         */
        Span task(Task h, boolean run, long now) {
            if (h.undrawn()) return undrawnTask(h, run, now);
            int hr = h.row();
            if (hr < 0) return foldedTask(h, run, now);
            boolean root = depth == 0;
            if (root && !activate()) return NOOP;
            if (h.lane.retired() || h.lane.nameAt(hr) < 0) { // the submitter's lane is retired: the trace was released
                if (root) idle();
                return NOOP;
            }
            Name n = h.name;
            Span s = NOOP;
            int r = -1, d = depth;
            Trace sc = h.scope();
            if (sc.up != null) ran(sc);
            if (eventCount > MAX_EVENTS - 2) {
                dropped++;
            } else if (run) {
                if (sc != scope) enterScope(sc, d); // a task carries the scope it was submitted in
                s = stack(n, TASK);
                r = s == NOOP ? -1 : s.row;
                if (r < 0 && scopeAt >= d) leaveScopes(d);
            } else {
                r = row(n, TASK | CANCELLED | UNRUN, root ? -1 : Math.max(NO_ROW, rowAt[depth - 1]));
            }
            if (r < 0) {
                if (root) idle();
                return null;
            }
            if (run && root && scope.measuresCpu()) sampleCpu(0); // after the start: the read is run time, not queue wait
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
         * The task of a folded handoff, whose TASKS entry is {@code ~h.row()} in the submitter's lane: no
         * row. Begun, a frame whose occurrence ends into this lane's RAN entry of that TASKS entry; cancelled,
         * a zero-length UNRUN occurrence. Begun inline in another scope, its spans hang from the span it was
         * submitted from (CROSS). As {@link #task} returns.
         */
        private Span foldedTask(Task h, boolean run, long now) {
            int d = depth, target = ~h.row();
            if (d == MAX_DEPTH) {
                dropped++;
                return null;
            }
            boolean root = d == 0;
            if (root && !activate()) return NOOP;
            Aggs t = (Aggs) AGGS.getAcquire(h.lane); // read once: the name and the scope come from one table
            int id = t == null ? -1 : t.keys[target * Aggs.KEY + Aggs.NAME];
            Trace sc = id < 0 ? scope : h.lane.scopeIn(t, target);
            if (id >= 0 && sc.up != null) ran(sc);
            int e = id < 0 ? -1 : aggregate(target, h.lane.id, -1, id, run ? Aggs.RAN : Aggs.UNRUN, sc);
            if (e < 0) {
                if (root) idle();
                return id < 0 ? NOOP : null; // released, or past the aggregate cap (counted)
            }
            long wait = Math.max(0, now - h.submit);
            if (run && root && sc.measuresCpu()) sampleCpu(0);
            aggs.submit(e, h.submit);
            if (!run) {
                aggs.add(e, h.submit, 0, wait, -1, CANCELLED | UNRUN, true);
                if (root) idle();
                return NOOP;
            }
            boolean foreign = sc != scope, cut = !root && underCut();
            if (foreign) enterScope(sc, d);
            Span s = openFrame(Name.byId(id), e, wait, now, null);
            s.folded = true;
            int anchor = t.keys[target * Aggs.KEY + Aggs.ANCHOR];
            // inline in another scope, or under a record cut off: under its submit
            if (cut && !foreign && anchor >= 0 && h.lane == this) rowAt[d] = anchor;
            else if ((foreign || cut) && !root && anchor >= 0) cross(d, h.lane, anchor);
            if (root) enterRoot();
            return s;
        }

        /** An undrawn task: no row, an occurrence only the totals read; its spans hang from its submit row. */
        private Span undrawnTask(Task h, boolean run, long now) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return null;
            }
            boolean root = d == 0;
            if (root && !activate()) return NOOP;
            Trace sc = h.scope();
            if (sc.up != null) ran(sc);
            int e = aggregate(-1, -1, -1, h.name.id, run ? Aggs.RAN : Aggs.UNRUN, sc);
            if (e < 0) {
                if (root) idle();
                return null;
            }
            long wait = Math.max(0, now - h.submit);
            if (!run) {
                aggs.add(e, h.submit, 0, wait, -1, CANCELLED | UNRUN, false);
                if (root) idle();
                return NOOP;
            }
            if (root && sc.measuresCpu()) sampleCpu(0);
            boolean foreign = sc != scope, cut = !root && underCut();
            if (foreign) enterScope(sc, d);
            Span s = openFrame(h.name, e, wait, now, null);
            s.hidden = true;
            int r = h.row();
            if (r >= 0 && (root || foreign || cut)) cross(d, h.lane, r);
            else if (r < 0) rowAt[d] = NO_ROW; // nothing to hang from, cut off or past a cap: all it opens is cut off
            if (root) enterRoot();
            return s;
        }

        /** The scope of TASKS entry {@code e} of this lane, from any thread; see {@link #scopeIn}. */
        Trace taskScope(int e) { return scopeIn((Aggs) AGGS.getAcquire(this), e); }

        /**
         * The scope of TASKS entry {@code e} in {@code a}, a table of this lane read by any thread. A reader
         * racing {@link Context#release()} may hold the table after the retired lane gave it to its thread's
         * next lane, of another trace: a scope of that trace is never handed out, the trace's root instead.
         */
        Trace scopeIn(Aggs a, int e) {
            Trace s = a == null ? null : a.scopes[e];
            return s != null && s.ctx == ctx ? s : ctx.root;
        }

        /** The anchor row of TASKS entry {@code e} of this lane, from any thread; -1 for none or once retired. */
        int taskAnchor(int e) {
            Aggs a = (Aggs) AGGS.getAcquire(this);
            return a == null ? -1 : a.keys[e * Aggs.KEY + Aggs.ANCHOR];
        }

        /** Opens the trace's root at 0, the {@link Context}'s first clock read; {@code cpu} read right after, or -1. */
        Span openRoot(Name n, int flags, long cpu) { return openRoot(null, n, flags, cpu); }

        /** {@link #openRoot(Name, int, long)} with {@code t} as the root's handle; null for a plain one. */
        Span openRoot(Trace t, Name n, int flags, long cpu) {
            if (!activate()) return NOOP;
            Span h = stack(n, flags, t);
            if (h == NOOP) {
                idle();
                return NOOP;
            }
            startCpu(0, cpu);
            rows[h.row >>> CHUNK_BITS].start[h.row & MASK] = 0;
            publish();
            enterRoot();
            return h;
        }

        // ---- opening at the top of the stack (owner thread) ----

        /** A span, against the budget; {@code null} is misuse, recorded as {@code ?}. */
        Span openSpan(Name n, int flags) {
            if (n == null) {
                n = scope.unnamed();
                flags |= MISUSE;
            }
            return budgeted(n, flags);
        }

        Span openSpan(String text) {
            Name n = scope.nameOf(text);
            return openSpan(n, Name.overflowed(n, text) ? MISUSE : 0);
        }

        /**
         * A nested Trace Block, a span on top with {@code t} as handle and scope; at the root of a folded
         * task under the submitter's span, under a cut-off span cut off.
         */
        Span nest(Trace t, Name n, int flags) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return null;
            }
            long under = -1;
            if (rowAt[d - 1] == NO_ROW && (d > 1 || (under = submitter()) < 0)) return cut(n, t);
            enterScope(t, d);
            t.opened(eventCount, aggregates());
            Span h = stack(n, flags, t);
            if (h == NOOP) {
                leaveScopes(d);
                return null;
            }
            if (under >= 0) append(h.row, XPARENT, under);
            if (t.measuresCpu()) sampleCpu(d);
            start(h);
            return h;
        }

        /** The span the folded task at this lane's root was submitted from, {@code laneId << 32 | row}; -1 if none. */
        private long submitter() {
            Span h = handles[0];
            if (!foldedRoot(h)) return -1;
            Aggs a = aggs;
            int k = h.agg * Aggs.KEY, from = a.keys[k + Aggs.LANE];
            Lane sub = from < 0 ? null : ctx.lane(from);
            int anchor = sub == null ? -1 : sub.taskAnchor(a.keys[k + Aggs.ANCHOR]);
            return anchor < 0 ? -1 : (long) from << 32 | anchor;
        }

        /** Whether {@code h}, the handle at the root of this lane, is a folded task that ran: a frame in a RAN entry. */
        private boolean foldedRoot(Span h) { return h.row == FRAME && h.agg >= 0 && aggs.keys[h.agg * Aggs.KEY + Aggs.KIND] == Aggs.RAN; }

        /** Closes everything above depth {@code d}, healed, so a span can open on top of {@code d}: misuse. */
        void healAbove(int d) {
            long now = ctx.now();
            boolean healed = unwind(d, now);
            publish();
            if (scopeAt > d) {
                closeBlocks(d + 1);
                leaveScopes(d + 1);
            }
            if (healed) scope.misuse("span opened under a span that is not the innermost");
        }

        /** A child span; under a cut-off span, or in a folded task, which has no row to hang it from, cut off. */
        Span push(Name n, int flags) {
            if (rowAt[depth - 1] == NO_ROW) return cut(n, null);
            Span h = stack(n, flags);
            if (h != NOOP) start(h);
            return h;
        }

        /** A span: a row while the lane holds budget, refilled a block at a time from the scope; past it cut off. */
        Span budgeted(Name n, int flags) {
            if (rowAt[depth - 1] == NO_ROW) return cut(n, null);
            if (credit == 0 && (credit = scope.credits()) == 0) return cut(n, null);
            Span h = push(n, flags);
            if (h != NOOP) credit--;
            return h;
        }

        private void start(Span h) {
            rows[h.row >>> CHUNK_BITS].start[h.row & MASK] = ctx.now(); // read last: the bookkeeping is not timed
            publish();
        }

        /**
         * Opens a span cut off, or with {@code t} not null a nested Trace Block: no row, and NO_ROW for all
         * that opens under it; its start kept in the handle, its duration and phases go to the totals of
         * its scope only ({@link #end}). Counted as cut off; at the depth cap dropped ({@code t}: null).
         */
        Span cut(Name n, Trace t) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return t == null ? NOOP : null;
            }
            countCut();
            if (t != null) enterScope(t, d);
            Span h = openFrame(n, -1, 0, 0, t);
            h.time = ctx.now(); // read last: the bookkeeping is not timed
            return h;
        }

        /** Counts a record cut off in this lane and in every nested Trace Block it opens in. */
        private void countCut() {
            cutOff++;
            for (Trace s = scope; s.up != null; s = s.up) s.cut();
        }

        /**
         * Whether what opens now on top of the stack is under a record cut off: a frame without a row below
         * it is a span or nested Trace Block cut off, or a task without a row to hang its spans from, not the
         * root of a folded task.
         */
        private boolean underCut() {
            for (int a = depth - 1; a >= 0 && rowAt[a] == NO_ROW; a--) if (handles[a].agg < 0 || handles[a].hidden) return true;
            return false;
        }

        /**
         * Pushes frame {@code n} of aggregate {@code agg} (-1: a cut-off span or nested Trace Block, whose
         * handle is {@code t} or, for null, the depth's), started at {@code now} after {@code wait}.
         */
        private Span openFrame(Name n, int agg, long wait, long now, Trace t) {
            int d = depth;
            // NO_ROW: a cut-off span or a folded task's root, no row below
            int p = rowAt[d] = d == 0 || agg < 0 ? NO_ROW : rowAt[d - 1];
            if (p == CROSS) cross(d, crossLane[d - 1], crossRow[d - 1]);
            depth = d + 1;
            timed &= ~(1L << d);
            Span h = t != null ? t : frameHandle(d);
            handles[d] = h;
            h.scope = scope;
            h.row = FRAME;
            h.frame = n;
            h.agg = agg;
            h.folded = h.hidden = false;
            h.flags = 0;
            h.wait = wait;
            h.time = now;
            return h;
        }

        /** Spans opened above depth {@code d} hang from row {@code r} of lane {@code l}, linked; see {@link #CROSS}. */
        private void cross(int d, Lane l, int r) {
            if (crossLane == null) {
                crossLane = new Lane[MAX_DEPTH];
                crossRow = new int[MAX_DEPTH];
            }
            rowAt[d] = CROSS;
            crossLane[d] = l;
            crossRow[d] = r;
        }

        /** The TASKS entry for {@code n}: under the nearest recorded span and the enclosing folded task, if any. */
        private int entry(Name n) {
            int d = depth, a = d - 1;
            while (a >= 0 && handles[a].row == FRAME) a--;
            int p = d - 1;
            while (p > a && handles[p].hidden) p--;
            return aggregate(rowAt[d - 1], 0, p == a ? -1 : handles[p].frame.id, n.id, Aggs.TASKS);
        }

        /** {@link #aggregate(int, int, int, int, int, Trace)} in the lane's scope. */
        private int aggregate(int anchor, int lane, int parent, int name, int kind) {
            return aggregate(anchor, lane, parent, name, kind, scope);
        }

        /**
         * The entry of an aggregate key in scope {@code sc}, created if new. A block's entries take at most
         * {@link Aggs#SCOPED} of the table; past that its occurrence goes to the entry of the key in the
         * nearest enclosing scope that has one, ultimately the trace's own (unattributed). -1 past {@link
         * Aggs#MAX} entries (a drop).
         */
        private int aggregate(int anchor, int lane, int parent, int name, int kind, Trace sc) {
            Aggs a = aggs();
            int e = a.find(anchor, lane, parent, name, kind, sc);
            if (e >= 0) return e;
            if (a.size() < (sc.up == null ? Aggs.MAX : Aggs.SCOPED)) return create(anchor, lane, parent, name, kind, sc);
            for (Trace s = sc.up; s != null; s = s.up) {
                if ((e = a.find(anchor, lane, parent, name, kind, s)) < 0 && s.up == null && a.size() < Aggs.MAX) {
                    e = create(anchor, lane, parent, name, kind, s);
                }
                if (e >= 0) {
                    ctx.unattributed();
                    return e;
                }
            }
            dropped++;
            return -1;
        }

        /** The lane's aggregates, from the kit or new with the first entry. */
        private Aggs aggs() {
            Aggs a = aggs;
            if (a == null) {
                a = kit.aggs;
                if (a == null) a = new Aggs(8);
                else a.reset();
                kit.aggs = null;
                AGGS.setRelease(this, a);
            }
            return a;
        }

        /**
         * A timed occurrence of name {@code id} for the totals only (a span or nested Trace Block cut off, a
         * phase of a frame, {@link Span#add}): to the HIDDEN entry of scope {@code sc}, which only this lane
         * writes and which costs nothing once it exists; where the scope has no room for one ({@link
         * Aggs#SCOPED}, {@link Aggs#MAX}), to the lane-less totals of {@code sc} and every scope enclosing it.
         */
        void hidden(Trace sc, int id, long nanos) {
            Aggs a = aggs();
            int e = a.find(-1, 0, -1, id, Aggs.HIDDEN, sc);
            if (e < 0 && a.size() < (sc.up == null ? Aggs.MAX : Aggs.SCOPED)) e = create(-1, 0, -1, id, Aggs.HIDDEN, sc);
            if (e >= 0) aggs.add(e, 0, nanos, 0, -1, 0, false);
            else sc.addTotal(id, false, nanos);
        }

        /** A new entry, the table grown first if it is full. */
        private int create(int anchor, int lane, int parent, int name, int kind, Trace sc) {
            Aggs a = aggs;
            if (a.full()) AGGS.setRelease(this, a = a.grow());
            return a.create(anchor, lane, parent, name, kind, sc);
        }

        int aggregates() {
            Aggs a = aggs;
            return a == null ? 0 : a.size();
        }

        /** Tests: the aggregates, or null before the first. */
        Aggs table() { return aggs; }

        /** Elapsed time of frame handle {@code h}: its start in {@code time}, once ended its duration in wait. */
        long frameElapsed(Span h) {
            if (ctx.released || retired()) return 0;
            return open(h) ? Math.max(0, ctx.now() - h.time) : h.wait;
        }

        /** Start of frame handle {@code h} while it is open; 0 once it ended. Best effort off the owner. */
        long frameStart(Span h) {
            if (ctx.released || retired()) return 0;
            return open(h) ? h.time : 0;
        }

        private boolean open(Span h) {
            int d = h.depth;
            return d < depth && handles[d] == h;
        }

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
        private Span stack(Name n, int flags) { return stack(n, flags, null); }

        /** {@link #stack(Name, int)} with {@code t} as the handle; null for the depth's own. */
        private Span stack(Name n, int flags, Trace t) {
            int d = depth;
            if (d == MAX_DEPTH) {
                dropped++;
                return NOOP;
            }
            int p = d == 0 ? NO_ROW : rowAt[d - 1];
            int r = row(n, flags, Math.max(NO_ROW, p));
            if (r < 0) return NOOP;
            if (p == CROSS) append(r, XPARENT, (long) crossLane[d - 1].id << 32 | crossRow[d - 1]); // under where its task was submitted
            DUR.setOpaque(rows[r >>> CHUNK_BITS].dur, r & MASK, OPEN);
            rowAt[d] = r;
            depth = d + 1;
            timed &= ~(1L << d);
            Span h = t != null ? t : issue(d);
            handles[d] = h;
            h.row = r;
            return h;
        }

        /** A handle of its own for a recorded span at depth {@code d}: pooled, or new (always in strict mode). */
        private Span issue(int d) {
            if (scope.strict) return new Span(this, ctx, d);
            Span h = slot.take();
            if (h == null) h = new Span(this, ctx, d);
            else h.bind(this, d);
            if (issued == null) issuedTail = h;
            h.link = issued;
            issued = h;
            return h;
        }

        /** The handle the frames at depth {@code d} share: cut-off spans, folded and undrawn tasks; in strict mode one of its own. */
        private Span frameHandle(int d) {
            if (scope.strict) return new Span(this, ctx, d);
            Span[] f = frames;
            if (f == null) frames = f = new Span[MAX_DEPTH];
            Span h = f[d];
            if (h == null) f[d] = h = issue(d);
            return h;
        }

        /** Writes name, parent and flags of a new row; at the row cap counts a drop and returns -1. */
        private int row(Name n, int flags, int parent) {
            int r = rowCount;
            if (r == MAX_ROWS) {
                dropped++;
                return -1;
            }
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

        /** Closes the row at depth {@code d}, healing everything above it first. */
        void close(int d) {
            long now = ctx.now();
            boolean healed = unwind(d, now);
            end(d, now, false);
            depth = d;
            publish();
            Span h = handles[d];
            Throwable thrown = null; // strict mode: the printer's, thrown once the span has closed
            if (h instanceof Trace && ((Trace) h).printer != null) { // before exitRoot, which may return the rows to the pool
                Throwable t = print(((Trace) h).printer, (Trace) h);
                if (t != null && ((Trace) h).strict) thrown = t;
            }
            Trace sc = scope;
            if (scopeAt >= d) {
                sc = scopeOf(d);
                closeBlocks(d);
                leaveScopes(d);
            }
            if (d == 0) exitRoot();
            if (thrown != null) throw Context.printerThrew(thrown);
            if (healed) sc.misuse("span closed while a child span was open");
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
            Span h = handles[k];
            if ((timed >>> k & 1) != 0 && phaseAt[k << 1 | ROW] != NO_PHASE) endPhase(k, now, 0);
            if (h.row == FRAME) {
                long start = h.time, dur = Math.max(0, now - start), cpu = cpuSince(k);
                if (h.agg >= 0) aggs.add(h.agg, start - h.wait, dur, h.wait, cpu, h.flags, h.folded);
                else hidden(h.scope, h.frame.id, dur); // cut off: the totals only
                h.wait = dur; // the queue wait is spent: from now on the duration
                return heal;
            }
            int r = h.row;
            Rows c = rows[r >>> CHUNK_BITS];
            int i = r & MASK;
            if (heal) c.flags[i] |= HEALED;
            long cpu = cpuSince(k);
            if (cpu >= 0) append(r, CPU, cpu);
            long dur = now - c.start[i];
            DUR.setOpaque(c.dur, i, dur < 0 ? 0L : dur);
            return heal;
        }

        /** Passes the {@code Runtime} text of {@code trace}, a trace or nested Trace Block here, to {@code out}; what it threw (misuse). */
        Throwable print(Consumer<String> out, Trace trace) {
            try {
                out.accept(trace.tops().runtime(-1));
                return null;
            } catch (Throwable t) {
                ctx.misuses.incrementAndGet();
                return t;
            }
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
            times[d << 1 | MARK] = startAt(d);
            phaseAt[d << 1 | ROW] = NO_PHASE;
            timed |= 1L << d;
        }

        /** The start of the open span at depth {@code d}: its row's, or a frame's, kept in its handle while open. */
        private long startAt(int d) {
            Span h = handles[d];
            return h.row == FRAME ? h.time : rows[h.row >>> CHUNK_BITS].start[h.row & MASK];
        }

        /** Starts phase {@code n} of the span at depth {@code d} now, ending the open one at the same instant. */
        Phase phase(int d, Name n, int flags) {
            timing(d);
            long at = ctx.now();
            if (phaseAt[d << 1 | ROW] != NO_PHASE) endPhase(d, at, 0);
            Phase p = startPhase(d, n, flags, at);
            publish();
            return p;
        }

        private Phase startPhase(int d, Name n, int flags, long at) {
            times[d << 1 | MARK] = at;
            phaseAt[d << 1 | NAME] = n.id;
            times[d << 1 | START] = at;
            Span h = handles[d];
            int r = h.row == FRAME ? -1 : row(n, flags | PHASE, h.row);
            if (r < 0) {
                phaseAt[d << 1 | ROW] = ROWLESS;
                return rowless(d);
            }
            Rows c = rows[r >>> CHUNK_BITS];
            c.start[r & MASK] = at;
            DUR.setOpaque(c.dur, r & MASK, OPEN);
            phaseAt[d << 1 | ROW] = r;
            return issuePhase(d, r);
        }

        /** Ends the open phase at depth {@code d} at {@code at}; a frame's phase counts in the totals of its scope only. */
        private void endPhase(int d, long at, int flags) {
            int r = phaseAt[d << 1 | ROW];
            long dur = Math.max(0, at - times[d << 1 | START]);
            phaseAt[d << 1 | ROW] = NO_PHASE;
            times[d << 1 | MARK] = at;
            if (r >= 0) {
                Rows c = rows[r >>> CHUNK_BITS];
                c.flags[r & MASK] |= flags;
                DUR.setOpaque(c.dur, r & MASK, dur);
            } else if (handles[d].row == FRAME) {
                hidden(scopeOf(d), phaseAt[d << 1 | NAME], dur);
            }
        }

        /**
         * {@link Span#add} of name {@code id} in nested Trace Block {@code sc}, on the calling thread: {@link
         * #hidden} while the thread's lane records inside the nested Trace Block, else to the lane-less totals
         * of it and of every scope enclosing it.
         */
        static void add(Context ctx, Trace sc, int id, long nanos) {
            Lane l = SLOT.get().current;
            if (l != null && l.ctx == ctx && Trace.within(l.scope, sc)) l.hidden(sc, id, nanos);
            else sc.addTotal(id, false, nanos);
        }

        /** {@link Span#done(Name)} of the span at depth {@code d}; {@code n} null for none named. */
        void done(int d, Name n, int flags) {
            if (n == null && (timed >>> d & 1) == 0) return; // nothing open, nothing to name
            timing(d);
            long now = ctx.now();
            if (phaseAt[d << 1 | ROW] != NO_PHASE) {
                boolean mismatch = n != null && (flags & MISUSE) == 0 && n.id != phaseAt[d << 1 | NAME];
                if (mismatch) {
                    Trace sc = scopeOf(d);
                    sc.misuse(sc.misuseThrows() ? "done(" + n + ") while phase " + Name.byId(phaseAt[d << 1 | NAME]) + " is open" : null);
                }
                endPhase(d, now, mismatch ? MISUSE : 0);
            } else if (n != null) {
                long from = times[d << 1 | MARK], dur = Math.max(0, now - from);
                times[d << 1 | MARK] = now;
                Span h = handles[d];
                int r = h.row == FRAME ? -1 : row(n, flags | PHASE | RETRO, h.row);
                if (r >= 0) closed(r, from, dur);
                else if (h.row == FRAME) hidden(scopeOf(d), n.id, dur);
            }
            publish();
        }

        /** A handle of its own for phase row {@code r} of the span at depth {@code d}: pooled, or new in strict mode. */
        private Phase issuePhase(int d, int r) {
            boolean strict = scopeOf(d).strict;
            Phase p = strict ? null : slot.takePhase();
            if (p == null) p = new Phase();
            p.bind(this, handles[d], d, r);
            if (!strict) track(p);
            return p;
        }

        /** Lists pooled phase handle {@code p} as issued, to go back to the slot as the lane retires. */
        private void track(Phase p) {
            if (issuedPhases == null) issuedPhasesTail = p;
            p.link = issuedPhases;
            issuedPhases = p;
        }

        /** The handle the rowless phases at depth {@code d} share; in strict mode one of its own. */
        private Phase rowless(int d) {
            if (scopeOf(d).strict) {
                Phase p = new Phase();
                p.bind(this, handles[d], d, FRAME);
                return p;
            }
            Phase[] f = rowless;
            if (f == null) rowless = f = new Phase[MAX_DEPTH];
            Phase p = f[d];
            if (p == null) {
                if ((p = slot.takePhase()) == null) p = new Phase();
                track(p);
                f[d] = p;
            }
            p.bind(this, handles[d], d, FRAME);
            return p;
        }

        /** Duration {@code dur} of a row that started at {@code start}, or while it is {@link #OPEN} its age at {@code now}. */
        static long duration(long dur, long start, long now) { return dur != OPEN ? dur : Math.max(0, now - start); }

        /** What row {@code i} of chunk {@code c} adds to the totals of {@code id}: its duration, or {@link #OPEN}. */
        static long counted(Rows c, int i, int id) {
            return c.name[i] != id || (c.flags[i] & (HANDOFF | UNRUN)) != 0 ? OPEN : (long) DUR.getOpaque(c.dur, i);
        }

        /** The name id of row {@code r} in directory {@code rows}, read after a commit that exposes the row. */
        static int nameOf(Rows[] rows, int r) { return rows[r >>> CHUNK_BITS].name[r & MASK]; }

        /** The name id of row {@code r} from any thread: -1 past the commit, or once the lane is retired and its chunks are gone. */
        int nameAt(int r) {
            long commit = committed();
            Rows c = r < (int) (commit >>> 32) ? rowChunks()[r >>> CHUNK_BITS] : null;
            return c == null ? -1 : c.name[r & MASK];
        }

        /** Labels phase row {@code r}, also after the lane went idle; false once the lane is retired. */
        boolean label(int r, String text) {
            if (!enter()) return false;
            rows[r >>> CHUNK_BITS].flags[r & MASK] |= LABELED;
            if (eventCount < MAX_EVENTS) {
                String[] t = labels;
                if (t == null) LABELS.setRelease(this, t = new String[8]);
                else if (labelCount == t.length) LABELS.setRelease(this, t = Arrays.copyOf(t, 2 * labelCount));
                t[labelCount] = text;
                append(r, LABEL, labelCount++);
            } else {
                dropped++;
            }
            publish();
            leave();
            return true;
        }

        /** Links this lane, its root just opened, into the slot's chain of open lane roots as the current one. */
        private void enterRoot() {
            saved = slot.current;
            slot.current = this;
        }

        /** Unlinks this lane from the slot's chain of open lane roots, which may close in any order. */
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
            idle();
        }

        /** Flags row {@code r}, also after the lane went idle; false once the lane is retired. */
        boolean flag(int r, int bits) {
            if (!enter()) return false;
            rows[r >>> CHUNK_BITS].flags[r & MASK] |= bits;
            publish();
            leave();
            return true;
        }

        /** Attaches an event to row {@code r}, also after the lane went idle; false once the lane is retired. */
        boolean event(int r, int key, long value) {
            if (!enter()) return false;
            append(r, key, value);
            publish();
            leave();
            return true;
        }

        /** Writes an event without publishing it; at the event cap counts a drop. */
        private void append(int r, int key, long value) {
            int e = eventCount;
            if (e == MAX_EVENTS) {
                dropped++;
                return;
            }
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

        // The owner stores IDLE then reads retireRequested; release() stores retireRequested then CASes
        // IDLE->RETIRED. Both accesses are volatile, so at least one side sees the other and retires.
        // Unspent budget goes back to the trace first, so no idle lane strands credits.
        private void idle() {
            refundCredit();
            state = state & ~KIND;
            if (retireRequested) retire();
        }

        void requestRetire() {
            retireRequested = true;
            retire();
        }

        /**
         * IDLE -> RETIRED, once, by whichever of the owner and release() gets there; then the chunks go back
         * to the pool. A table entry is cleared before its chunk is given away, and a reader that still
         * picked one up discards what it read, because it finds the trace released (see Snapshot). The
         * span and phase handles go back to the owner's slot, each detached first (see Span#detach), so a
         * use of one is stale from now until the owner issues it again. Last the lane's arrays go back to
         * the slot as its kit, for the owner's next lane; a reader of this lane may then see them in use
         * there, which it discards in the same way.
         */
        private void retire() {
            int s = state;
            if ((s & KIND) != IDLE || !STATE.compareAndSet(this, s, s | RETIRED)) return;
            Arrays.fill(handles, null);
            if (frames != null) Arrays.fill(frames, null);
            if (rowless != null) Arrays.fill(rowless, null);
            Span h = issued;
            if (h != null) {
                for (Span x = h; x != null; x = x.link) x.detach();
                slot.give(h, issuedTail);
                issued = issuedTail = null;
            }
            Phase p = issuedPhases;
            if (p != null) {
                for (Phase x = p; x != null; x = x.link) x.detach();
                slot.givePhases(p, issuedPhasesTail);
                issuedPhases = issuedPhasesTail = null;
            }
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
            Aggs a = aggs;
            aggs = null;
            if (crossLane != null) Arrays.fill(crossLane, null);
            labels = null;
            if (slot == null) return;
            Kit k = kit;
            k.rows = rs.length <= Kit.KEEP_CHUNKS ? rs : null;
            k.events = t == null || t.length <= Kit.KEEP_CHUNKS ? t : null;
            k.frames = frames;
            k.rowless = rowless;
            k.times = times;
            k.cpuAt = cpuAt;
            k.phaseAt = phaseAt;
            k.outer = outer;
            k.outerAt = outerAt;
            k.crossLane = crossLane;
            k.crossRow = crossRow;
            if (a != null && a.keys.length <= Kit.KEEP_AGGS * Aggs.KEY) {
                Arrays.fill(a.scopes, null); // a pooled table reaches no trace
                k.aggs = a;
            }
            slot.giveKit(k);
        }

        private void publish() { COMMIT.setRelease(this, (long) rowCount << 32 | eventCount); }

        long committed() { return (long) COMMIT.getAcquire(this); }

        /** The row directory for a reader on any thread, read after {@link #committed()}: it holds every chunk that commit exposes. */
        Rows[] rowChunks() { return (Rows[]) ROWS.getAcquire(this); }

        /** The event directory, as {@link #rowChunks()}; null before the lane's first event. */
        Events[] eventChunks() { return (Events[]) EVENTS.getAcquire(this); }

        /** Duration of row {@code r}, or its age while open; 0 once released. Safe from any thread. */
        long elapsed(int r) {
            Rows k = chunkIn(r);
            if (k == null) return 0;
            int i = r & MASK;
            long dur = (long) DUR.getOpaque(k.dur, i), start = k.start[i];
            VarHandle.acquireFence();
            if (ctx.released) return 0; // the chunk may have been recycled while it was read
            return dur != OPEN ? dur : Math.max(0, ctx.now() - start);
        }

        /** Name id of row {@code r}, or -1 once released or past the commit. Safe from any thread. */
        int nameIn(int r) {
            Rows k = chunkIn(r);
            if (k == null) return -1;
            int id = k.name[r & MASK];
            VarHandle.acquireFence();
            return ctx.released ? -1 : id;
        }

        /** Start of row {@code r} from the trace's start, or 0 once released or past the commit. Safe from any thread. */
        long startIn(int r) {
            Rows k = chunkIn(r);
            if (k == null) return 0;
            long start = k.start[r & MASK];
            VarHandle.acquireFence();
            return ctx.released ? 0 : start;
        }

        /** The chunk of row {@code r} for any thread, or null once released; the caller checks again after. */
        private Rows chunkIn(int r) {
            if (ctx.released || retired()) return null;
            long c = committed();
            if (r < 0 || r >= (int) (c >>> 32)) return null;
            return rowChunks()[r >>> CHUNK_BITS];
        }

        /**
         * The labelled phases of row {@code root} and its wall time, read in place with one {@code now}; any
         * thread. A span's phase rows are in start order; their labels are events from {@code fromEvent} on.
         */
        Tops tops(int root, int fromEvent) {
            if (ctx.released || retired()) return Tops.EMPTY;
            try {
                long c = committed();
                int n = (int) (c >>> 32), nEvents = (int) c;
                Rows[] rs = rowChunks();
                Events[] es = eventChunks();
                long now = ctx.now(), base = 0; // the root's start: 0 for a trace's, a nested trace's own
                Tops t = new Tops();
                for (int r = root; r < n; r++) {
                    Rows k = rs[r >>> CHUNK_BITS];
                    int i = r & MASK;
                    if (r != root && (k.parent[i] != root || (k.flags[i] & LABELED) == 0)) continue;
                    long d = (long) DUR.getOpaque(k.dur, i), s = k.start[i];
                    d = duration(d, s, now);
                    if (r == root) {
                        t.total = d;
                        base = s;
                    } else {
                        t.add(r, k.name[i], null, s - base, d);
                    }
                }
                String[] text = t.n == 0 ? null : (String[]) LABELS.getAcquire(this);
                for (int e = fromEvent; text != null && e < nEvents; e++) {
                    Events k = es[e >>> CHUNK_BITS];
                    int i = e & MASK;
                    if ((k.key[i] & KIND_MASK) == LABEL) t.label(k.row[i], text[(int) k.value[i]]);
                }
                VarHandle.acquireFence();
                return ctx.released ? Tops.EMPTY : t;
            } catch (RuntimeException e) { // a chunk recycled under a read racing release()
                VarHandle.acquireFence();
                if (ctx.released) return Tops.EMPTY;
                throw e;
            }
        }
    }

    /**
     * The aggregates of one lane, keyed by (anchor row, lane, parent, name, kind) where the parent is -1 for
     * the anchor itself or the name of an enclosing folded task, and the lane 0 but for RAN and UNRUN.
     * {@code HIDDEN} holds what only the totals read ({@link Lane#hidden}): spans and nested Trace Blocks
     * cut off, phases of frames and adds in nested Trace Blocks (anchor -1, parent -1). A handoff past the
     * budget is a {@code TASKS} entry where it was submitted, which counts the submits; its tasks are
     * occurrences in the lane that runs ({@code RAN}) or cancels ({@code UNRUN}) them, in an entry keyed by
     * the {@code TASKS} entry instead: ANCHOR is its index, LANE its lane. So every entry has one writer, the
     * owner, and a render merges the occurrences into their {@code TASKS} entry. The owner appends entries
     * and updates them in place; a reader takes the size with acquire and reads the entries below it, exact
     * once the lane is idle and best effort while it records. Each entry also belongs to a scope ({@link
     * Lane#scope}): entries of one key in two scopes stay apart, so a nested Trace Block's totals read its own.
     */
    static final class Aggs {
        // MAX entries in all; the entries of blocks (scopes other than the trace's root) take at most SCOPED,
        // so the trace's own entries, where a block's occurrences go past it, always have room.
        static final int MAX = 4096, SCOPED = MAX / 4 * 3, KEY = 5, ANCHOR = 0, LANE = 1, PARENT = 2, NAME = 3, KIND = 4;
        static final int TASKS = 1, RAN = 2, UNRUN = 3, HIDDEN = 4;
        // Over the ended occurrences; a handoff's starts at its submit and ends at submit + wait + duration.
        static final int CELLS = 15, COUNT = 0, SUM = 1, MIN = 2, MAX_DUR = 3, FIRST = 4, LAST = 5, MAX_AT = 6, CPU = 7,
                FOLDED = 8,     // occurrences folded for want of budget; the rest were in a folded task
                WAIT_SUM = 9, WAIT_MAX = 10,
                FLAGS = 11,     // the flags every occurrence has
                SUBMITS = 12, SUBMIT_SUM = 13, SUBMIT_FIRST = 14; // handoffs submitted (TASKS), begun (RAN) or cancelled (UNRUN)
        private static final VarHandle SIZE = Handles.field(Aggs.class, "size", int.class);

        final int[] keys;
        final long[] cells;
        final Trace[] scopes;      // the scope of each entry
        private final int[] index; // entry + 1 by key hash, 0 free; owner only, at most half full
        @SuppressWarnings("unused") private int size; // via SIZE

        Aggs(int capacity) {
            keys = new int[capacity * KEY];
            cells = new long[capacity * CELLS];
            scopes = new Trace[capacity];
            index = new int[capacity * 2];
        }

        /** Whether entry {@code e} counts towards the totals of {@code id}: an ended occurrence of it, not TASKS. */
        static boolean counts(int[] keys, long[] cells, int e, int id) {
            int k = e * KEY;
            return keys[k + NAME] == id && cells[e * CELLS + COUNT] != 0 && keys[k + KIND] != TASKS;
        }

        /** Entries published so far; any thread. */
        int size() { return (int) SIZE.getAcquire(this); }

        /** Owner of a new lane: empties a pooled table for reuse. */
        void reset() {
            SIZE.setRelease(this, 0);
            Arrays.fill(index, 0);
        }

        boolean full() { return size == keys.length / KEY; }

        int find(int anchor, int lane, int parent, int name, int kind, Trace scope) {
            int mask = index.length - 1;
            for (int i = hash(anchor, lane, parent, name, kind, scope) & mask; ; i = (i + 1) & mask) {
                int e = index[i] - 1, k = e * KEY;
                if (e < 0) return -1;
                if (keys[k] == anchor && keys[k + LANE] == lane && keys[k + PARENT] == parent && keys[k + NAME] == name
                        && keys[k + KIND] == kind && scopes[e] == scope) return e;
            }
        }

        int create(int anchor, int lane, int parent, int name, int kind, Trace scope) {
            int e = size, k = e * KEY;
            keys[k] = anchor;
            keys[k + LANE] = lane;
            keys[k + PARENT] = parent;
            keys[k + NAME] = name;
            keys[k + KIND] = kind;
            scopes[e] = scope;
            int b = e * CELLS;
            Arrays.fill(cells, b, b + CELLS, 0L);
            cells[b + MIN] = cells[b + FIRST] = cells[b + SUBMIT_FIRST] = Long.MAX_VALUE;
            cells[b + MAX_DUR] = cells[b + LAST] = Long.MIN_VALUE;
            cells[b + CPU] = -1;
            index(e);
            SIZE.setRelease(this, e + 1);
            return e;
        }

        private void index(int e) {
            int k = e * KEY, mask = index.length - 1;
            int i = hash(keys[k], keys[k + LANE], keys[k + PARENT], keys[k + NAME], keys[k + KIND], scopes[e]) & mask;
            while (index[i] != 0) i = (i + 1) & mask;
            index[i] = e + 1;
        }

        /** A copy with twice the room; the owner publishes it in place of this one. */
        Aggs grow() {
            Aggs a = new Aggs(2 * keys.length / KEY);
            System.arraycopy(keys, 0, a.keys, 0, keys.length);
            System.arraycopy(cells, 0, a.cells, 0, cells.length);
            System.arraycopy(scopes, 0, a.scopes, 0, scopes.length);
            for (int e = 0; e < size; e++) a.index(e);
            a.size = size;
            return a;
        }

        /** One occurrence: from {@code start} (a handoff's submit), it waited {@code wait} and ran {@code dur}. */
        void add(int e, long start, long dur, long wait, long cpu, int flags, boolean folded) {
            long[] c = cells;
            int b = e * CELLS;
            c[b + FLAGS] = c[b + COUNT] == 0 ? flags : c[b + FLAGS] & flags;
            c[b + SUM] += dur;
            if (dur < c[b + MIN]) c[b + MIN] = dur;
            if (dur > c[b + MAX_DUR]) {
                c[b + MAX_DUR] = dur;
                c[b + MAX_AT] = start;
            }
            if (start < c[b + FIRST]) c[b + FIRST] = start;
            if (start + wait + dur > c[b + LAST]) c[b + LAST] = start + wait + dur;
            if (cpu >= 0) c[b + CPU] = c[b + CPU] < 0 ? cpu : c[b + CPU] + cpu;
            if (folded) c[b + FOLDED]++;
            c[b + WAIT_SUM] += wait;
            if (wait > c[b + WAIT_MAX]) c[b + WAIT_MAX] = wait;
            c[b + COUNT]++;
        }

        /** A handoff submitted (TASKS), begun (RAN) or cancelled (UNRUN) at {@code submit}. */
        void submit(int e, long submit) {
            long[] c = cells;
            int b = e * CELLS;
            c[b + SUBMITS]++;
            c[b + SUBMIT_SUM] += submit;
            if (submit < c[b + SUBMIT_FIRST]) c[b + SUBMIT_FIRST] = submit;
        }

        /** Adds the occurrences of the entry at {@code a} in {@code q} to the one at {@code b} in {@code c}. */
        static void combine(long[] c, int b, long[] q, int a) {
            if (q[a + COUNT] == 0) return;
            c[b + FLAGS] = c[b + COUNT] == 0 ? q[a + FLAGS] : c[b + FLAGS] & q[a + FLAGS];
            c[b + COUNT] += q[a + COUNT];
            c[b + SUM] += q[a + SUM];
            c[b + MIN] = Math.min(c[b + MIN], q[a + MIN]);
            if (q[a + MAX_DUR] > c[b + MAX_DUR] || q[a + MAX_DUR] == c[b + MAX_DUR] && q[a + MAX_AT] < c[b + MAX_AT]) {
                c[b + MAX_DUR] = q[a + MAX_DUR];
                c[b + MAX_AT] = q[a + MAX_AT];
            }
            c[b + FIRST] = Math.min(c[b + FIRST], q[a + FIRST]);
            c[b + LAST] = Math.max(c[b + LAST], q[a + LAST]);
            if (q[a + CPU] >= 0) c[b + CPU] = c[b + CPU] < 0 ? q[a + CPU] : c[b + CPU] + q[a + CPU];
            c[b + FOLDED] += q[a + FOLDED];
            c[b + WAIT_SUM] += q[a + WAIT_SUM];
            c[b + WAIT_MAX] = Math.max(c[b + WAIT_MAX], q[a + WAIT_MAX]);
        }

        /** The hash of a key with its scope, so the entries of one name in many blocks do not share a probe chain. */
        private static int hash(int anchor, int lane, int parent, int name, int kind, Trace scope) {
            int h = ((((anchor * 31 + lane) * 31 + parent) * 31 + name) * 31 + kind) * 31 + scopeKey(scope);
            h *= 0x9E3779B9;
            return h ^ (h >>> 16);
        }

        /** A stable number for a scope: the row of its span, unique in its lane and set before it is a scope. */
        static int scopeKey(Trace s) { return s.row; }

        /** Tests: the index slots a find of the key probes, the one that answers included. */
        int probes(int anchor, int lane, int parent, int name, int kind, Trace scope) {
            int mask = index.length - 1, n = 1;
            for (int i = hash(anchor, lane, parent, name, kind, scope) & mask; ; i = (i + 1) & mask, n++) {
                int e = index[i] - 1, k = e * KEY;
                if (e < 0 || keys[k] == anchor && keys[k + LANE] == lane && keys[k + PARENT] == parent
                        && keys[k + NAME] == name && keys[k + KIND] == kind && scopes[e] == scope) return n;
            }
        }
    }

    /**
     * A copy of one lane's committed rows, events and aggregates, taken by a {@link Snapshot}. The lane's
     * state is read before and after the copy: the owner writes only while ACTIVE and moves to a new
     * epoch whenever it leaves IDLE, so a lane found in the same IDLE state both times was copied
     * complete, final durations and flags included. Otherwise the copy is best effort and its spans are
     * marked {@link SpanView#live}.
     */
    static final class Shape {
        final int lane, rows, aggs;
        final String thread;
        boolean live;
        final long[] start, dur;
        final int[] name, parent;
        final short[] flags;
        final int[] from, attrKey;  // attributes of row r: [from[r], from[r + 1]), in append order
        final long[] attrValue;
        String[] label;             // phase labels by row; null in a lane without
        long[] link, wait;          // XPARENT and QWAIT by row; null in a lane without tasks
        long[] cpu;                 // CPU by row, -1 where not measured; null in a lane without
        static final int NONE = -1, MIXED = -2;
        final int[] aggKey;         // Aggs.KEY ints per aggregate entry of the lane
        final long[] aggCell;       // Aggs.CELLS longs per entry; a TASKS entry's with its occurrences merged
        int[] aggThread;            // by TASKS entry: the lane that ran its occurrences, NONE or MIXED; null if none ran
        int[] bodyLane, bodyRow;    // by handoff row: the task row linked to it, or -1
        boolean[] hidden;           // not in its parent's child list: a task drawn at its handoff, or a lost handoff
        boolean[] aggIn;            // of a block's snapshot: the aggregate entries in the block's scope or one nested in it
        // Child lists over the nodes: rows, a virtual parent of the lane roots, aggregates. Entries are nodes
        // of any lane, numbered across the snapshot from each lane's base (Snapshot#nodeOf), -1 for none: a
        // span in an undrawn task begun on another thread is a child of the span the task was submitted from.
        int base;
        int[] first, next;

        /** Null for a lane that is retired or whose trace is released. */
        static Shape of(Lane l) { return of(l, l.state(), null); }

        /** {@link #of(Lane)} for the snapshot of self-contained block {@code block}, null for a whole trace. */
        static Shape of(Lane l, Trace block) { return of(l, l.state(), block); }

        /** The copy given the state read before it; separate so a test can write in between. */
        static Shape of(Lane l, int before) { return of(l, before, null); }

        private static Shape of(Lane l, int before, Trace block) {
            if ((before & Lane.KIND) == Lane.RETIRED || l.ctx.released) return null;
            Shape s = new Shape(l, l.committed(), block);
            VarHandle.acquireFence(); // the copy's reads stay before the second read of the state
            s.live = (before & Lane.KIND) != Lane.IDLE || l.state() != before;
            return s;
        }

        private Shape(Lane l, long commit, Trace block) {
            lane = l.id;
            thread = l.owner.getName();
            rows = (int) (commit >>> 32);
            int nEvents = (int) commit;
            start = new long[rows];
            dur = new long[rows];
            name = new int[rows];
            parent = new int[rows];
            flags = new short[rows];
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
            int[] labelOf = null;
            from = new int[rows + 1];
            for (int e = 0; e < nEvents; e++) {
                Events k = events[e >>> Lane.CHUNK_BITS];
                int i = e & Lane.MASK, kind = k.key[i] & KIND_MASK, r = k.row[i];
                if (kind == ATTR_LONG || kind == ATTR_DOUBLE) {
                    from[r + 1]++;
                } else if (kind == LABEL) {
                    if (labelOf == null) Arrays.fill(labelOf = new int[rows], -1);
                    labelOf[r] = (int) k.value[i];
                } else if (kind == XPARENT) {
                    if (link == null) Arrays.fill(link = new long[rows], -1);
                    link[r] = k.value[i];
                } else if (kind == QWAIT) {
                    if (wait == null) wait = new long[rows];
                    wait[r] = k.value[i];
                } else if (kind == CPU) {
                    if (cpu == null) Arrays.fill(cpu = new long[rows], -1);
                    cpu[r] = k.value[i];
                }
            }
            for (int r = 0; r < rows; r++) from[r + 1] += from[r];
            attrKey = new int[from[rows]];
            attrValue = new long[from[rows]];
            int[] fill = from[rows] == 0 ? null : Arrays.copyOf(from, rows); // a second pass only for attributes
            for (int e = 0; fill != null && e < nEvents; e++) {
                Events k = events[e >>> Lane.CHUNK_BITS];
                int i = e & Lane.MASK, kind = k.key[i] & KIND_MASK;
                if (kind != ATTR_LONG && kind != ATTR_DOUBLE) continue;
                int j = fill[k.row[i]]++;
                attrKey[j] = k.key[i];
                attrValue[j] = k.value[i];
            }
            if (labelOf != null) {
                String[] text = (String[]) Lane.LABELS.getAcquire(l);
                label = new String[rows];
                for (int r = 0; r < rows; r++) if (labelOf[r] >= 0) label[r] = text[labelOf[r]];
            }

            Aggs a = (Aggs) Lane.AGGS.getAcquire(l);
            aggs = a == null ? 0 : a.size(); // all of them, so a RAN or UNRUN entry finds its TASKS entry by index
            aggKey = new int[aggs * Aggs.KEY];
            aggCell = new long[aggs * Aggs.CELLS];
            if (aggs > 0) {
                System.arraycopy(a.keys, 0, aggKey, 0, aggKey.length);
                System.arraycopy(a.cells, 0, aggCell, 0, aggCell.length);
                if (block != null) {
                    aggIn = new boolean[aggs];
                    for (int e = 0; e < aggs; e++) aggIn[e] = Trace.within(a.scopes[e], block);
                }
            }
        }

        /** Whether aggregate {@code e} is a node: a TASKS entry with an occurrence, anchored in the copy. */
        boolean shown(int e) {
            int k = e * Aggs.KEY;
            return aggKey[k + Aggs.KIND] == Aggs.TASKS && aggCell[e * Aggs.CELLS + Aggs.COUNT] > 0 && aggKey[k] < rows;
        }

        /** The lane that ran the occurrences of TASKS entry {@code e}: NONE or MIXED if not one. */
        int threadOf(int e) { return aggThread == null ? NONE : aggThread[e]; }

        /** Takes a handoff submitted at {@code submit} whose task has no record out of TASKS entry {@code t}. */
        void unsubmit(int t, long submit) {
            aggCell[t * Aggs.CELLS + Aggs.SUBMITS]--;
            aggCell[t * Aggs.CELLS + Aggs.SUBMIT_SUM] -= submit;
        }

        /** Adds the occurrences of RAN or UNRUN entry {@code e} of {@code from} to TASKS entry {@code t} of this. */
        void merge(int t, Shape from, int e) {
            int b = t * Aggs.CELLS, a = e * Aggs.CELLS;
            long[] c = aggCell, q = from.aggCell;
            c[b + Aggs.SUBMITS] -= q[a + Aggs.SUBMITS]; // what is left never started
            c[b + Aggs.SUBMIT_SUM] -= q[a + Aggs.SUBMIT_SUM];
            if (q[a + Aggs.COUNT] == 0) return; // begun, still open
            Aggs.combine(c, b, q, a);
            if (from.aggKey[e * Aggs.KEY + Aggs.KIND] != Aggs.RAN) return;
            if (aggThread == null) Arrays.fill(aggThread = new int[aggs], NONE);
            aggThread[t] = aggThread[t] == NONE || aggThread[t] == from.lane ? from.lane : MIXED;
        }

        /** Adds the handoffs of each TASKS entry that never started: no duration, waiting until {@code now}. */
        void settle(long now) {
            for (int t = 0; t < aggs; t++) {
                int b = t * Aggs.CELLS;
                long[] c = aggCell;
                long n = c[b + Aggs.SUBMITS];
                if (aggKey[t * Aggs.KEY + Aggs.KIND] != Aggs.TASKS || n <= 0) continue;
                long first = c[b + Aggs.SUBMIT_FIRST];
                long waits = n * now - c[b + Aggs.SUBMIT_SUM];
                c[b + Aggs.FLAGS] = c[b + Aggs.COUNT] == 0 ? UNRUN | NEVER : c[b + Aggs.FLAGS] & (UNRUN | NEVER);
                c[b + Aggs.COUNT] += n;
                c[b + Aggs.FOLDED] += n;
                c[b + Aggs.MIN] = 0;
                if (c[b + Aggs.MAX_DUR] < 0) {
                    c[b + Aggs.MAX_DUR] = 0;
                    c[b + Aggs.MAX_AT] = first;
                }
                c[b + Aggs.FIRST] = Math.min(c[b + Aggs.FIRST], first);
                c[b + Aggs.LAST] = Math.max(c[b + Aggs.LAST], now);
                c[b + Aggs.WAIT_SUM] += waits;
                c[b + Aggs.WAIT_MAX] = Math.max(c[b + Aggs.WAIT_MAX], Math.min(now - first, waits));
            }
        }

        /** Start of a row (of an inline handoff, its task's), or the first start of an aggregate node. */
        long startOf(int x) {
            if (x >= rows) return aggCell[(x - rows - 1) * Aggs.CELLS + Aggs.FIRST];
            return start[inline(x) ? x + 1 : x];
        }

        /** Whether handoff row {@code r} ran inline: its task began as the next row, under the handoff's parent. */
        boolean inline(int r) {
            return begun(r) && bodyLane[r] == lane && bodyRow[r] == r + 1 && parent[r + 1] == parent[r]
                    && (flags[r + 1] & UNRUN) == 0;
        }

        void hide(int r) {
            if (hidden == null) hidden = new boolean[rows];
            hidden[r] = true;
        }

        void link(int handoffRow, int laneId, int row) {
            if (bodyLane == null) {
                Arrays.fill(bodyLane = new int[rows], -1);
                bodyRow = new int[rows];
            }
            bodyLane[handoffRow] = laneId;
            bodyRow[handoffRow] = row;
        }

        boolean begun(int r) { return r < rows && bodyLane != null && bodyLane[r] >= 0; }

        int nodes() { return rows + 1 + aggs; }

        /** The child lists of this lane's own nodes in start order, numbered from {@code base}. */
        void tree() {
            int top = rows, nodes = nodes();
            int[] last = new int[rows + 1], prev = new int[rows];
            first = new int[nodes];
            next = new int[nodes];
            Arrays.fill(first, -1);
            Arrays.fill(next, -1);
            Arrays.fill(last, -1);
            for (int r = 0; r < rows; r++) {
                if (hidden != null && hidden[r]) continue;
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
            attachAggregates();
            for (int x = 0; x < nodes; x++) {
                if (first[x] >= 0) first[x] += base;
                if (next[x] >= 0) next[x] += base;
            }
        }

        /**
         * Puts each shown aggregate into the child list of its parent: its anchor row, or, nested in another
         * folded span, the first shown aggregate of that name under the same anchor; without an anchor it is a
         * top-level node of the lane.
         */
        private void attachAggregates() {
            boolean nested = false;
            for (int e = 0; e < aggs && !nested; e++) nested = aggKey[e * Aggs.KEY + Aggs.PARENT] >= 0;
            int mask = Integer.highestOneBit(Math.max(1, aggs)) * 4 - 1; // at most half full
            long[] key = nested ? new long[mask + 1] : null;
            int[] firstOf = nested ? new int[mask + 1] : null; // entry + 1, 0 free
            for (int e = 0; e < aggs; e++) {
                if (!shown(e)) continue;
                int k = e * Aggs.KEY, anchor = aggKey[k], outer = aggKey[k + Aggs.PARENT], p = anchor < 0 ? rows : anchor;
                if (outer >= 0) {
                    long want = (long) anchor << 32 | outer & 0xFFFF_FFFFL;
                    for (int i = slot(want, mask); firstOf[i] != 0; i = (i + 1) & mask) {
                        if (key[i] == want) {
                            p = rows + firstOf[i];
                            break;
                        }
                    }
                }
                attach(rows + 1 + e, p);
                if (key == null) continue;
                long own = (long) anchor << 32 | aggKey[k + Aggs.NAME] & 0xFFFF_FFFFL;
                int i = slot(own, mask);
                while (firstOf[i] != 0 && key[i] != own) i = (i + 1) & mask;
                if (firstOf[i] == 0) {
                    key[i] = own;
                    firstOf[i] = e + 1;
                }
            }
        }

        private static int slot(long key, int mask) { return Long.hashCode(key * 0x9E37_79B9_7F4A_7C15L) & mask; }

        private void attach(int x, int p) {
            long s = startOf(x);
            int a = -1;
            for (int c = first[p]; c >= 0 && startOf(c) <= s; c = next[c]) a = c;
            if (a < 0) {
                next[x] = first[p];
                first[p] = x;
            } else {
                next[x] = next[a];
                next[a] = x;
            }
        }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * An immutable copy of a trace stitched into one tree, as {@link Trace#snapshot()} took it; of a block,
     * its subtree, with times from its start. It references no lane, so it stays complete after {@link
     * Trace#release()}, and any thread may read it; its methods read as the trace's do at that instant. A
     * handoff row is drawn as one record with the task linked to it; a handoff without a task, never started.
     */
    public static final class Snapshot {
        static final Snapshot EMPTY = new Snapshot();

        final Shape[] shapes; // by lane id
        private int[] bases;  // by lane id: the number of the lane's first node (Shape#base)
        private final Totals totals;
        private final long now;
        final long wall;
        final int headerBytes;
        private final int dropped, folded;
        // The record rendered as the root: lane 0, row 0 for a trace; a nested trace's row, whose subtree
        // alone is rendered, its start (base) the zero point of every time and its thread the first.
        final int rootLane, rootRow;
        final long base;
        final boolean subtree;
        private final long cutNanos; // of a nested Trace Block cut off, which has no row (rootRow < 0): its wall time
        private volatile boolean[][] rowIn; // of a block's snapshot: by lane id and row, the rows in its subtree; see rowIn()

        private Snapshot() {
            shapes = new Shape[0];
            totals = null;
            now = wall = base = cutNanos = 0;
            dropped = folded = headerBytes = rootLane = rootRow = 0;
            subtree = false;
        }

        /** The trace now, or {@link #EMPTY} once released; a copy racing {@link Trace#release()} is thrown away. */
        static Snapshot of(Context ctx) { return of(ctx, 0, 0, null); }

        /** The subtree of {@code row} in lane {@code lane}, the row of {@code block}; with it null the trace. */
        static Snapshot of(Context ctx, int lane, int row, Trace block) {
            if (ctx.released || ctx.id < 0) return EMPTY;
            boolean subtree = block != null;
            try {
                Snapshot s = new Snapshot(ctx, lane, row, block);
                VarHandle.acquireFence();
                return ctx.released || subtree && (lane >= s.shapes.length || s.shapes[lane] == null) ? EMPTY : s;
            } catch (RuntimeException e) {
                VarHandle.acquireFence();
                if (ctx.released) return EMPTY;
                throw e;
            }
        }

        private Snapshot(Context ctx, int lane, int row, Trace block) {
            Trace own = block != null ? block : ctx.root;
            headerBytes = own.headerBytes;
            Lane[] lanes = ctx.lanesById();
            shapes = new Shape[lanes.length];
            // A block's: its own lane and those where a task of it began or was cancelled, as Reach#of reads them
            int ran = block == null ? -1 : block.lanesRan();
            for (int i = 0; i < lanes.length; i++) {
                if (lanes[i] != null && (i == lane || (ran & 1 << Math.min(i, 31)) != 0)) shapes[i] = Shape.of(lanes[i], block);
            }
            now = ctx.now(); // after the copies: whatever they hold (a submit, a start) came before it
            boolean subtree = this.subtree = block != null;
            rootLane = lane;
            rootRow = row;
            Shape top = lane < shapes.length ? shapes[lane] : null;
            base = subtree && top != null && row >= 0 && row < top.rows ? top.start[row] : 0;
            wall = ctx.wall > 0 ? ctx.wall + base / 1_000_000 : ctx.wall;
            totals = own.frozenTotals();
            cutNanos = subtree && row < 0 ? block.elapsedNanos() : 0;
            // what a lane drops is not known by subtree; what is cut off is, counted per nested Trace Block
            dropped = subtree ? block.cutOff() : ctx.dropped() + ctx.cutOff();
            int lostFolded = 0;
            long[] lost = ctx.lost();
            for (int i = 0; i < lost.length; i += 2) {
                Shape s = shape(lost[i]);
                int r = (int) lost[i];
                if (r < 0) lostFolded++; // counted as dropped, not folded
                if (s == null) continue;
                if (r >= 0 && r < s.rows) s.hide(r);
                else if (r < 0 && ~r < s.aggs) s.unsubmit(~r, lost[i + 1]);
            }
            folded = subtree ? 0 : ctx.folded() - lostFolded; // a subtree counts the folded it shows
            // A task whose handoff row is not visible (a live render racing the submit) is left out.
            for (Shape s : shapes) {
                if (s == null || s.link == null) continue;
                for (int r = 0; r < s.rows; r++) {
                    long x = s.link[r];
                    if (x < 0) continue;
                    s.hide(r);
                    Shape t = shape(x);
                    int h = (int) x;
                    if (t != null && h < t.rows && (t.flags[h] & HANDOFF) != 0) t.link(h, s.lane, r);
                }
            }
            // The tasks of folded handoffs, kept where they ran or were cancelled, join their TASKS entry.
            for (Shape s : shapes) {
                for (int e = 0; s != null && e < s.aggs; e++) {
                    int k = e * Aggs.KEY, target = s.aggKey[k];
                    int kind = s.aggKey[k + Aggs.KIND];
                    if (kind != Aggs.RAN && kind != Aggs.UNRUN || s.aggKey[k + Aggs.LANE] < 0) continue; // undrawn: totals only
                    Shape t = shape((long) s.aggKey[k + Aggs.LANE] << 32);
                    if (t != null && target < t.aggs && t.aggKey[target * Aggs.KEY + Aggs.KIND] == Aggs.TASKS) t.merge(target, s, e);
                }
            }
            bases = new int[shapes.length];
            for (int i = 0, n = 0; i < shapes.length; i++) {
                Shape s = shapes[i];
                bases[i] = n;
                if (s == null) continue;
                s.base = n;
                n += s.nodes();
                s.settle(now);
                s.tree();
            }
            // A span opened in an undrawn task on another thread, or a block opened in a folded task (Lane#nest),
            // joins the children of the span the task was submitted from; left out while that span is not visible.
            for (Shape s : shapes) {
                if (s == null || s.link == null) continue;
                for (int r = 0; r < s.rows; r++) {
                    long x = s.link[r];
                    if (x < 0) continue; // a task's run linked to its handoff row joins it there, not here
                    Shape t = shape(x);
                    int p = (int) x;
                    if (t != null && p < t.rows && (t.flags[p] & (HANDOFF | PHASE)) == 0) adopt(t, p, s.base + r);
                }
            }
        }

        /** Of a block's snapshot, the rows its totals read, by lane id and row; made by the first {@link #total}. */
        private boolean[][] rowIn() {
            boolean[][] in = rowIn;
            if (in != null) return in;
            int[] rows = new int[shapes.length];
            int[][] parent = new int[shapes.length][];
            long[][] link = new long[shapes.length][];
            for (int i = 0; i < shapes.length; i++) {
                Shape s = shapes[i];
                rows[i] = s == null ? 0 : s.rows;
                parent[i] = s == null ? new int[0] : s.parent;
                link[i] = s == null ? null : s.link;
            }
            return rowIn = Context.subtree(rootLane, rootRow, rows, parent, link);
        }

        /** Puts node {@code x} into the child list of row {@code p} of {@code t}, in start order. */
        private void adopt(Shape t, int p, int x) {
            long s = startOf(x);
            int a = -1;
            for (int c = t.first[p]; c >= 0 && startOf(c) <= s; c = nextOf(c)) a = c;
            Shape sx = shapeOf(x);
            if (a < 0) {
                sx.next[x - sx.base] = t.first[p];
                t.first[p] = x;
            } else {
                Shape sa = shapeOf(a);
                sx.next[x - sx.base] = sa.next[a - sa.base];
                sa.next[a - sa.base] = x;
            }
        }

        /** The lane of node {@code x}: the last with a base at or below it (lanes not read have no nodes). */
        private int laneOf(int x) {
            int lo = 0, hi = bases.length - 1;
            while (lo < hi) {
                int mid = (lo + hi + 1) >>> 1;
                if (bases[mid] <= x) lo = mid;
                else hi = mid - 1;
            }
            return lo;
        }

        private Shape shapeOf(int x) { return shapes[laneOf(x)]; }

        private long startOf(int x) {
            Shape s = shapeOf(x);
            return s.startOf(x - s.base);
        }

        private int nextOf(int x) {
            Shape s = shapeOf(x);
            return s.next[x - s.base];
        }

        /** The shape of the lane in a {@code laneId << 32 | row} link; null if not read (registered after the read). */
        private Shape shape(long link) {
            int id = (int) (link >>> 32);
            return id < shapes.length ? shapes[id] : null;
        }

        /**
         * Visits every span in pre-order with a reused, read-only view. The root is the top level, then the
         * summary rows of a lane that have no recorded span to hang from (folded in a folded task). Spans
         * open when the snapshot was taken end at that instant; a handoff is one span on the thread that ran
         * its task. Summary rows ({@link SpanView#aggregate()}) come among their parent's children in start
         * order; those of folded handoffs gather the tasks from every thread.
         */
        public void forEachSpan(SpanVisitor visitor) {
            SpanView v = new SpanView();
            int limit = 0; // a record per node at most, whatever the links say
            for (Shape s : shapes) if (s != null) limit += s.rows + s.aggs;
            int[] lane = new int[16], row = new int[16], id = new int[16]; // the path to the current record
            int n = 0;
            for (Shape top : shapes) {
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
            v.label = null;
            v.attrFrom = v.attrTo = v.subFrom = v.subTo = 0;
            v.shape = v.subShape = s;
            v.live = s.live;
            v.inline = v.mixed = false;
            v.row = r > s.rows ? -1 : r;
            if (r > s.rows) {
                int e = r - s.rows - 1, k = e * Aggs.KEY, b = e * Aggs.CELLS, t = s.threadOf(e), f;
                long[] c = s.aggCell;
                v.name = Name.byId(s.aggKey[k + Aggs.NAME]);
                v.start = c[b + Aggs.FIRST];
                v.duration = c[b + Aggs.SUM];
                v.cpu = c[b + Aggs.CPU];
                v.open = false;
                v.handoff = true;
                v.flags = (f = (int) c[b + Aggs.FLAGS]) & ~NEVER;
                v.begun = (f & NEVER) == 0;
                if (t >= 0) v.shape = shapes[t];
                v.mixed = t == Shape.MIXED;
                v.wait = c[b + Aggs.WAIT_SUM];
                v.waitMax = c[b + Aggs.WAIT_MAX];
                v.aggregate = true;
                v.count = c[b + Aggs.COUNT];
                v.folded = c[b + Aggs.FOLDED];
                v.min = c[b + Aggs.MIN];
                v.max = c[b + Aggs.MAX_DUR];
                v.extent = c[b + Aggs.LAST] - v.start;
                v.maxAt = c[b + Aggs.MAX_AT] - v.start;
                v.start -= base;
                visitor.visit(v);
                return;
            }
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
            v.wait = v.waitMax = begun ? (b.wait == null ? 0 : b.wait[br]) : handoff ? Math.max(0, now - v.start) : 0;
            v.cpu = b.cpu == null || handoff && !begun ? -1 : b.cpu[br];
            v.label = b.label == null ? null : b.label[br];
            v.attrFrom = b.from[br];
            v.attrTo = b.from[br + 1];
            v.subFrom = begun ? s.from[r] : 0;
            v.subTo = begun ? s.from[r + 1] : 0;
            v.aggregate = false;
            v.count = 1;
            v.folded = 0;
            v.min = v.max = v.extent = v.duration;
            v.maxAt = 0;
            v.start -= base;
            visitor.visit(v);
        }

        /** Like {@link Trace#total(Name)}. */
        public Total total(Name name) {
            if (name == null) return Total.EMPTY;
            int id = name.id;
            long count = 0, sum = 0, min = Long.MAX_VALUE, max = 0, waitSum = 0, waitMax = 0;
            boolean[][] rowIn = subtree ? rowIn() : null;
            for (Shape s : shapes) {
                if (s == null) continue;
                boolean[] in = rowIn == null ? null : rowIn[s.lane];
                for (int r = 0; r < s.rows; r++) {
                    int f = s.flags[r];
                    if (s.name[r] != id || (f & HANDOFF) != 0 || in != null && !in[r]) continue;
                    boolean task = (f & TASK) != 0;
                    if (task) {
                        long w = s.wait == null ? 0 : s.wait[r];
                        waitSum += w;
                        waitMax = Math.max(waitMax, w);
                    }
                    long d = s.dur[r];
                    if (d == Lane.OPEN || (f & UNRUN) != 0) continue;
                    count++;
                    sum += d;
                    min = Math.min(min, d);
                    max = Math.max(max, d);
                }
                for (int e = 0; e < s.aggs; e++) { // as Trace.total: never-started tasks have no wait yet
                    if (!Aggs.counts(s.aggKey, s.aggCell, e, id) || subtree && (s.aggIn == null || !s.aggIn[e])) continue;
                    int b = e * Aggs.CELLS, kind = s.aggKey[e * Aggs.KEY + Aggs.KIND];
                    if (kind != Aggs.UNRUN) {
                        count += s.aggCell[b + Aggs.COUNT];
                        sum += s.aggCell[b + Aggs.SUM];
                        min = Math.min(min, s.aggCell[b + Aggs.MIN]);
                        max = Math.max(max, s.aggCell[b + Aggs.MAX_DUR]);
                    }
                    if (kind == Aggs.RAN || kind == Aggs.UNRUN) {
                        waitSum += s.aggCell[b + Aggs.WAIT_SUM];
                        waitMax = Math.max(waitMax, s.aggCell[b + Aggs.WAIT_MAX]);
                    }
                }
            }
            return Totals.merge(totals, id, count, sum, min, max, waitSum, waitMax);
        }

        /** {@link #total(Name)} of the name {@code name}; empty for a name never interned. */
        public Total total(String name) { return total(Name.find(name)); }

        /** The shape of the root's lane, or null if it has no root. */
        private Shape top() {
            Shape s = rootLane < shapes.length ? shapes[rootLane] : null;
            return s == null || rootRow < 0 || rootRow >= s.rows ? null : s; // rootRow < 0: a nested Trace Block cut off
        }

        /** Wall time of the root span: its duration, or while it was open its age when the snapshot was taken. */
        public long elapsedNanos() {
            Shape s = top();
            if (s == null) return cutNanos;
            int r = rootRow;
            return Lane.duration(s.dur[r], s.start[r], now);
        }

        /** Like {@link Trace#toHeader()}. */
        public String toHeader() { return Header.of(this, headerBytes); }

        /** Like {@link Trace#toHeader(int)}. */
        public String toHeader(int maxBytes) { return Header.of(this, maxBytes); }

        /** Like {@link Trace#toLink()}. */
        public String toLink() { return toLink(null); }

        /** Like {@link Trace#toLink(String)}. */
        public String toLink(String base) { return Link.of(Link.base(base), toHeader()); }

        /** Like {@link Trace#forEachTop}. */
        public void forEachTop(TopVisitor visitor) { tops().forEach(visitor); }

        /** Like {@link Trace#toRuntime(int)}. */
        public String toRuntime(int digits) { return tops().runtime(digits); }

        /** Like {@link Trace#toRuntime(int, long)}. */
        public String toRuntime(int digits, long totalNanos) { return tops().runtime(digits, totalNanos); }

        /** Like {@link Trace#toServerTiming()}. */
        public String toServerTiming() { return tops().serverTiming(); }

        private Tops tops() {
            Shape s = top();
            if (s == null && !cut()) return Tops.EMPTY;
            Tops t = new Tops();
            t.total = elapsedNanos();
            if (s == null) return t; // cut off: the wall time alone
            for (int r = rootRow + 1; r < s.rows; r++) { // a span's phase rows are in start order, see Lane.tops
                if (s.parent[r] != rootRow || (s.flags[r] & LABELED) == 0) continue;
                t.add(r, s.name[r], s.label == null ? null : s.label[r], s.start[r] - base, Lane.duration(s.dur[r], s.start[r], now));
            }
            return t;
        }

        int dropped() { return dropped; }

        /** Whether this is the snapshot of a nested Trace Block cut off: no row, only its wall time and totals. */
        boolean cut() { return subtree && rootRow < 0; }

        /** Tasks folded into aggregates for want of budget, open ones included. */
        int folded() { return folded; }
    }

    // ---------------------------------------------------------------------------------------------

    /** The root's labelled phases and wall time, for the {@code Runtime} and {@code Server-Timing} renderers. */
    static final class Tops {
        static final Tops EMPTY = new Tops();

        int n;
        long total;
        int[] row = new int[0], name = new int[0];
        String[] label = new String[0];
        long[] start = new long[0], dur = new long[0];

        void add(int r, int nameId, String text, long startNanos, long durNanos) {
            if (n == row.length) {
                int m = Math.max(8, 2 * n);
                row = Arrays.copyOf(row, m);
                name = Arrays.copyOf(name, m);
                label = Arrays.copyOf(label, m);
                start = Arrays.copyOf(start, m);
                dur = Arrays.copyOf(dur, m);
            }
            row[n] = r;
            name[n] = nameId;
            label[n] = text;
            start[n] = startNanos;
            dur[n++] = durNanos;
        }

        /** Sets the label of row {@code r}, if it is one of these; rows are added in ascending order. */
        void label(int r, String text) {
            int i = Arrays.binarySearch(row, 0, n, r);
            if (i >= 0) label[i] = text;
        }

        void forEach(TopVisitor visitor) { for (int i = 0; i < n; i++) visitor.visit(Name.byId(name[i]), label[i], start[i], dur[i]); }

        String runtime(int digits) { return runtime(digits, total); }

        String runtime(int digits, long totalNanos) {
            StringBuilder b = new StringBuilder(16 + 32 * n);
            seconds(b, totalNanos, digits).append('s');
            for (int i = 0; i < n; i++) {
                seconds(b.append(i == 0 ? " = " : " + "), dur[i], digits).append("s (");
                b.append(label[i] != null ? label[i] : Name.byId(name[i]).text).append(')');
            }
            return b.toString();
        }

        String serverTiming() {
            StringBuilder b = new StringBuilder(16 + 24 * n);
            for (int i = 0; i < n; i++) {
                token(b, Name.byId(name[i]).text);
                fixed(b.append(";dur="), dur[i], 6, 3).append(", ");
            }
            return fixed(b.append("total;dur="), total, 6, 3).toString();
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
     * than {@link #MAX_DEPTH}, aggregates nested in aggregates (the wire has no children under one) and
     * the lane-level nodes besides the root are left out with their subtrees and counted as dropped. Every
     * occurrence in an aggregate on the wire counts as folded (FORMAT.md §4), as do folded tasks still
     * open; spans cut off count as dropped. A value over its limit goes down the {@link Ladder}.
     */
    static final class Header implements SpanVisitor {
        static final int MAX_DEPTH = 35, MIN_BYTES = 256;
        static final int KEEP = 8192; // a thread keeps its builder up to this capacity (one output String per render)
        static final char[] DIGITS = "0123456789abcdefghijklmnopqrstuvwxyz".toCharArray();
        static final char[] HEX = "0123456789ABCDEF".toCharArray(); // upper case, as percent-encoding has it

        private final Snapshot snap;
        private final int[] nameIndex; // by name id: wire index + 1; -1 for an attribute key not numbered yet
        private final int[] laneIndex; // by lane id: wire thread index + 1, 0 for a lane no record uses
        private int[] laneOrder;       // lane ids by wire thread index
        private int[] order = new int[16], keys = new int[16]; // name ids by wire index; keys by first use
        private int names, nKeys;
        private final long[] cur = new long[MAX_DEPTH + 2];
        private final int[] threadAt = new int[MAX_DEPTH + 1];
        private final boolean[] aggregateAt = new boolean[MAX_DEPTH + 1];
        private boolean second; // the second walk, which writes the records to out
        private StringBuilder out;
        private int records, skip, aggregates;
        private long rootDur, left, nonFinite; // left: spans left out, aggregates by count
        private long aggregated, foldedSeen; // occurrences in the aggregates written; folded ones in all aggregates
        private long folded, dropped; // x=
        private long unwritten; // what the fallback stands for: every span but the root, as folded and dropped

        private Header(Snapshot snap) {
            this.snap = snap;
            nameIndex = new int[nameBound(snap)];
            laneIndex = new int[snap.shapes.length];
        }

        /** The value of {@code s} in at most {@code maxBytes}, as {@link Trace#toHeader(int)}; empty without a root, unless cut off. */
        static String of(Snapshot s, int maxBytes) {
            StringBuilder b = borrow(maxBytes);
            try {
                return value(s, b, maxBytes);
            } finally {
                giveBack(b);
            }
        }

        /** The thread's builder, which one render at a time uses; a new one while another render holds it. */
        private static StringBuilder borrow(int maxBytes) {
            ThreadSlot slot = SLOT.get();
            StringBuilder b = slot.text;
            slot.text = null;
            return b != null ? b : new StringBuilder(Math.max(64, Math.min(maxBytes, KEEP / 2)));
        }

        private static void giveBack(StringBuilder b) { if (b.capacity() <= KEEP) SLOT.get().text = b; }

        /** The whole value if it fits; else, from {@link #MIN_BYTES}, the first step of the ladder that fits; else the fallback. */
        private static String value(Snapshot s, StringBuilder b, int maxBytes) {
            Header h = new Header(s);
            long unwritten, rootDur;
            if (h.write(b)) {
                if (b.length() <= maxBytes) return b.toString();
                if (maxBytes >= MIN_BYTES) {
                    String v = new Ladder(b.toString()).run(maxBytes, b);
                    if (v != null) return v;
                }
                unwritten = h.unwritten;
                rootDur = h.rootDur;
            } else if (s.cut()) { // a nested Trace Block cut off: nothing to draw, so the fallback
                unwritten = s.dropped();
                rootDur = s.elapsedNanos();
            } else {
                return "";
            }
            b.setLength(0);
            b36(b.append("v1;x=0."), unwritten);
            b36(b.append(";T=%3F;N=%3F;S=00.0."), us(rootDur));
            return b.append(";e=1").toString();
        }

        /** More than the largest name id the snapshot uses: span names, attribute keys, aggregates. */
        private static int nameBound(Snapshot s) {
            int max = -1;
            for (Shape p : s.shapes) {
                if (p == null) continue;
                for (int r = 0; r < p.rows; r++) max = Math.max(max, p.name[r]);
                for (int k : p.attrKey) max = Math.max(max, k >>> KIND_BITS);
                for (int e = 0; e < p.aggs; e++) max = Math.max(max, p.aggKey[e * Aggs.KEY + Aggs.NAME]);
            }
            return max + 1;
        }

        /** The first walk: numbers threads and names, counts what is folded and dropped; false without a root. */
        private boolean prepare() {
            snap.forEachSpan(this);
            if (records == 0) return false;
            for (int i = 0; i < nKeys; i++) if (nameIndex[keys[i]] < 0) number(keys[i]);
            // the root's thread is thread 0; the others follow by lane id
            int n = 0, root = snap.rootLane;
            laneOrder = new int[laneIndex.length];
            if (laneIndex[root] != 0) laneIndex[laneOrder[n] = root] = ++n;
            for (int l = 0; l < laneIndex.length; l++) if (l != root && laneIndex[l] != 0) laneIndex[laneOrder[n] = l] = ++n;
            laneOrder = Arrays.copyOf(laneOrder, n);
            // aggregates left out count as dropped only; tasks folded for want of budget that are still
            // open are in no aggregate yet and count as folded; spans cut off count as dropped (snap.dropped)
            dropped = snap.dropped() + left + nonFinite;
            folded = aggregated + Math.max(0, snap.folded() - foldedSeen);
            unwritten = folded + dropped + records - 1 - aggregates;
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
            lost(b, folded, dropped);
            boolean live = false;
            for (int i = 0; i < laneOrder.length; i++) {
                if (!snap.shapes[laneOrder[i]].live) continue;
                b36(b.append(live ? "." : ";l="), i);
                live = true;
            }
            b.append(";T=");
            for (int i = 0; i < laneOrder.length; i++) name(i == 0 ? b : b.append(':'), snap.shapes[laneOrder[i]].thread);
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
            if (skip >= 0 && d > skip || d > MAX_DEPTH || d == 0 && records > 0 || d > 0 && aggregateAt[d - 1]) {
                if (skip < 0 || d <= skip) skip = d; // left out with its subtree
                if (!second) {
                    left += v.count;
                    foldedSeen += v.folded;
                }
                return;
            }
            skip = -1;
            aggregateAt[d] = v.aggregate;
            if (!second) {
                foldedSeen += v.folded;
                if (v.aggregate) {
                    aggregated += v.count;
                    aggregates++;
                }
                count(v);
            } else {
                record(out, v);
            }
            records++;
        }

        /** First walk: numbers the record's thread, name and attribute keys. */
        private void count(SpanView v) {
            if (records == 0) rootDur = v.duration;
            if (!unrun(v) && !v.mixed) laneIndex[v.shape.lane] = 1;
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

        /** Second walk: {@code depth nameIdx.startDelta.dur [@thread] [~wait] [*cpu] [+agg] [^flags] [:key=value]}. */
        private void record(StringBuilder b, SpanView v) {
            int d = v.depth;
            if (records > 0) b.append('/');
            long previous = cur[d], start = start(v);
            b36(b36(b36(b.append(DIGITS[d]), nameIndex[v.name.id] - 1).append('.'), start - previous).append('.'), us(v.duration));
            int thread = thread(v);
            if (v.mixed) b.append("@_");
            else if (d > 0 && thread != threadAt[d - 1]) b36(b.append('@'), thread);
            tail(b, waits(v), v.aggregate, us(v.wait), us(v.waitMax), v.cpu >= 0 ? us(v.cpu) : -1,
                    v.count, us(v.min), us(v.max), us(v.extent), us(v.maxAt), flags(v));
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

        /** The record's wire thread index; a mixed-thread aggregate's is its parent's, as the wire omits it. */
        private int thread(SpanView v) {
            int d = v.depth;
            int thread = d == 0 ? 0 : unrun(v) || v.mixed ? threadAt[d - 1] : laneIndex[v.shape.lane] - 1;
            threadAt[d] = thread;
            return thread;
        }

        /** Whether the record carries a queue wait: a handoff not run inline, or an aggregate of handoffs. */
        private static boolean waits(SpanView v) { return v.aggregate ? v.handoff : v.handoff && !v.inline; }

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

        /** A task cancelled before it began or never started, or their aggregate: on its parent's thread (§6.5). */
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
     * The byte-budget ladder of FORMAT.md §7.1, for a value over its limit. It reads the value as a decoder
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
     * fit is not written, so a large value is written only near its last steps. It reads only values its
     * own encoder wrote, so it checks nothing.
     */
    static final class Ladder {
        private static final int F = 1, P = 64; // failed, phase

        private final String value;
        private String wall; // the w= digits, or null
        private final String[] threads, names; // as written in T and N
        private final boolean[] live; // by thread index
        private long folded, dropped;
        private final int n;
        private int pos, attrs;
        private final int[] depth, parent, name, thread, flags, attrFrom, attrTo;
        // wait: -1 for none (an aggregate's wait sum); cpu: -1 for none; count: 0 for a single record
        private final long[] start, dur, wait, waitMax, cpu, count, min, max, extent, maxAt;
        private int[] attrKey = new int[16], valueFrom = new int[16], valueTo = new int[16];
        private final boolean[] removed;
        private final int[] kept; // the records not removed as of the last compact(), in order: keptCount of them
        private int keptCount, alive; // alive: the records not removed
        private boolean attributes = true, prune = true;
        private List<String> tried; // tests: every value written
        private final int[] nameNew, nameOrder, threadNew, threadAt = new int[Header.MAX_DEPTH + 1];
        private final long[] cur = new long[Header.MAX_DEPTH + 2];

        Ladder(String value) {
            this.value = value;
            int s = value.indexOf(";S="), e = value.lastIndexOf(";e=");
            String l = null, tTable = null, nTable = null;
            for (int i = 3, j; i < s; i = j + 1) { // the fields after "v1;"
                j = value.indexOf(';', i);
                String f = value.substring(i + 2, j);
                switch (value.charAt(i)) {
                    case 'w': wall = f; break;
                    case 'x':
                        folded = Long.parseLong(f.substring(0, f.indexOf('.')), 36);
                        dropped = Long.parseLong(f.substring(f.indexOf('.') + 1), 36);
                        break;
                    case 'l': l = f; break;
                    case 'T': tTable = f; break;
                    default: nTable = f;
                }
            }
            threads = tTable.split(":", -1); // an empty name is one too
            names = nTable.split(":", -1);
            live = new boolean[threads.length];
            if (l != null) for (String x : l.split("\\.")) live[Integer.parseInt(x, 36)] = true;
            int records = 1;
            for (int i = s + 3; i < e; i++) if (value.charAt(i) == '/') records++;
            n = records;
            depth = new int[n];
            parent = new int[n];
            name = new int[n];
            thread = new int[n];
            flags = new int[n];
            attrFrom = new int[n];
            attrTo = new int[n];
            start = new long[n];
            dur = new long[n];
            wait = new long[n];
            waitMax = new long[n];
            cpu = new long[n];
            count = new long[n];
            min = new long[n];
            max = new long[n];
            extent = new long[n];
            maxAt = new long[n];
            removed = new boolean[n];
            nameNew = new int[names.length];
            nameOrder = new int[names.length];
            threadNew = new int[threads.length];
            int[] path = new int[Header.MAX_DEPTH + 1];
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
                wait[i] = waitMax[i] = cpu[i] = -1;
                if (at('@')) thread[i] = at('_') ? -1 : (int) num();
                if (at('~')) {
                    wait[i] = num();
                    if (at('.')) waitMax[i] = num();
                }
                if (at('*')) cpu[i] = num();
                if (at('+')) {
                    count[i] = num();
                    pos++;
                    min[i] = num();
                    pos++;
                    max[i] = num();
                    pos++;
                    extent[i] = num();
                    pos++;
                    maxAt[i] = num();
                }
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
            kept = new int[n];
            for (int i = 0; i < n; i++) kept[i] = i;
            keptCount = alive = n;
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
            for (char c; (c = value.charAt(pos)) >= '0' && c <= '9' || c >= 'a' && c <= 'z'; pos++) v = v * 36 + Character.digit(c, 36);
            return v;
        }

        /** The first step whose value is at most {@code maxBytes} long, written into {@code b}; null if none is. */
        String run(int maxBytes, StringBuilder b) {
            for (int[] g : groups()) if (fold(g) && fits(maxBytes, b)) return b.toString();
            for (int d; (d = deepest()) >= 3; ) if (drop(d) && fits(maxBytes, b)) return b.toString();
            if (attrs > 0) {
                attributes = false;
                if (fits(maxBytes, b)) return b.toString();
            }
            return drop(2) && fits(maxBytes, b) ? b.toString() : null;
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

        /**
         * Step 1's groups: the children of one parent with one name, handoffs (records with a queue wait)
         * apart from the rest, phases never. Each lists its first record, then those it folds: all but the
         * failed single records and the slowest single one (the first of equals). Only groups that fold two
         * or more, the most first, then by their first record.
         */
        private int[][] groups() {
            // The records but phases ordered by (parent, name, waits, record): the key packed in a long, then its
            // rank among the keys packed with the record, so that equal keys are runs in record order.
            int[] at = new int[n - 1];
            long[] key = new long[n - 1];
            int m = 0;
            for (int i = 1; i < n; i++) {
                if ((flags[i] & P) != 0) continue;
                at[m] = i;
                key[m++] = (long) parent[i] << 32 | (long) name[i] << 1 | (waits(i) ? 1 : 0);
            }
            long[] sorted = Arrays.copyOf(key, m), by = new long[m];
            Arrays.sort(sorted);
            for (int k = 0; k < m; k++) by[k] = (long) Arrays.binarySearch(sorted, key[k]) << 32 | at[k];
            Arrays.sort(by);
            List<int[]> groups = new ArrayList<>();
            for (int i = 0, j; i < m; i = j) {
                for (j = i + 1; j < m && by[j] >>> 32 == by[i] >>> 32; j++) ;
                int slowest = -1;
                for (int k = i; k < j; k++) {
                    int r = (int) by[k];
                    if (count[r] == 0 && (slowest < 0 || dur[r] > dur[slowest])) slowest = r;
                }
                int[] g = new int[j - i + 1];
                int size = 1;
                g[0] = (int) by[i];
                for (int k = i; k < j; k++) {
                    int r = (int) by[k];
                    if (r != slowest && (count[r] > 0 || (flags[r] & F) == 0)) g[size++] = r;
                }
                if (size > 2) groups.add(Arrays.copyOf(g, size));
            }
            groups.sort((a, c) -> a.length != c.length ? c.length - a.length : a[0] - c[0]);
            return groups.toArray(new int[0][]);
        }

        /** Folds group {@code g} into its first record, dropping their subtrees; false if already dropped. */
        private boolean fold(int[] g) {
            int t = g[1], th = thread[t], fl = -1;
            if (removed[t]) return false;
            long c = 0, sum = 0, lo = Long.MAX_VALUE, hi = -1, end = 0, slowAt = 0, waitSum = 0, waitHi = 0, cpuSum = -1;
            for (int k = 1; k < g.length; k++) {
                int r = g[k];
                boolean agg = count[r] > 0;
                long longest = agg ? max[r] : dur[r];
                if (longest > hi) {
                    hi = longest;
                    slowAt = agg ? start[r] + maxAt[r] : start[r];
                }
                c += agg ? count[r] : 1;
                sum += dur[r];
                lo = Math.min(lo, agg ? min[r] : dur[r]);
                end = Math.max(end, agg ? start[r] + extent[r] : start[r] + Math.max(0, wait[r]) + dur[r]);
                if (waits(r)) {
                    waitSum += wait[r];
                    waitHi = Math.max(waitHi, agg ? waitMax[r] : wait[r]);
                }
                if (cpu[r] >= 0) cpuSum = Math.max(0, cpuSum) + cpu[r];
                if (thread[r] != th) th = -1;
                fl &= flags[r];
                if (!agg) folded++;
                for (int i = r + 1; i < n && depth[i] > depth[r]; i++) if (!removed[i]) remove(i);
                if (r != t) {
                    removed[r] = true;
                    alive--;
                }
            }
            count[t] = c;
            dur[t] = sum;
            min[t] = lo;
            max[t] = hi;
            extent[t] = end - start[t];
            maxAt[t] = slowAt - start[t];
            if (waits(t)) {
                wait[t] = waitSum;
                waitMax[t] = waitHi;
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
            Arrays.fill(nameNew, -1);
            Arrays.fill(threadNew, -1);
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
            for (int j = 0, k = 0; j < threads.length; j++) if (threadNew[j] == 0) threadNew[j] = k++;

            b.setLength(0);
            b.append("v1");
            if (wall != null) b.append(";w=").append(wall);
            Header.lost(b, folded, dropped);
            boolean any = false;
            for (int j = 0; j < threads.length; j++) {
                if (threadNew[j] < 0 || !live[j]) continue;
                Header.b36(b.append(any ? "." : ";l="), threadNew[j]);
                any = true;
            }
            b.append(";T=");
            any = false;
            for (int j = 0; j < threads.length; j++) {
                if (threadNew[j] < 0) continue;
                (any ? b.append(':') : b).append(threads[j]);
                any = true;
            }
            b.append(";N=");
            for (int k = 0; k < nNames; k++) (k > 0 ? b.append(':') : b).append(names[nameOrder[k]]);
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
                Header.tail(b, waits(i), count[i] > 0, wait[i], waitMax[i], cpu[i], count[i], min[i], max[i], extent[i], maxAt[i], flags[i]);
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
     * Tempo.span(n)} does. Not pooled. Reads stay valid after {@link #close()} until {@link #release()}; a
     * render reads a {@link #snapshot()}, so the spans still open end at one instant.
     *
     * <p><b>Self-contained blocks.</b> A trace started on a thread inside another trace joins it as a
     * subtree, a block, which works for that subtree as if it were top-level: its totals and renders are
     * the subtree's, its tasks on other threads included (a task belongs with everything in it to where it
     * was submitted, wherever it runs), and its {@link Options} hold in the subtree. The outer trace still
     * counts and draws everything. A nested Trace Block's row is drawn whatever the budget, unless it opens
     * under a span cut off: then it is cut off with all it opens, and its renders show only its wall time
     * and, as dropped, what it cut off; its totals stay exact. {@link #release()} of a nested Trace Block
     * does nothing. Nested Trace Blocks nest, and opening one allocates its {@code Trace}.
     *
     * <pre>{@code
     * static final Tempo.Options BLOCK = Tempo.Options.DEFAULTS.budget(64);
     *
     * Tempo.Trace in = Tempo.trace("rebuild-index", BLOCK); // top-level, or a block of the caller's trace
     * try (in) {
     *     index.rebuild();
     * }
     * log.info(in.toRuntime(3) + ", " + in.total("load").count() + " loads"); // the block's own
     * in.release(); // nothing to give back when it is a block: the buffers are the outer trace's
     * }</pre>
     */
    public static final class Trace extends Span {
        private static final VarHandle CREDITS = Handles.field(Trace.class, "credits", int.class),
                CUTS = Handles.field(Trace.class, "cuts", int.class),
                TOTALS = Handles.field(Trace.class, "totals", Totals.class),
                CLOSED = Handles.field(Span.class, "wait", long.class),
                RAN = Handles.field(Span.class, "flags", int.class);

        Consumer<String> printer;     // printOnClose; written and read by the owner thread

        // The scope: what the trace's subtree records by, and what it keeps; a block's inside up's, carried
        // by its lane while open and by its tasks where they run (Lane#scope). Effective values.
        final Trace up;               // the enclosing scope; null for the trace's root. A block renders its subtree, releases nothing
        final boolean strict;         // strict here: its own, or any enclosing scope's
        final boolean cpu;            // CPU time of lane roots and of the spans that ask
        final int block;              // budget handed to a lane at a time
        final int headerBytes;        // of its own output
        private volatile int credits; // budget of spans and tasks not handed out to a lane
        volatile Totals totals;       // lane-less: Span#add and the queue waits of lost tasks
        private volatile int cuts;    // of a nested Trace Block: records cut off in it, see Lane#countCut

        /** The root of a trace starting with {@code o}: its lane is attached when the trace opens. */
        Trace(Context ctx, Options o) {
            super(null, ctx, 0);
            scope = this;
            up = null;
            strict = o.strict;
            cpu = o.cpu;
            credits = o.budget;
            block = Math.max(1, o.budget / 64);
            headerBytes = o.headerBytes;
        }

        /** The root of {@link Context#NONE}: records nothing. */
        Trace(Context ctx) {
            super(null, ctx, 0);
            scope = this;
            up = null;
            strict = false;
            cpu = false;
            credits = block = headerBytes = 0;
        }

        /** A block opening at {@code depth} of {@code lane}, inside scope {@code up}, with options {@code o}. */
        Trace(Lane lane, Context ctx, int depth, Trace up, Options o) {
            super(lane, ctx, depth);
            scope = this;
            this.up = up;
            strict = up.strict || o.strict;
            cpu = o.isSet(Options.CPU) ? o.cpu : up.cpu;
            boolean own = o.isSet(Options.BUDGET); // else no sub-budget: the outer trace's remainder, in its blocks
            credits = own ? o.budget : Integer.MAX_VALUE;
            block = own ? Math.max(1, o.budget / 64) : up.block;
            headerBytes = o.isSet(Options.HEADER_BYTES) ? o.headerBytes : up.headerBytes;
        }

        /** {@link Tempo#trace}: {@code zero} the clock read first, {@code text} the name when given as a String. */
        static Trace open(Name name, String text, Options options, long zero) {
            ThreadSlot slot = SLOT.get();
            Lane cur = slot.current;
            if (cur != null && !cur.ctx.released) return nest(cur, name, text, options);
            Context ctx = new Context(options, zero); // zero: the root's start
            Trace t = ctx.root;
            // Right after: CPU covers the root like its wall time, and the first CPU read of a JVM (it loads
            // the management bean, milliseconds) happens here, counted in the root's own time.
            long cpu = t.measuresCpu() ? ctx.cpuNow() : -1;
            Name n = t.nameOf(name, text);
            Lane lane = ctx.register(new Lane(ctx, slot));
            t.lane = lane;
            t.owner = lane.owner;
            lane.openRoot(t, n, nameFlags(name, text, n), cpu);
            return t;
        }

        /** A block of the trace of {@code cur}, the thread's current lane: a span on top, a scope of its own. */
        private static Trace nest(Lane cur, Name name, String text, Options options) {
            Context ctx = cur.ctx;
            Trace t = new Trace(cur, ctx, cur.depth, cur.scope, options);
            Name n = t.nameOf(name, text);
            return cur.nest(t, n, nameFlags(name, text, n)) == null ? Context.NONE.root : t;
        }

        // ---- the scope (any thread unless said otherwise) ----

        /** Whether a span opening now in this scope has its CPU time measured. */
        boolean measuresCpu() { return cpu; }

        /** Hands a lane up to one block of this scope's budget, taken from every enclosing one's too; 0 if spent. */
        int credits() { return take(block); }

        private int take(int want) {
            int c, n;
            do {
                c = credits;
                if (c <= 0) return 0;
                n = Math.min(want, c);
            } while (!CREDITS.compareAndSet(this, c, c - n));
            if (up == null) return n;
            int got = up.take(n);
            if (got < n) CREDITS.getAndAdd(this, n - got);
            return got;
        }

        /** Gives back budget a lane held for this scope, to it and to every enclosing scope. */
        void refund(int n) { for (Trace s = this; s != null; s = s.up) CREDITS.getAndAdd(s, n); }

        int unspent() { return credits; }

        Totals totals() {
            Totals t = totals;
            if (t == null && !TOTALS.compareAndSet(this, null, t = new Totals(8))) t = totals;
            return t;
        }

        Totals frozenTotals() {
            Totals t = totals;
            return t == null ? null : t.copy();
        }

        // A nested Trace Block's place on its lane, for its totals (Context#total(int, Trace)), kept in three
        // fields of its handle that a frame uses otherwise; a nested Trace Block cut off is a frame and uses
        // `time` and `wait` as frames do (never opened/closed below), `flags` as here. `time`, written as it opens,
        // the lane's events and aggregates before it; `wait`, written as it ends, the lane's rows + 1, events
        // and aggregates then (0 while open); `flags`, the lanes besides its own open span where a task of it,
        // or of a block in it, began or was cancelled, by bit: the lane's id, 31 for any id from 31 on.

        /** Lane, as a block opens: what its lane had of events and aggregates before it. */
        void opened(int events, int aggs) { time = (long) aggs << 32 | events; }

        /** Lane, as a block ends: what its lane has of rows, events and aggregates now. */
        void closed(int rows, int events, int aggs) { CLOSED.setRelease(this, (long) aggs << 42 | (long) events << 21 | rows + 1); }

        /** Any thread: a task of this block began or was cancelled on lane {@code laneId}. */
        void ran(int laneId) {
            int bit = 1 << Math.min(laneId, 31);
            if (((int) RAN.getOpaque(this) & bit) == 0) RAN.getAndBitwiseOr(this, bit);
        }

        /** The events of its lane before it opened; and its aggregates ({@link #aggsBefore}). */
        int eventsBefore() { return (int) time; }

        int aggsBefore() { return (int) (time >>> 32); }

        /** {@link #closed} packed, or 0 while open. Any thread. */
        long closedAt() { return (long) CLOSED.getAcquire(this); }

        /** The lanes by bit, see {@link #ran}. Any thread. */
        int lanesRan() { return (int) RAN.getAcquire(this); }

        /** Counts a record cut off in this nested Trace Block. Any thread. */
        void cut() { CUTS.getAndAdd(this, 1); }

        /** Adds a lane-less occurrence or queue wait of name {@code id} to this scope and every one enclosing it. */
        void addTotal(int id, boolean wait, long nanos) { for (Trace s = this; s != null; s = s.up) s.totals().add(id, wait, nanos); }

        /** Whether scope {@code s} is {@code block} or nested in it. */
        static boolean within(Trace s, Trace block) {
            for (; s != null; s = s.up) if (s == block) return true;
            return false;
        }

        /** The name of a {@code String} parameter, interned; past the cap {@code <other>} (misuse); null stays null. */
        Name nameOf(String text) {
            if (text == null) return null;
            Name n = Name.intern(text, true);
            if (Name.overflowed(n, text)) misuse("name table full: " + Name.DYNAMIC_CAP + " names from strings");
            return n;
        }

        /** The name given as {@code given} or, if not null, as {@code text}; null is misuse, recorded as {@code ?}. */
        Name nameOf(Name given, String text) {
            Name n = text != null ? nameOf(text) : given;
            return n != null ? n : unnamed();
        }

        /** {@code MISUSE} if {@link #nameOf(Name, String)} of {@code given} and {@code text} healed into {@code n}, else 0. */
        static int nameFlags(Name given, String text, Name n) { return (text != null ? Name.overflowed(n, text) : given == null) ? MISUSE : 0; }

        /** A null name: misuse in this scope, recorded as {@code ?}. */
        Name unnamed() {
            misuse("null name");
            return Name.UNKNOWN;
        }

        /** The id of attribute key {@code key}; null is misuse in this scope, recorded as {@code ?}. */
        int attrKey(Name key) {
            if (key != null) return key.id;
            misuse("null attribute key");
            return Name.UNKNOWN.id;
        }

        // ---- the public API ----

        /**
         * Returns the trace's buffers to the pool; optional and idempotent. Take a {@link #snapshot()} first
         * to render later. A thread still inside a task of this trace keeps its lane until the task ends;
         * tasks begun after release record nothing, and still cancel.
         */
        public void release() { if (lane != null && up == null) ctx.release(); }

        /**
         * Count, sum, mean and extremes of every timed occurrence of {@code name} that ended (spans and
         * tasks, drawn or folded, phases and {@link Span#add}), and the queue waits of its tasks, begun or
         * cancelled: the same whatever the trace drew. Exact once the contributing threads are done, best
         * effort while they run. Reads the lanes in place, in time linear in the trace's rows, events and
         * aggregates; a block's read is as large as the block. Blocks fill at most three quarters of a lane's
         * 4,096 aggregate entries; past that a block's folded tasks count in the enclosing scope's totals, so
         * the block's undercount while the trace's stay exact.
         */
        public Total total(Name name) {
            if (name == null || lane == null) return Total.EMPTY;
            return up != null ? ctx.total(name.id, this) : ctx.total(name.id);
        }

        /** Like {@link #total(Name)}; empty for a name never interned. */
        public Total total(String name) { return total(Name.find(name)); }

        /** The {@code Tempo-Timing} header value in at most {@link Options#headerBytes}; see {@link #toHeader(int)}. */
        public String toHeader() { return snapshot().toHeader(); }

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
        public String toHeader(int maxBytes) { return snapshot().toHeader(maxBytes); }

        /**
         * The {@code Tempo-Link} header value (FORMAT.md section 9): a URL of the web viewer whose fragment
         * carries {@link #toHeader()} compressed, so the trace never reaches the viewer's server. The viewer
         * is the system property {@code tempo.linkBase}, else the base the library was built with ({@code
         * -PlinkBase}, else the GitHub Pages site of the repository it was built from), else {@code
         * https://dualuse.github.io/tempo/}.
         */
        public String toLink() { return snapshot().toLink(); }

        /**
         * Like {@link #toLink()}, to the viewer at {@code base}; null for the default.
         *
         * @throws IllegalArgumentException if {@code base} is not an absolute URL, or has a {@code #}, a
         *                                  {@code ,}, whitespace or a non-ASCII character
         */
        public String toLink(String base) { return snapshot().toLink(base); }

        /** Visits every recorded span in pre-order with a reused, read-only view; see {@link Snapshot#forEachSpan}. */
        public void forEachSpan(SpanVisitor visitor) { snapshot().forEachSpan(visitor); }

        /** An immutable copy of the trace as it is now, readable after {@link #release()}; of a block, its subtree. */
        public Snapshot snapshot() {
            if (lane == null) return Snapshot.EMPTY;
            return Snapshot.of(ctx, lane.id, row, up != null ? this : null);
        }

        /** Visits the labelled phases of the trace's root ({@link Phase#label}) in start order. */
        public void forEachTop(TopVisitor visitor) { tops().forEach(visitor); }

        /**
         * The {@code Runtime} text {@code <total>s = <d1>s (<label1>) + ... + <dn>s (<labeln>)}, or {@code
         * <total>s} without labelled phases (see {@link #forEachTop}). The total is the trace's wall time,
         * up to now while it is open. Durations are seconds with {@code digits} fixed decimals, rounded half
         * up, or with {@code digits = -1} as {@code Double.toString(nanos / 1e9)} prints them.
         */
        public String toRuntime(int digits) { return tops().runtime(digits); }

        /** {@link #toRuntime(int)} with the total given, so it can match a total read once for several headers. */
        public String toRuntime(int digits, long totalNanos) { return tops().runtime(digits, totalNanos); }

        /**
         * A W3C {@code Server-Timing} value: one {@code <token>;dur=<ms>} per labelled phase, then {@code
         * total;dur=<ms>}, joined by {@code ", "}; the token is the phase's name lower-cased, each run outside
         * {@code [a-z0-9]} a {@code -}; milliseconds with three decimals, rounded half up.
         */
        public String toServerTiming() { return tops().serverTiming(); }

        /** The labelled phases and wall time; of a nested Trace Block cut off, which has no row, the wall time alone. */
        Tops tops() {
            if (lane == null) return Tops.EMPTY;
            if (row != Lane.FRAME) return lane.tops(row, labelsFrom());
            Tops t = new Tops();
            t.total = elapsedNanos();
            return t;
        }

        /** The first event of its lane that can label one of its phases: {@link #eventsBefore} of a block, 0 for a trace's root. */
        int labelsFrom() { return up != null ? eventsBefore() : 0; }

        /**
         * Passes {@code <label>: } and the {@link #toRuntime(int) toRuntime(-1)} text to {@code out} as one
         * line when the trace closes, or at once if it has closed; no prefix for a {@code null} label. Owner
         * thread only; a throwable from {@code out} is misuse, thrown in strict mode once the trace has closed.
         */
        public Trace printOnClose(Consumer<String> out, String label) {
            if (lane == null) return this;
            if (out == null) {
                misuse("null printer");
            } else if (Thread.currentThread() != owner) {
                misuse("printer added on a foreign thread");
            } else {
                Consumer<String> p = label == null ? out : line -> out.accept(label + ": " + line);
                if (depth < lane.depth && lane.handles[depth] == this) {
                    printer = p;
                } else {
                    Throwable t = lane.print(p, this);
                    if (t != null && strict) throw Context.printerThrew(t);
                }
            }
            return this;
        }

        int misuses() { return ctx.misuses.get(); }

        int dropped() { return ctx.dropped(); }

        /**
         * Spans, nested Trace Blocks and handoffs cut off so far, open ones included: past the budget, under
         * one cut off, or in a folded task; of a nested Trace Block, those in it.
         */
        int cutOff() { return up != null ? cuts : ctx.cutOff(); }

        /** Tasks folded into aggregates for want of budget so far, open ones included. */
        int folded() { return ctx.folded(); }

        /** Occurrences in blocks that went to an enclosing scope's totals for want of room ({@link Aggs#SCOPED}). */
        int unattributed() { return ctx.unattributedCount(); }
    }

    // ---------------------------------------------------------------------------------------------

    /**
     * Anything timed: a {@link Span}, a {@link Phase} or a {@link Task}. Its reads work on any thread, best
     * effort off the owner, and are 0 or null on a no-op and after release.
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
     * Same-thread handle to a span (see {@link Tempo}, "Handles"). {@link #set}, {@link #fail}, {@link
     * #cancel} and {@link #waiting} work after close too, as in the catch block right after; a span cut off
     * past the budget keeps no attributes and no flags. Other calls after close are
     * misuse, and the methods that open spans then return {@link #NOOP}. A call through a handle the thread
     * pooled and issued again acts on the new span, undetected: keep a handle inside the block that opened
     * it.
     *
     * <p>A span opens children only as the innermost open span of its thread: opening one under a span with
     * others open above it closes those first, flagged healed (misuse). Its {@link #phase phases} section
     * its own timeline and open nothing, so they work at any time while it is open.
     */
    public static class Span extends Timing implements AutoCloseable {
        private static final VarHandle STAMP = Handles.field(Span.class, "stamp", long.class);

        static final String STALE = "span used after its trace was released";

        // The binding, written by the owner as it issues the handle (bind) and by a retiring lane as it pools
        // it (detach). The stamp, the trace's id or 0 while pooled, is written last on bind and first on
        // detach, so a reader that reads the same stamp before and after the binding read it whole.
        Lane lane;
        Context ctx;
        Thread owner;
        AtomicInteger misuses; // of the trace it was last issued in; kept while pooled, for stale uses
        // The scope its children open in, as its lane's was when it was issued; a block's is the block itself.
        // Its strictness decides every misuse of it. Context.NONE's root while pooled.
        Trace scope;
        int depth;
        @SuppressWarnings("unused") private long stamp; // via STAMP
        Span link; // the next handle in its lane's issued list, or in its slot's pool
        int row;    // Lane.FRAME for a span without a row (cut off, or a folded or undrawn task), which has the next seven
        Name frame;
        int agg;    // its entry in the lane's aggregates; -1 cut off
        boolean folded; // a task folded for want of budget
        boolean hidden; // an undrawn task: only the totals read its entry
        int flags;  // flags set while open, kept where every occurrence of the aggregate has them
        long wait;  // the queue wait of a folded task while open; the duration once ended
        long time;  // the start

        Span(Lane lane, Context ctx, int depth) {
            this.lane = lane;
            this.ctx = ctx;
            this.owner = lane == null ? null : lane.owner;
            this.misuses = ctx.misuses;
            this.scope = lane == null ? ctx.root : lane.scope; // the root of Context.NONE: set by its Trace
            this.depth = depth;
            this.stamp = ctx.id;
        }

        /** Owner thread: issues this pooled handle to a span at depth {@code d} of {@code l}. */
        void bind(Lane l, int d) {
            Context c = l.ctx;
            lane = l;
            ctx = c;
            owner = l.owner;
            misuses = c.misuses;
            scope = l.scope;
            depth = d;
            folded = hidden = false;
            STAMP.setRelease(this, c.id);
        }

        /** The lane retiring: takes the handle off its trace before it is pooled; stale until the next bind. */
        void detach() {
            STAMP.setOpaque(this, 0L);
            VarHandle.storeStoreFence();
            lane = Lane.POOLED;
            ctx = Context.NONE;
            scope = Context.NONE.root;
        }

        /** Whether the trace of this handle is released and its lane retired, or the handle is pooled. Not {@link #NOOP}. */
        boolean stale() { return lane.retired() || stamp() != ctx.id; }

        /** The id of the trace the handle is issued in; 0 while it is pooled. */
        long stamp() { return (long) STAMP.getAcquire(this); }

        /** Counts a misuse of this handle in its trace, or in the trace it was last issued in; strict mode throws. */
        void misuse(String what) {
            misuses.incrementAndGet();
            if (scope.strict) throw new AssertionError("Tempo misuse: " + what);
        }

        /** Whether {@link #misuse} throws: so a caller builds a message that costs only for strict mode. */
        boolean misuseThrows() { return scope.strict; }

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

        /** The lane, for a child to open on top: null unless {@link #live()}; spans open above closed, healed. */
        private Lane top() {
            if (!live()) return null;
            Lane l = lane;
            if (l.depth - 1 != depth) l.healAbove(depth);
            return l;
        }

        /** Runs {@code body} inside a child span; a throwable flags the span failed and is rethrown unwrapped. */
        public <E extends Exception> void run(Name name, ThrowingRunnable<E> body) throws E { Tempo.run(span(name), body); }

        /** Like {@link #run(Name, ThrowingRunnable)}, the name looked up as for {@link Tempo#span(String)}. */
        public <E extends Exception> void run(String name, ThrowingRunnable<E> body) throws E { Tempo.run(span(name), body); }

        /** Like {@link #run(Name, ThrowingRunnable)} for a body with a result. */
        public <T, E extends Exception> T call(Name name, ThrowingSupplier<T, E> body) throws E { return Tempo.call(span(name), body); }

        /** Like {@link #call(Name, ThrowingSupplier)}, the name looked up as for {@link Tempo#span(String)}. */
        public <T, E extends Exception> T call(String name, ThrowingSupplier<T, E> body) throws E { return Tempo.call(span(name), body); }

        /**
         * Starts a phase of this span: a labelled section of its timeline, not a parent of anything. It ends
         * the open phase at the same instant; otherwise the time since the last boundary stays unphased.
         * The span's children may cross phase boundaries. A phase counts towards the totals of its name,
         * also on a span cut off, which draws none.
         */
        public Phase phase(Name name) { return phase(name, 0); }

        /** Like {@link #phase(Name)}, the name looked up as for {@link Tempo#span(String)}. */
        public Phase phase(String name) {
            if (lane == null) return Phase.NOOP;
            Name n = scope.nameOf(name);
            return phase(n, n != null && Name.overflowed(n, name) ? MISUSE : 0);
        }

        private Phase phase(Name name, int flags) {
            if (!live()) return Phase.NOOP;
            return name != null ? lane.phase(depth, name, flags) : lane.phase(depth, nullName(), MISUSE);
        }

        /** Ends the open phase now; no phase opens in its place. Without one open it does nothing. Returns this span. */
        public Span done() {
            if (live()) lane.done(depth, null, 0);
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
            if (live()) {
                if (name != null) lane.done(depth, name, 0);
                else lane.done(depth, nullName(), MISUSE);
            }
            return this;
        }

        /** Like {@link #done(Name)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span done(String name) {
            if (lane == null) return this;
            Name n = scope.nameOf(name);
            if (n == null) return done((Name) null);
            if (live()) lane.done(depth, n, Name.overflowed(n, name) ? MISUSE : 0);
            return this;
        }

        /** Like {@link #done(Name)}. */
        public Span lap(Name name) { return done(name); }

        /** Like {@link #done(String)}. */
        public Span lap(String name) { return done(name); }

        /** Measures the thread's CPU time until the span closes, if the trace measures CPU ({@link Options#cpu}). */
        public Span cpu() {
            if (live() && scope.measuresCpu() && (row != Lane.FRAME || agg >= 0)) lane.sampleCpu(depth); // a cut-off span draws none
            return this;
        }

        private Name nullName() {
            scope.misuse("null name");
            return Name.UNKNOWN;
        }

        /** Attaches a number to this span, also after it closed; ignored on a span cut off. */
        public Span set(Name key, long value) { return event(key, ATTR_LONG, value); }

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        public Span set(String key, long value) { return lane == null ? this : set(scope.nameOf(key), value); }

        public Span set(Name key, double value) { return event(key, ATTR_DOUBLE, Double.doubleToRawLongBits(value)); }

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        public Span set(String key, double value) { return lane == null ? this : set(scope.nameOf(key), value); }

        /** An attribute of kind {@code kind} with value bits {@code bits} on this span's row: {@link #set(Name, long)}. */
        private Span event(Name key, int kind, long bits) {
            if (owned() && row != Lane.FRAME && !lane.event(row, scope.attrKey(key) << KIND_BITS | kind, bits)) misuse(STALE);
            return this;
        }

        /**
         * Adds one occurrence of {@code name} lasting {@code nanos}, measured elsewhere, to the totals ({@link
         * Trace#total}) of the trace and of the block this span is in. Any thread, also after close.
         */
        public Span add(Name name, long nanos) {
            // Any thread, so it reads the binding between two reads of the stamp (see bind and detach).
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            Context c = ctx;
            AtomicInteger m = misuses;
            Trace sc = scope;
            VarHandle.loadLoadFence();
            if (l == null) return this;
            if (s != (long) STAMP.getOpaque(this) || s != c.id || l.retired()) {
                m.incrementAndGet(); // pooled handles are never strict
                if (sc.strict) throw new AssertionError("Tempo misuse: " + STALE);
                return this;
            }
            if (c.released) return this; // a task still running after release
            long v = Math.max(0, nanos);
            int id = sc.attrKey(name);
            if (sc.up == null) sc.totals().add(id, false, v);
            else Lane.add(c, sc, id, v);
            return this;
        }

        /** Like {@link #add(Name, long)}, the name looked up as for {@link Tempo#span(String)}. */
        public Span add(String name, long nanos) {
            if (lane == null) return this;
            return add(scope.nameOf(name), nanos);
        }

        /** Marks the span failed, also after close; ignored on a span cut off. */
        public Span fail() { return flag(FAILED); }

        /** Like {@link #fail()}; only the flag is recorded, not the throwable. */
        public Span fail(Throwable cause) { return flag(FAILED); }

        /** Marks the span cancelled or rejected, like {@link #fail()}. */
        public Span cancel() { return flag(CANCELLED); }

        /** Marks the span as a blocking wait (join, take, get). */
        public Span waiting() { return flag(WAIT); }

        private Span flag(int bits) {
            if (!owned()) return this;
            Lane l = lane;
            if (row != Lane.FRAME) {
                if (!l.flag(row, bits)) misuse(STALE);
            } else if (agg >= 0 && depth < l.depth && l.handles[depth] == this) {
                flags |= bits; // an open task frame: its aggregate shows what all occurrences had
            }
            return this;
        }

        /** Running time while open, the duration once closed. */
        public long elapsedNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            if (l == null || s != l.ctx.id) return 0; // pooled, or issued again while this read
            return r == Lane.FRAME ? l.frameElapsed(this) : l.elapsed(r);
        }

        /** The span's name; of a span cut off after it closed, the name of the latest at its depth. */
        @Override
        public Name name() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            Name f = frame;
            if (l == null || s != l.ctx.id) return null;
            if (r == Lane.FRAME) return l.ctx.released ? null : f;
            int id = l.nameIn(r);
            return id < 0 ? null : Name.byId(id);
        }

        /** The span's start, in nanoseconds from the trace's start; 0 for a span cut off once it closed. */
        @Override
        public long startNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            if (l == null || s != l.ctx.id) return 0;
            return r == Lane.FRAME ? l.frameStart(this) : l.startIn(r);
        }

        /** Whether this span records into a trace: not {@link #NOOP}, not pooled. */
        public boolean recording() {
            Lane l = lane;
            return l != null && l != Lane.POOLED;
        }

        /** Ends the span and any span still open above it (healed, misuse); closing a Trace again does nothing. */
        @Override
        public void close() {
            Lane l = lane;
            if (l != null && Thread.currentThread() == owner && depth < l.depth && l.handles[depth] == this) l.close(depth);
            else if (!(this instanceof Trace) || Thread.currentThread() != owner) live(); // counts the misuse
        }


        /** Owner thread and still open. */
        private boolean live() {
            Lane l = lane;
            if (Thread.currentThread() == owner && depth < l.depth && l.handles[depth] == this) return true;
            if (l != null) misuse(Thread.currentThread() != owner ? "span used on a foreign thread" : stale() ? STALE : "span used after close");
            return false;
        }

        /** Owner thread, and open or closed in a trace not released; else counts the misuse. */
        private boolean owned() {
            Lane l = lane;
            if (Thread.currentThread() != owner) {
                if (l != null) misuse("span used on a foreign thread");
                return false;
            }
            if (depth < l.depth && l.handles[depth] == this || !stale()) return true;
            misuse(STALE);
            return false;
        }
    }

    /**
     * A labelled section of a span's timeline, from {@link Span#phase}: it ends at the span's next phase,
     * at {@link #done()}, or when the span ends. It opens nothing; {@link #phase} and {@link #done()} on it
     * continue its span's sequence. {@link #set}, {@link #fail()} and {@link #label} apply to the phase
     * itself, also after it ended. Its handle is pooled as a span's is; the phases of a span cut off share
     * one handle per depth, count towards the totals and keep no attributes.
     */
    public static final class Phase extends Timing {
        private static final VarHandle STAMP = Handles.field(Phase.class, "stamp", long.class);

        /** The phase of {@link Tempo#NOOP}: records nothing; its {@link #done()} returns {@link Tempo#NOOP}. */
        public static final Phase NOOP = new Phase();

        // The binding, as for Span.
        Lane lane;
        Context ctx = Context.NONE;
        Thread owner;
        AtomicInteger misuses = Context.NONE.misuses;
        Span span; // the span this phase sections
        int row = Lane.FRAME; // FRAME: no row, a phase of a frame (a span cut off, a folded or undrawn task) or past the row cap
        @SuppressWarnings("unused") private long stamp; // via STAMP
        Phase link; // the next handle in its lane's issued list, or in its slot's pool

        Phase() {}

        /** Owner thread: issues this handle to phase row {@code r} (or FRAME) of {@code s}, open at depth {@code d} of {@code l}. */
        void bind(Lane l, Span s, int d, int r) {
            Context c = l.ctx;
            lane = l;
            ctx = c;
            owner = l.owner;
            misuses = c.misuses;
            span = s;
            row = r;
            STAMP.setRelease(this, c.id);
        }

        /** The lane retiring: takes the handle off its trace before it is pooled, as {@link Span#detach()}. */
        void detach() {
            STAMP.setOpaque(this, 0L);
            VarHandle.storeStoreFence();
            lane = Lane.POOLED;
            ctx = Context.NONE;
            span = null;
        }

        private boolean stale() { return lane.retired() || (long) STAMP.getAcquire(this) != ctx.id; }

        /** The scope of the span this phase sections, whose strictness and names it uses. */
        private Trace scope() {
            Span s = span;
            return s != null ? s.scope : ctx.root;
        }

        private void misuse(String what) {
            misuses.incrementAndGet();
            if (scope().strict) throw new AssertionError("Tempo misuse: " + what);
        }

        /** Owner thread and not stale; else counts the misuse. False for {@link #NOOP}. */
        private boolean owned() {
            if (lane == null) return false;
            if (Thread.currentThread() != owner) {
                misuse("phase used on a foreign thread");
                return false;
            }
            if (!stale()) return true;
            misuse(Span.STALE);
            return false;
        }

        /** The span this phase sections; {@link Tempo#NOOP} for {@link #NOOP} or a stale handle (misuse). */
        private Span span() {
            if (lane == null) return Tempo.NOOP;
            if (!stale()) return span;
            misuse(Span.STALE);
            return Tempo.NOOP;
        }

        /** Attaches a number to this phase, also after it ended; ignored on a phase without a row. */
        @Override public Phase set(Name key, long value) { return event(key, ATTR_LONG, value); }

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        @Override public Phase set(String key, long value) { return lane == null ? this : set(scope().nameOf(key), value); }

        @Override public Phase set(Name key, double value) { return event(key, ATTR_DOUBLE, Double.doubleToRawLongBits(value)); }

        /** An attribute of kind {@code kind} with value bits {@code bits} on this phase's row: {@link #set(Name, long)}. */
        private Phase event(Name key, int kind, long bits) {
            if (owned() && row != Lane.FRAME && !lane.event(row, scope().attrKey(key) << KIND_BITS | kind, bits)) misuse(Span.STALE);
            return this;
        }

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        @Override public Phase set(String key, double value) { return lane == null ? this : set(scope().nameOf(key), value); }

        /** Marks the phase failed, also after it ended. */
        @Override
        public Phase fail() {
            if (owned() && row != Lane.FRAME && !lane.flag(row, FAILED)) misuse(Span.STALE);
            return this;
        }

        /** Like {@link #fail()}; only the flag is recorded, not the throwable. */
        @Override public Phase fail(Throwable cause) { return fail(); }

        /** The text of this phase in the {@code Runtime} and {@code Server-Timing} headers; the last one holds. */
        public Phase label(String text) {
            if (!owned() || row == Lane.FRAME) return this;
            if (text == null) misuse("null label");
            else if (!lane.label(row, text)) misuse(Span.STALE);
            return this;
        }

        /** The span's next phase: {@link Span#phase(Name)}. */
        public Phase phase(Name name) { return span().phase(name); }

        /** The span's next phase: {@link Span#phase(String)}. */
        public Phase phase(String name) { return span().phase(name); }

        /** Ends the span's open phase: {@link Span#done()}. Returns the span. */
        public Span done() { return span().done(); }

        /** Like {@link #done()}. */
        public Span lap() { return span().done(); }

        /** {@link Span#done(Name)}. Returns the span. */
        public Span done(Name name) { return span().done(name); }

        /** {@link Span#done(String)}. Returns the span. */
        public Span done(String name) { return span().done(name); }

        /** Like {@link #done(Name)}. */
        public Span lap(Name name) { return span().done(name); }

        /** Like {@link #done(String)}. */
        public Span lap(String name) { return span().done(name); }

        /** Running time while open, the duration once ended; 0 for a phase without a row. */
        @Override
        public long elapsedNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            if (l == null || r == Lane.FRAME || s != l.ctx.id) return 0;
            return l.elapsed(r);
        }

        /** The phase's name; null for a phase without a row. */
        @Override
        public Name name() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            if (l == null || r == Lane.FRAME || s != l.ctx.id) return null;
            int id = l.nameIn(r);
            return id < 0 ? null : Name.byId(id);
        }

        /** The phase's start, in nanoseconds from the trace's start; 0 for a phase without a row. */
        @Override
        public long startNanos() {
            long s = (long) STAMP.getAcquire(this);
            Lane l = lane;
            int r = row;
            if (l == null || r == Lane.FRAME || s != l.ctx.id) return 0;
            return l.startIn(r);
        }
    }

    // ---------------------------------------------------------------------------------------------

    @FunctionalInterface
    public interface SpanVisitor {
        void visit(SpanView span);
    }

    /** Receives the labelled phases of a trace, see {@link Trace#forEachTop}. */
    @FunctionalInterface
    public interface TopVisitor {
        void visit(Name name, String label, long startNanos, long durationNanos);
    }

    /** Read-only view of one recorded span, reused across {@link SpanVisitor#visit} calls. */
    public static final class SpanView {
        Shape shape, subShape; // the span's lane; for a begun handoff the submitter's, whose attributes come first
        int row; // its row in subShape (for a handoff, the handoff row); -1 for an aggregate
        int id, parent, depth, flags, attrFrom, attrTo, subFrom, subTo;
        Name name;
        String label;
        long start, duration, wait, waitMax, cpu, count, min, max, extent, maxAt;
        long folded; // of count, the occurrences folded for want of budget
        boolean open, live, handoff, begun, aggregate, mixed;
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

        /** Duration, of an open span up to the walk's {@code now}; of a handoff its run; of an aggregate the sum. */
        public long durationNanos() { return duration; }

        /**
         * A summary row: the tasks of one name under one parent past the budget, from whichever threads
         * ran them, a {@link #handoff()} with queue waits. Its start is the first occurrence's, its flags those every occurrence has; it has no
         * attributes.
         */
        public boolean aggregate() { return aggregate; }

        /** Occurrences of an {@link #aggregate()}; 1 for a span. */
        public long count() { return count; }

        public long minNanos() { return min; }

        public long maxNanos() { return max; }

        /** Wall time from the first occurrence's start to the last one's end; a span's duration. */
        public long extentNanos() { return extent; }

        /** Start of the slowest occurrence, from {@link #startNanos()}; 0 for a span. */
        public long maxAtNanos() { return maxAt; }

        /** A {@link Task} drawn at its submit, {@link #startNanos()}: it waited, then ran on {@link #thread()}. */
        public boolean handoff() { return handoff; }

        /** A handoff whose task has not begun (yet): no thread ran it, nor cancelled it; for an aggregate, none. */
        public boolean neverStarted() { return handoff && !begun; }

        /** Queue wait of a handoff, submit to begin or cancel, counting on if it never started; an aggregate's sum. */
        public long waitNanos() { return wait; }

        /** The longest queue wait of an aggregate of handoffs; for a handoff its wait. */
        public long waitMaxNanos() { return waitMax; }

        public boolean open() { return open; }

        /** CPU time of the thread while the span ran, -1 if not measured ({@link Options#cpu}); an aggregate's sum. */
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

        /** The label of a phase ({@link Phase#label}), or {@code null}. */
        public String label() { return label; }

        /** The thread that ran the span (a handoff never started: the submitter's); null if {@link #mixedThreads()}. */
        public String thread() { return mixed ? null : shape.thread; }

        /** An aggregate whose occurrences ran on more than one thread. */
        public boolean mixedThreads() { return mixed; }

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
     * Like a span, it is counted in the totals of its name, with its queue wait, and drawn against the
     * budget: a record at its submit, with its run on the thread that ran it.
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
     * the task folded.
     */
    public static class Task extends Timing {
        // state: row << ROW | flag bits | NEW, BEGUN or ENDED (cancelled or rejected), with the state of the
        // Future of a TaskFuture in FUTURE. row: the task's record at the submit in lane; folded, ~ its TASKS
        // entry; UNDRAWN, the row in lane that spans inside it hang from, or -1.
        static final int NEW = 0, BEGUN = 1, ENDED = 2, STATES = 3, UNDRAWN = 1 << 2,
                FUTURE = 3, FUTURE_MASK = 7 << FUTURE, WAITERS = 1 << 6, QUIET = 1 << 7, ROW = 8;
        private static final VarHandle STATE = Handles.field(Task.class, "state", int.class);

        // Written by the submitting thread before the task is handed on; null lane: outside a trace.
        Lane lane;
        Name name;
        long submit;
        volatile int state;
        // The scope it was submitted in, the Trace of the innermost self-contained block or the trace's own
        // root, which it carries to the lane where it runs; a folded task takes its TASKS entry's (scope()).
        Trace scope;
        long wait;  // the queue wait, once it began or was cancelled; best effort off that thread

        /** A task of {@code name}, or of {@code text} looked up as for {@link Tempo#span(String)}. */
        Task(Name name, String text, int bits) { this(SLOT.get().current, name, text, bits); }

        /** A task submitted under the innermost open span of {@code l}, the calling thread's current lane. */
        Task(Lane l, Name name, String text, int bits) {
            if (l != null && !l.ctx.released) {
                l.submit(this, name, text, bits);
            } else {
                this.name = text != null ? Name.find(text) : name; // not added to the table outside a trace
                STATE.set(this, bits); // published with the task itself, so no fence
            }
        }

        /** Lane.submit: the record at the submit, in scope {@code scope}. */
        void init(Lane l, int row, int bits, long now, Trace scope) {
            lane = l;
            submit = now;
            this.scope = scope;
            STATE.set(this, row << ROW | bits);
        }

        /** The scope the task was submitted in, in a trace; of a folded one, its TASKS entry's. */
        Trace scope() {
            int s = state;
            return (s & UNDRAWN) != 0 || s >> ROW >= 0 ? scope : lane.taskScope(~(s >> ROW));
        }

        int row() { return state >> ROW; }

        boolean undrawn() { return (state & UNDRAWN) != 0; }

        boolean hasBody() { return false; }

        /** Neither begun nor cancelled (nor rejected) yet; any thread. */
        boolean waiting() { return (state & STATES) == NEW; }

        private void misuse(String what) {
            Lane l = lane;
            if (l != null) scope().misuse(what);
        }

        /**
         * Begins the task on the calling thread and returns its span, which the caller closes; {@code null}
         * if it was cancelled or rejected first, or began before (misuse), so the work is skipped; {@link
         * Tempo#NOOP} when nothing is recorded. On a thread already inside the trace (caller runs) the span is
         * a child of that thread's innermost open span, otherwise the root of the thread's lane.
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
            Lane l = lane;
            if (l == null) return NOOP;
            return l.ctx.released ? NOOP : record(true);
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
                Lane l = lane;
                if (l != null && !l.ctx.released) record(false);
            } finally {
                ended();
            }
            return true;
        }

        /** Called once a cancel or reject won the task. */
        void ended() {}

        /** Right after a begin or cancel won the task: the first clock read ends the queue wait, before lane setup. */
        private Span record(boolean run) {
            Context ctx = lane.ctx;
            long now = ctx.now(); // before the lane lookup: a thread's first task sets its lane up, which is run time
            wait = Math.max(0, now - submit);
            Lane l = laneHere(ctx);
            Span s = l == null ? null : l.task(this, run, now);
            if (s == null) ctx.lost(this, l == null);
            return s == null ? NOOP : s;
        }

        /** The calling thread's lane for the task: its current one in this trace, else an idle one, not the root's. */
        private Lane laneHere(Context ctx) {
            ThreadSlot slot = SLOT.get();
            Lane cur = slot.current;
            if (cur != null && cur.ctx == ctx) return cur;
            if (lane.owner == Thread.currentThread() && lane.depth == 0 && lane.id != 0) return lane;
            return slot.lane(ctx);
        }

        /** Attaches a number to the task's record at the submit; see {@link Task}. */
        public Task set(Name key, long value) { return event(key, ATTR_LONG, value); }

        /** Like {@link #set(Name, long)}, the key looked up as for {@link Tempo#span(String)}. */
        public Task set(String key, long value) {
            Lane l = lane;
            return l == null ? this : set(scope().nameOf(key), value);
        }

        public Task set(Name key, double value) { return event(key, ATTR_DOUBLE, Double.doubleToRawLongBits(value)); }

        /** Like {@link #set(Name, double)}, the key looked up as for {@link Tempo#span(String)}. */
        public Task set(String key, double value) {
            Lane l = lane;
            return l == null ? this : set(scope().nameOf(key), value);
        }

        private Task event(Name key, int kind, long value) {
            Lane l = lane;
            int s = state;
            if (atRecord(l, s) && !l.event(s >> ROW, scope().attrKey(key) << KIND_BITS | kind, value)) misuse(Span.STALE);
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
            if (l == null || (s & UNDRAWN) != 0 || s >> ROW < 0) return false; // nothing recorded at the submit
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
        public long startNanos() {
            Lane l = lane;
            return l == null || l.ctx.released ? 0 : submit;
        }

        /** The queue wait, {@link #waitNanos()}; the run is timed by the task's span. */
        @Override public long elapsedNanos() { return waitNanos(); }

        /** The queue wait: from the submit until now while waiting, until the begin or cancel once it came. */
        public long waitNanos() {
            Lane l = lane;
            if (l == null || l.ctx.released) return 0;
            return waiting() ? Math.max(0, l.ctx.now() - submit) : wait;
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
            finish(s, f, o);
            if (f == EXCEPTIONAL && (state & QUIET) == 0) throw Task.<RuntimeException>sneaky((Throwable) o);
        }

        /** Ends span {@code s} of the body, then completes the future with outcome {@code o}. */
        final void finish(Span s, int f, Object o) {
            try {
                if (future() >= CANCELLED) s.cancel(); // the future was cancelled while the body ran
                s.close();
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
            V v;
            try {
                v = body();
            } catch (Throwable t) {
                s.fail();
                finish(s, EXCEPTIONAL, t);
                throw t;
            }
            finish(s, NORMAL, v);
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
            try {
                return body == null ? null : body.get();
            } catch (Throwable t) {
                s.fail();
                throw t;
            } finally {
                s.close();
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
        private static final Base64.Encoder BASE64 = Base64.getUrlEncoder().withoutPadding();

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
            byte[] in = value.getBytes(StandardCharsets.ISO_8859_1), out = new byte[256];
            Deflater deflater = new Deflater(Deflater.BEST_COMPRESSION, true);
            int n = 0;
            try {
                deflater.setInput(in);
                deflater.finish();
                while (!deflater.finished()) {
                    if (n == out.length) out = Arrays.copyOf(out, 2 * n);
                    n += deflater.deflate(out, n, out.length - n);
                }
            } finally {
                deflater.end();
            }
            ByteBuffer z = BASE64.encode(ByteBuffer.wrap(out, 0, n));
            return base + "#t=z." + new String(z.array(), 0, z.remaining(), StandardCharsets.ISO_8859_1);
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
