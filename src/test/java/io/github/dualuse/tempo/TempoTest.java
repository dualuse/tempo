package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.CallableTask;
import io.github.dualuse.tempo.Tempo.RunnableTask;
import io.github.dualuse.tempo.Tempo.SupplierTask;
import io.github.dualuse.tempo.Tempo.Task;
import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static org.junit.jupiter.api.Assertions.*;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class TempoTest {

    static final Name SEARCH = Tempo.name("search"), DECODE = Tempo.name("decode"), RERANK = Tempo.name("rerank"),
            LOAD = Tempo.name("load"), MATCH = Tempo.name("match"), JOIN = Tempo.name("join"),
            BYTES = Tempo.name("bytes"), SCORE = Tempo.name("score");

    /** Manually advanced clock; starts away from zero so the epoch subtraction is exercised. */
    static final class Clock implements LongSupplier {
        volatile long t = 1_000_000_000L; // tasks on other threads read it; latches and futures order the writes

        @Override
        public long getAsLong() {
            return t;
        }

        void add(long nanos) {
            t += nanos;
        }
    }

    final Clock clock = new Clock();

    Options opts() {
        return new Options().clock(clock);
    }

    Options strict() {
        return opts().strict(true);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        assertNothingLeftOpen();
    }

    /**
     * Fails if a test left a span open on the thread, after closing it: a trace left open would make every
     * later trace on the thread join it, so one failure would fail every test after it.
     */
    static void assertNothingLeftOpen() {
        Span left = Tempo.current();
        for (int i = 0; i < 1000 && Tempo.current() != NOOP; i++) Tempo.current().close();
        assertSame(NOOP, left, "a test left a span open on the test thread");
    }

    /**
     * One line per span: indent, name, start+duration, the flags that are set, for a handoff its queue
     * wait, the thread where it differs from the root's, and the attributes.
     */
    static String tree(Trace t) {
        return tree(t::forEachSpan);
    }

    static String tree(Tempo.Snapshot s) {
        return tree(s::forEachSpan);
    }

    static String tree(Kept k) {
        return tree(k::forEachSpan);
    }

    static String tree(Consumer<Tempo.SpanVisitor> spans) {
        StringBuilder b = new StringBuilder();
        String[] rootThread = {null};
        spans.accept(s -> {
            if (rootThread[0] == null) rootThread[0] = s.thread();
            b.append("  ".repeat(s.depth())).append(s.name()).append(' ').append(s.startNanos()).append('+').append(s.durationNanos());
            if (s.phase()) b.append(" phase");
            if (s.open()) b.append(" open");
            if (s.failed()) b.append(" failed");
            if (s.cancelled()) b.append(" cancelled");
            if (s.waiting()) b.append(" waiting");
            if (s.healed()) b.append(" healed");
            if (s.misuse()) b.append(" misuse");
            if (s.handoff()) b.append(" handoff~").append(s.waitNanos());
            if (s.neverStarted()) b.append(" unstarted");
            if (!s.thread().equals(rootThread[0])) b.append(" @").append(s.thread());
            for (int i = 0; i < s.attributes(); i++) {
                b.append(' ').append(s.attributeKey(i)).append('=');
                if (s.attributeIsDouble(i)) b.append(s.doubleAttribute(i));
                else b.append(s.longAttribute(i));
            }
            b.append('\n');
        });
        return b.toString();
    }

    static String lines(String... lines) {
        return String.join("\n", lines) + "\n";
    }

    static Throwable onOtherThread(Runnable r) throws InterruptedException {
        return onThread("other", r);
    }

    static Throwable onThread(String name, Runnable r) throws InterruptedException {
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                r.run();
            } catch (Throwable e) {
                thrown.set(e);
            }
        }, name);
        t.start();
        t.join();
        return thrown.get();
    }

    // ---- names --------------------------------------------------------------------------------------

    @Test
    void namesAreInterned() {
        assertSame(SEARCH, Tempo.name("search"));
        assertNotSame(SEARCH, DECODE);
        assertEquals("search", SEARCH.toString());
        assertEquals("?", Tempo.name(null).toString());
        assertSame(Tempo.name("?"), Tempo.name(null));
        assertEquals("", Tempo.name("").toString()); // the name of unnamed spans
        assertNotSame(Tempo.name(null), Tempo.name(""));
    }

    // ---- spans and nesting ----------------------------------------------------------------------------

    @Test
    void rootSpanHasExactDuration() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        clock.add(250);
        assertEquals(250, t.elapsedNanos());
        t.close();
        clock.add(1000);
        assertEquals(250, tKept.elapsedNanos());
        assertEquals(lines("search 0+250"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void nestedSpansHaveExactStartsAndDurations() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            clock.add(10);
            try (Span d = root.span(DECODE)) {
                clock.add(5);
                try (Span l = d.span(LOAD)) {
                    clock.add(20);
                }
                clock.add(3);
            }
            clock.add(7);
            try (Span r = root.span(RERANK)) {
                clock.add(40);
            }
            clock.add(1);
            t.close();
            assertEquals(lines(
                    "search 0+86",
                    "  decode 10+28",
                    "    load 15+20",
                    "  rerank 45+40"), tree(tKept));
        }
    }

    @Test
    void forEachSpanReportsIdsParentsAndThread() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            root.span(DECODE).span(LOAD).close();
            Tempo.span(RERANK).close(); // lands under the still-open decode
            List<String> seen = new ArrayList<>();
            t.close();
            tKept.forEachSpan(s -> seen.add(s.id() + "<" + s.parent() + ":" + s.name() + "@" + s.thread()));
            String th = Thread.currentThread().getName();
            assertEquals(List.of("0<-1:search@" + th, "1<0:decode@" + th, "2<1:load@" + th, "3<1:rerank@" + th), seen);
        }
    }

    @Test
    void staticSpansOpenUnderTheInnermostOpenSpan() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            try (Span a = Tempo.span(DECODE)) {
                clock.add(1);
                Tempo.span(LOAD).close();
                Tempo.span(MATCH).close();
                clock.add(1);
            }
            assertSame(t, Tempo.current());
            t.close();
            assertEquals(lines(
                    "search 0+2",
                    "  decode 0+2",
                    "    load 1+0",
                    "    match 1+0"), tree(tKept));
            assertEquals(1, tKept.total(MATCH).count());
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void aSpanThatIsNotTheInnermostClosesWhatIsAboveItBeforeItOpensAChild() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span d = t.span(DECODE);
            d.span(LOAD);
            clock.add(1);
            t.span(RERANK).close(); // closes load and decode, healed, then opens under the trace
            assertEquals(1, t.misuses());
            d.close(); // already closed
            assertEquals(2, t.misuses());
            t.close();
            assertEquals(lines(
                    "search 0+1",
                    "  decode 0+1 healed",
                    "    load 0+1 healed",
                    "  rerank 1+0"), tree(tKept));
        }
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Span d = t.span(DECODE);
            AssertionError e = assertThrows(AssertionError.class, () -> t.span(LOAD));
            assertEquals("Tempo misuse: span opened under a span that is not the innermost", e.getMessage());
            assertFalse(d.recording() && d.elapsedNanos() < 0);
        }
    }

    @Test
    void aSpanWithAnOpenPhaseIsTheInnermost() {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Kept tKept = Kept.of(t);
            t.phase(DECODE);
            t.span(LOAD).close(); // a child of the span, beside the phase
            t.close();
            assertEquals(lines("search 0+0", "  decode 0+0 phase", "  load 0+0"), tree(tKept));
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void openSpansRenderAsOpenAtOneNow() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            clock.add(10);
            Span d = t.span(DECODE);
            clock.add(30);
            assertEquals(30, d.elapsedNanos());
            assertEquals(lines(
                    "search 0+40 open",
                    "  decode 10+30 open"), tree(t));
            d.close();
            clock.add(5);
            assertEquals(30, d.elapsedNanos());
        }
    }

    @Test
    void spansOfARecordingLaneAreMarkedLive() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.span(DECODE).close();
        List<Boolean> live = new ArrayList<>();
        t.forEachSpan(s -> live.add(s.live()));
        assertEquals(List.of(true, true), live);
        t.close();
        t.fail(); // a late annotation leaves the lane idle again
        live.clear();
        tKept.forEachSpan(s -> live.add(s.live()));
        assertEquals(List.of(false, false), live);
    }

    @Test
    void elapsedOfNoopIsZero() {
        assertEquals(0, NOOP.elapsedNanos());
        assertFalse(NOOP.recording());
    }

    @Test
    void stringNamesAreLookedUp() {
        try (Trace t = Tempo.trace("GET /search", opts())) {
            Kept tKept = Kept.of(t);
            t.span("decode").set("bytes", 3L).set("score", 0.5).close();
            Tempo.span("load").close();
            t.span("match").close();
            Tempo.span("match").close();
            t.span("score").close();
            Tempo.span("score").close();
            Tempo.run("join", () -> clock.add(2));
            assertEquals(4, (int) Tempo.call("join", () -> 4));
            t.run("join", () -> { });
            assertEquals(5, (int) t.call("join", () -> 5));
            t.phase("rerank").done("rerank");
            t.add("rerank", 7);
            t.close();
            assertEquals(lines(
                    "GET /search 0+2",
                    "  decode 0+0 bytes=3 score=0.5",
                    "  load 0+0",
                    "  match 0+0",
                    "  match 0+0",
                    "  score 0+0",
                    "  score 0+0",
                    "  join 0+2",
                    "  join 2+0",
                    "  join 2+0",
                    "  join 2+0",
                    "  rerank 2+0 phase"), tree(tKept));
            assertSame(tKept.total(MATCH).count(), tKept.total("match").count());
            assertEquals(2, tKept.total("rerank").count());
            assertEquals(7, tKept.total("rerank").sum());
            assertEquals(0, tKept.total("never-interned-anywhere").count());
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void stringNamesPastTheCapMapToOtherAsMisuse() {
        int cap = Tempo.Name.capDynamic(1); // one more name from a string, then the table is full
        try {
            try (Trace t = Tempo.trace(SEARCH, opts())) {
                Kept tKept = Kept.of(t);
                Tempo.span("cap-first").close();     // the one that still fits
                t.span("cap-overflow").close();
                assertEquals(1, t.misuses());
                Tempo.span("cap-overflow").set("cap-key", 1L).close();
                assertEquals(3, t.misuses());
                Tempo.span("cap-first").close();     // interned before the cap: still itself
                Tempo.span("<other>").close();       // the name itself is no misuse
                assertEquals(3, t.misuses());
                t.close();
                assertEquals(lines(
                        "search 0+0",
                        "  cap-first 0+0",
                        "  <other> 0+0 misuse",
                        "  <other> 0+0 misuse <other>=1",
                        "  cap-first 0+0",
                        "  <other> 0+0"), tree(tKept));
            }
            Trace t = Tempo.trace(SEARCH, strict());
            Kept tKept = Kept.of(t);
            AssertionError e = assertThrows(AssertionError.class, () -> t.span("cap-overflow-strict"));
            assertEquals("Tempo misuse: name table full: 4096 names from strings", e.getMessage());
            t.close();
            assertEquals(lines("search 0+0"), tree(tKept));
        } finally {
            Tempo.Name.restoreCap(cap);
        }
    }

    @Test
    void outsideATraceEverySpanIsTheNoop() {
        Name outside = Tempo.name("outside");
        assertSame(NOOP, Tempo.span(outside));
        assertSame(NOOP, Tempo.span("outside-never-interned"));
        assertNull(Tempo.Name.find("outside-never-interned")); // not looked up, not added
        assertFalse(NOOP.recording());
        assertSame(NOOP, Tempo.current());
        NOOP.set(BYTES, 1).fail().phase(LOAD).done(LOAD);   // nothing to record: no-ops
        NOOP.add(outside, 42);
        assertSame(NOOP, Tempo.task(LOAD).tryBegin());      // nothing to time
        Tempo.run(outside, () -> { });
        assertSame(NOOP, Tempo.current());
    }

    @Test
    void anUnnamedSpanHasTheEmptyName() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            try (Span s = Tempo.span()) {
                s.phase(DECODE);
                t.close();
            }
            int[] n = {0};
            tKept.forEachSpan(v -> {
                if (v.depth() == 1) {
                    assertEquals("", v.name().toString());
                    n[0]++;
                }
            });
            assertEquals(1, n[0]);
            assertTrue(tKept.toHeader().contains(";N=search::decode;"), tKept.toHeader()); // the empty name
            assertEquals(2, tKept.misuses()); // the close of the trace healed the unnamed span, which then closed again
        }
    }

    // ---- misuse, non-strict -------------------------------------------------------------------------

    @Test
    void closingAParentHealsOpenChildren() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span d = t.span(DECODE);
            Span l = d.span(LOAD);
            clock.add(8);
            d.close();
            assertEquals(1, t.misuses());
            l.close(); // already healed
            assertEquals(2, t.misuses());
            t.close();
            assertEquals(lines(
                    "search 0+8",
                    "  decode 0+8",
                    "    load 0+8 healed"), tree(tKept));
        }
    }

    @Test
    void doubleCloseIsCountedAndChangesNothing() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span d = t.span(DECODE);
            clock.add(4);
            d.close();
            clock.add(4);
            d.close();
            assertEquals(1, t.misuses());
            t.close();
            t.close(); // a trace closes idempotently
            assertEquals(1, tKept.misuses());
            assertEquals(lines("search 0+8", "  decode 0+4"), tree(tKept));
        }
    }

    @Test
    void useAfterCloseReturnsNoop() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span d = t.span(DECODE);
            d.close();
            assertSame(NOOP, d.span(LOAD));
            assertEquals(1, t.misuses());
            t.close();
            assertSame(NOOP, t.span(LOAD));
            assertEquals(2, tKept.misuses());
            assertEquals(lines("search 0+0", "  decode 0+0"), tree(tKept));
        }
    }

    @Test
    void closingTheTraceHealsForgottenSpans() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.span(DECODE);
        clock.add(3);
        t.close();
        assertEquals(1, tKept.misuses());
        assertEquals(lines("search 0+3", "  decode 0+3 healed"), tree(tKept));
    }

    @Test
    void foreignThreadCallsAreIgnoredAndCounted() throws Exception {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span d = t.span(DECODE);
            AtomicReference<Span> child = new AtomicReference<>();
            assertNull(onOtherThread(() -> {
                d.close();
                child.set(d.span(LOAD));
                d.set(BYTES, 1).fail();
            }));
            assertSame(NOOP, child.get());
            assertEquals(4, t.misuses());
            clock.add(6);
            t.close(); // the owner heals the row the foreign thread failed to close
            assertEquals(5, tKept.misuses());
            assertEquals(lines("search 0+6", "  decode 0+6 healed"), tree(tKept));
        }
    }

    @Test
    void foreignThreadCannotCloseTheTrace() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        assertNull(onOtherThread(t::close));
        assertEquals(1, t.misuses());
        clock.add(2);
        t.close();
        assertEquals(lines("search 0+2"), tree(tKept));
    }

    @Test
    void nullNamesBecomeQuestionMarkAndEmptyOnesNameUnnamedSpans() {
        Trace t = Tempo.trace((Name) null, opts());
        Kept tKept = Kept.of(t);
        Span root = t;
        root.span((Name) null).close();
        root.span((String) null).close();
        root.span(Tempo.name("?")).close(); // an interned "?" is a legitimate name
        root.span("").close();              // unnamed, not misuse
        root.span().close();
        root.set((Name) null, 1);
        t.close();
        assertEquals(4, tKept.misuses());
        assertEquals(lines(
                "? 0+0 misuse ?=1",
                "  ? 0+0 misuse",
                "  ? 0+0 misuse",
                "  ? 0+0",
                "   0+0",
                "   0+0"), tree(tKept));
    }

    /**
     * A span or task opened while 35 records are open on the thread is dropped: not drawn, not cut off, and not
     * in the totals, but for the task's queue wait (the depth cap, the documented exception to exact totals).
     */
    @Test
    void depthIsCappedAt35() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span s = t;
            for (int d = 1; d < 35; d++) s = s.span(LOAD);
            assertTrue(s.recording());
            clock.add(1);
            assertSame(NOOP, s.span(MATCH));
            Task k = Tempo.task(MATCH); // its submit is a row under the 35th record
            clock.add(2);
            assertSame(NOOP, k.tryBegin()); // caller runs, at the cap
            assertEquals(2, t.dropped());
            assertEquals(0, t.misuses());
            Tempo.Total m = t.total(MATCH);
            assertEquals(0, m.count());
            assertEquals(2, m.waitSum());
            assertEquals(0, t.cutOff());
            t.close();
            assertEquals(34, tKept.total(LOAD).count());
            int[] spans = {0}, maxDepth = {0};
            tKept.forEachSpan(v -> {
                spans[0]++;
                maxDepth[0] = Math.max(maxDepth[0], v.depth());
            });
            assertEquals(35, spans[0]); // the root and 34 loads
            assertEquals(34, maxDepth[0]);
            assertEquals(1, tKept.misuses()); // one close healed the 34 open spans
        }
    }

    /**
     * A lane grows past the 64 chunks of 256 rows its directories start with: 50,000 spans with an
     * attribute each are 50,001 rows and 50,000 events, all drawn and counted, and the header keeps its
     * limit. Closed, its chunks go back to the pools, and a second trace on the thread takes the same lane,
     * with the same directories, and the same chunks again.
     */
    @Test
    void aLaneGrowsPastItsFirstChunks() {
        int n = 50_000, chunks = (n + 1 + Tempo.Lane.MASK) >>> Tempo.Lane.CHUNK_BITS; // 196 of rows, as of events
        int rowsBefore = Tempo.ROW_POOL.size(), eventsBefore = Tempo.EVENT_POOL.size();
        Trace t = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
        long sum = record(t, n, false);
        Tempo.Lane lane = t.ctx().lanesById()[0];
        assertEquals((long) (n + 1) << 32 | n, lane.committed());
        assertTrue(lane.rows.length > Tempo.Lane.CHUNKS && lane.events.length > Tempo.Lane.CHUNKS);
        assertEquals(0, t.dropped() + t.cutOff() + t.misuses());
        assertEquals(new Tempo.Total(n, sum, 1000, 7000, 0, 0).toString(), t.total(LOAD).toString());
        assertEquals(t.total(LOAD).toString(), t.snapshot().total(LOAD).toString());
        long[] seen = {0, 0, 0}; // spans, of them load, their attributes
        t.forEachSpan(v -> {
            seen[0]++;
            if (v.name() == LOAD) {
                seen[1]++;
                seen[2] += v.longAttribute(0);
            }
        });
        assertArrayEquals(new long[] {n + 1, n, (long) n * (n - 1) / 2}, seen);
        String h = t.toHeader();
        assertTrue(h.length() <= 3000, h);
        assertFalse((Boolean) WireDecoder.decode(h).get("truncated"), h);

        Tempo.Rows[] rowDirectory = lane.rows;
        Tempo.Events[] eventDirectory = lane.events;
        Set<Object> rowChunks = identities(rowDirectory), eventChunks = identities(eventDirectory);
        assertEquals(chunks, rowChunks.size());
        assertEquals(chunks, eventChunks.size());
        t.close();
        assertTrue(lane.retired());
        assertEquals(Math.max(rowsBefore, chunks), Tempo.ROW_POOL.size());
        assertEquals(Math.max(eventsBefore, chunks), Tempo.EVENT_POOL.size());

        Trace second = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
        assertEquals(sum, record(second, n, false));
        Tempo.Lane again = second.ctx().lanesById()[0];
        assertSame(lane, again); // the thread's pooled lane, with its directories
        assertSame(rowDirectory, again.rows);
        assertSame(eventDirectory, again.events);
        assertEquals(rowChunks, identities(again.rows));
        assertEquals(eventChunks, identities(again.events));
        assertEquals(new Tempo.Total(n, sum, 1000, 7000, 0, 0).toString(), second.total(LOAD).toString());
        second.close();
    }

    /** Records {@code n} load spans of 1 to 7 µs with attribute {@code bytes=i} in {@code t} and closes it; their sum. */
    private long record(Trace t, int n) { return record(t, n, true); }

    /** {@link #record(Trace, int)}, closing {@code t} only if {@code close}. */
    private long record(Trace t, int n, boolean close) {
        long sum = 0;
        for (int i = 0; i < n; i++) {
            Span s = t.span(LOAD).set(BYTES, i);
            long d = 1000 * (1 + i % 7);
            clock.add(d);
            sum += d;
            s.close();
        }
        if (close) t.close();
        return sum;
    }

    /** The chunks of a directory, by identity. */
    private static Set<Object> identities(Object[] directory) {
        Set<Object> s = Collections.newSetFromMap(new IdentityHashMap<>());
        for (Object c : directory) if (c != null) s.add(c);
        return s;
    }

    // ---- misuse, strict -------------------------------------------------------------------------------

    @Test
    void strictThrowsOnDoubleClose() {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Span d = t.span(DECODE);
            d.close();
            AssertionError e = assertThrows(AssertionError.class, d::close);
            assertEquals("Tempo misuse: span used after close", e.getMessage());
            assertEquals(1, t.misuses());
        }
    }

    @Test
    void strictThrowsOnOutOfOrderCloseAfterHealing() {
        Trace t = Tempo.trace(SEARCH, strict());
        Kept tKept = Kept.of(t);
        Span d = t.span(DECODE);
        d.span(LOAD);
        clock.add(5);
        assertThrows(AssertionError.class, d::close);
        t.close();
        assertEquals(lines("search 0+5", "  decode 0+5", "    load 0+5 healed"), tree(tKept));
    }

    @Test
    void strictThrowsOnNullNamesBeforeRecording() {
        Trace t = Tempo.trace(SEARCH, strict());
        Kept tKept = Kept.of(t);
        assertThrows(AssertionError.class, () -> t.span((Name) null));
        assertThrows(AssertionError.class, () -> t.span((String) null));
        assertThrows(AssertionError.class, () -> t.set((Name) null, 1L));
        assertThrows(AssertionError.class, () -> Tempo.trace((Name) null, strict())); // nested: t is strict
        t.close();
        assertEquals(lines("search 0+0"), tree(tKept));
    }

    @Test
    void strictThrowsOnTheForeignThread() throws Exception {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Throwable e = onOtherThread(() -> t.span(DECODE));
            assertTrue(e instanceof AssertionError);
            assertEquals("Tempo misuse: span used on a foreign thread", e.getMessage());
        }
    }

    @Test
    void strictStaysSilentOnCorrectUse() {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            t.run(DECODE, () -> Tempo.span(LOAD).set(BYTES, 3).close());
            t.span(MATCH).fail().close();
            assertEquals(0, t.misuses());
        }
    }

    /**
     * Spans cut off share one handle per depth, as documented; strict mode has none to share: a span past
     * the limit throws there.
     */
    @Test
    void cutOffSpansShareAHandlePerDepthAndStrictModeHasNone() {
        try (Trace t = Tempo.trace(SEARCH, opts().limit(0))) {
            Span a = Tempo.span(LOAD);
            a.close();
            Span b = Tempo.span(DECODE);
            assertSame(a, b);
            b.close();
        }
        try (Trace t = Tempo.trace(SEARCH, strict().limit(0))) {
            AssertionError e = assertThrows(AssertionError.class, () -> Tempo.span(LOAD));
            assertEquals("Tempo misuse: a record past the limit of 0 rows", e.getMessage());
            assertSame(t, Tempo.current());
        }
    }

    // ---- attributes and flags -------------------------------------------------------------------------

    @Test
    void attributesKeepTypeValueAndOrder() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            try (Span l = root.span(LOAD)) {
                l.set(BYTES, 48213L).set(SCORE, 0.83).set(BYTES, -1L);
            }
            root.set(SCORE, -0.0).set(BYTES, Long.MAX_VALUE);
            t.close();
            assertEquals(lines(
                    "search 0+0 score=-0.0 bytes=9223372036854775807",
                    "  load 0+0 bytes=48213 score=0.83 bytes=-1"), tree(tKept));
            tKept.forEachSpan(v -> {
                if (v.depth() == 1) {
                    assertEquals(0.83, v.doubleAttribute(1));
                    assertEquals(0, v.longAttribute(1));
                    assertEquals(48213.0, v.doubleAttribute(0));
                    assertThrows(IndexOutOfBoundsException.class, () -> v.attributeKey(3));
                }
            });
        }
    }

    @Test
    void flagsAreRecorded() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            root.span(DECODE).fail().close();
            root.span(LOAD).fail(new IOException("gone")).close();
            root.span(MATCH).cancel().close();
            try (Span j = root.span(JOIN).waiting()) {
                clock.add(9);
            }
            t.close();
            assertEquals(lines(
                    "search 0+9",
                    "  decode 0+0 failed",
                    "  load 0+0 failed",
                    "  match 0+0 cancelled",
                    "  join 0+9 waiting"), tree(tKept));
        }
    }

    /** {@code set} and {@code fail} after close are stale: ignored and counted; the span keeps what it had. */
    @Test
    void annotationsAfterCloseAreIgnoredAndCounted() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span d = t.span(DECODE);
        try (d) {
            d.set(BYTES, 7);
            throw new IllegalStateException("bad input");
        } catch (IllegalStateException e) {
            d.fail(e).set(BYTES, 8);   // after close: two misuses, nothing recorded
        }
        t.close();
        t.fail().set(SCORE, 1.5);      // the trace has closed too
        assertEquals(4, tKept.misuses());
        assertEquals(lines("search 0+0", "  decode 0+0 bytes=7"), tree(tKept));
        t.fail();
        assertEquals(5, tKept.misuses());
    }

    // ---- handles ------------------------------------------------------------------------------------

    /**
     * Each depth has one handle, recycled at close: the next span at the same depth takes it again, so a
     * call through a variable kept past its close lands on the new span, undetected. Before the depth
     * opens again the call is stale: ignored and counted.
     */
    @Test
    void oneHandlePerDepthIsRecycledAtClose() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span d = t.span(DECODE);
        Span m = d.span(MATCH);
        assertNotSame(d, m);             // another depth, another handle
        m.close();
        d.close();
        d.set(BYTES, 1);                 // stale: ignored, counted
        assertEquals(1, t.misuses());
        Span l = t.span(LOAD);           // the next span at depth 1
        assertSame(d, l);
        assertSame(m, l.span(JOIN));     // and at depth 2
        Tempo.current().close();
        d.set(BYTES, 2);                 // d is load now: the call lands there, undetected
        l.close();
        t.close();
        assertEquals(lines("search 0+0", "  decode 0+0", "    match 0+0", "  load 0+0 bytes=2", "    join 0+0"), tree(tKept));
        assertEquals(1, tKept.misuses());
    }

    /** {@code add} and {@code elapsedNanos} work after close, on any thread, until the depth opens again. */
    @Test
    void addAndElapsedWorkAfterCloseUntilTheDepthOpensAgain() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Span d = t.span(DECODE);
        clock.add(3);
        d.close();
        clock.add(5);
        d.add(MATCH, 4);
        assertNull(onThread("adder", () -> d.add(MATCH, 6)));
        assertEquals(3, d.elapsedNanos());
        assertEquals(2, t.total(MATCH).count());
        assertEquals(10, t.total(MATCH).sum());
        try (Span l = t.span(LOAD)) {    // depth 1 again: d is load's handle now
            clock.add(1);
            assertEquals(1, d.elapsedNanos());
        }
        assertEquals(0, t.misuses());
        t.close();
    }

    /**
     * A handle whose trace was released belongs to a retired lane: every call through it is ignored and
     * counted as misuse in the released trace, also when another thread released it, and also for a call
     * from another thread.
     */
    @Test
    void aHandleUsedAfterReleaseIsIgnoredAndCountedAsMisuse() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t.span(DECODE);
        clock.add(3);
        s.close();
        t.close(); // the trace's lanes retire
        assertTrue(s.lane.retired());
        assertEquals(0, tKept.misuses());

        s.set(BYTES, 1).set(SCORE, 0.5).fail().cancel().waiting().add(MATCH, 5);
        assertSame(NOOP, s.span(LOAD));
        assertSame(NOOP, s.span("load"));
        assertSame(s, s.phase(RERANK));
        assertSame(s, s.done(RERANK));
        s.close();
        assertEquals(11, tKept.misuses());
        assertNull(onThread("other", () -> s.add(MATCH, 5)));
        assertEquals(12, tKept.misuses());
        assertEquals(0, s.elapsedNanos());
        assertFalse(s.recording());
        assertEquals(12, tKept.misuses());   // reads of a span are not misuse
        assertEquals("", tree(t));           // a read of the closed trace is
        assertEquals(13, tKept.misuses());
    }

    /**
     * Strict mode lends every span a handle of its own until its trace closes: a stale call through one
     * always throws, in its trace and after its close. The close gives the lent handles back to the pooled
     * lane, so the thread's next trace lends them again: from then on a call through one kept past its trace
     * acts on that trace's span, undetected, as a recycled handle does outside strict mode.
     */
    @Test
    void strictModeLendsEachSpanItsOwnHandleAndThrowsOnEveryStaleCall() throws Exception {
        assertNull(onThread("strict", () -> {
            Trace t = Tempo.trace(SEARCH, strict());
            Kept tKept = Kept.of(t);
            Span a = t.span(DECODE), b = a.span(LOAD);
            b.close();
            Span c = a.span(MATCH);      // depth 2 again: another handle
            assertNotSame(b, c);
            AssertionError closed = assertThrows(AssertionError.class, () -> b.set(BYTES, 1));
            assertEquals("Tempo misuse: span used after close", closed.getMessage());
            c.close();
            a.close();
            t.close();
            for (Runnable stale : new Runnable[] {
                    () -> a.set(BYTES, 1), () -> a.set(SCORE, 0.5), b::fail, b::cancel, b::waiting,
                    () -> a.add(MATCH, 1), () -> a.span(LOAD), () -> a.span("load"),
                    () -> a.phase(RERANK), () -> a.done(RERANK), a::close}) {
                AssertionError e = assertThrows(AssertionError.class, stale::run);
                assertTrue(e.getMessage().contains("closed"), e.getMessage());
            }
            assertEquals(12, tKept.misuses());
            assertThrows(AssertionError.class, () -> c.set(BYTES, 1)); // still, before the next trace
            Trace u = Tempo.trace(RERANK, strict()); // the thread's pooled context, lane and handles: a, b, c lent again
            Kept uKept = Kept.of(u);
            Span x = u.span(DECODE), y = x.span(LOAD);
            assertNotSame(x, y);
            y.close();
            x.close();
            u.close();
            assertEquals(0, uKept.misuses());
            assertEquals(lines("rerank 0+0", "  decode 0+0", "    load 0+0"), tree(uKept));
        }));
    }

    /** A strict lane takes its lent handles back as it retires, as spare ones for its next records. */
    @Test
    void aStrictLaneTakesItsLentHandlesBackAsItRetires() {
        Tempo.Context ctx = new Tempo.Context(strict());
        Tempo.Lane lane = ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
        lane.openRoot(SEARCH, 0, -1);
        Span a = lane.openSpan(DECODE, 0);
        lane.close(1);
        Span b = lane.openSpan(LOAD, 0);
        assertNotSame(a, b);
        lane.close(1);
        lane.close(0);
        assertTrue(lane.retired());
        assertEquals(3, lane.spares()); // the root's, a and b
    }

    /**
     * Spans cut off write no row and take their depth's handle like recorded ones: the next span at that
     * depth, recorded or cut off, has the same handle.
     */
    @Test
    void cutOffSpansTakeTheirDepthsHandle() throws Exception {
        assertNull(onThread("frames", () -> {
            Trace t = Tempo.trace(SEARCH, opts().limit(1));
            Kept tKept = Kept.of(t);
            Span r = t.span(RERANK);     // recorded
            r.close();
            Span f = t.span(LOAD);       // cut off, at the same depth: the same handle
            assertSame(r, f);
            Span g = f.span(MATCH);      // depth 2: a handle of its own depth
            assertNotSame(f, g);
            g.close();
            f.close();
            Span h = t.span(DECODE);     // depth 1 again: the same handle
            assertSame(f, h);
            assertSame(g, h.span(JOIN));
            Tempo.current().close();
            h.close();
            t.close();
            assertEquals(lines(
                    "search 0+0",
                    "  rerank 0+0"), tree(tKept));
            assertEquals(4, tKept.cutOff());

            Trace u = Tempo.trace(SEARCH, opts().limit(0)); // cut-off spans share their depth's handle
            Span v = u.span(LOAD);
            Kept uKept = Kept.of(u);
            v.close();
            assertSame(v, u.span(DECODE));
            Tempo.current().close();
            u.close();
            assertEquals(1, uKept.total(LOAD).count());
            assertEquals(1, uKept.total(DECODE).count());

            f.fail();                    // stale: counted
            assertEquals(1, tKept.misuses());
        }));
    }

    /**
     * A span cut off past the limit has no row, so it keeps no attributes and no flags while open, without
     * misuse; after close, as for any span, a call is misuse.
     */
    @Test
    void aCutOffSpanTakesNoFlagsAndNoAttributes() {
        Trace t = Tempo.trace(SEARCH, opts().limit(0));
        Kept tKept = Kept.of(t);
        Span open = t.span(LOAD);
        open.fail().set(BYTES, 7);
        open.close();
        assertEquals(0, t.misuses());
        Span late = t.span(DECODE);
        late.close();
        late.fail();
        t.close();
        assertEquals(1, tKept.misuses());
        assertEquals(lines("search 0+0"), tree(tKept));
        assertEquals(1, tKept.total(LOAD).count());
        assertEquals(1, tKept.total(DECODE).count());
    }

    // ---- phases -----------------------------------------------------------------------------------------

    @Test
    void phasesSectionTheSpanAndParentNothing() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        clock.add(5);
        assertSame(s, s.phase(DECODE));
        clock.add(10);
        try (Span l = s.span(LOAD)) {
            clock.add(4);
        }
        Span j = s.span(JOIN);       // crosses the next boundary
        clock.add(1);
        s.phase(RERANK);             // one clock read ends decode and starts rerank
        clock.add(5);
        j.close();
        clock.add(25);
        s.span(MATCH).close();
        clock.add(10);
        t.close(); // ends the open phase normally: neither healed nor misuse
        assertEquals(lines(
                "search 0+60",
                "  decode 5+15 phase",
                "  load 15+4",
                "  join 19+6",
                "  rerank 20+40 phase",
                "  match 50+0"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void currentIsTheSpanNotItsPhase() {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Kept tKept = Kept.of(t);
            Span s = t;
            s.phase(DECODE);
            assertSame(s, Tempo.current());
            Tempo.current().span(LOAD).close();  // a child of the span, beside the phase
            Tempo.current().phase(RERANK);
            clock.add(3);
            Tempo.current().done(RERANK);
            t.close();
            assertEquals(lines(
                    "search 0+3",
                    "  decode 0+0 phase",
                    "  load 0+0",
                    "  rerank 0+3 phase"), tree(tKept));
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void doneNamesTheTimeSinceTheLastBoundary() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        clock.add(2);
        try (Span l = s.span(LOAD)) {
            clock.add(3);
            l.span(MATCH).close();
            clock.add(5);
            l.span(MATCH).close();
        }
        clock.add(5);
        assertSame(s, s.done(DECODE)); // from the span's start: nothing open, nothing before
        clock.add(5);
        try (Span m = s.span(MATCH)) {
            clock.add(7);
        }
        clock.add(3);
        s.lap(RERANK);                 // a synonym
        clock.add(7);
        s.span(LOAD).close();          // unphased time of the root
        clock.add(3);
        t.close();
        assertEquals(lines(
                "search 0+40",
                "  decode 0+15 phase",
                "  load 2+8",
                "    match 5+0",
                "    match 10+0",
                "  rerank 15+15 phase",
                "  match 20+7",
                "  load 37+0"), tree(tKept));
        List<String> ids = new ArrayList<>();
        tKept.forEachSpan(v -> ids.add(v.id() + "<" + v.parent() + "@" + v.depth()));
        assertEquals(List.of("0<-1@0", "1<0@1", "2<0@1", "3<2@2", "4<2@2", "5<0@1", "6<0@1", "7<0@1"), ids);
        assertEquals(0, tKept.misuses());
    }

    @Test
    void timeAfterTheLastPhaseStaysUnphased() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        clock.add(1);
        try (Span r = t.span(RERANK)) {
            clock.add(4);
            r.done(LOAD);       // the first named stretch starts at the span's start
            clock.add(2);
            r.done(MATCH);
            clock.add(9);       // rerank's own, in no phase
        }
        t.close();
        assertEquals(lines(
                "search 0+16",
                "  rerank 1+15",
                "    load 1+4 phase",
                "    match 5+2 phase"), tree(tKept));
    }

    @Test
    void doneEndsTheOpenPhaseAndTheNextNameStartsThere() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        clock.add(1);
        s.phase(DECODE);
        clock.add(8);
        assertSame(s, s.done(DECODE));
        clock.add(2);
        s.span(LOAD).close();
        s.done(RERANK);
        assertSame(s, s.done());        // nothing open: nothing to do
        clock.add(4);
        t.close();
        assertEquals(lines(
                "search 0+15",
                "  decode 1+8 phase",
                "  rerank 9+2 phase",
                "  load 11+0"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void aPhaseReturnsItsSpanAndContinuesTheSequence() {
        Trace t = Tempo.trace(SEARCH, strict());
        Kept tKept = Kept.of(t);
        clock.add(1);
        Span s = t.phase(DECODE).set(BYTES, 3).phase(RERANK).done();
        assertSame(t, s);
        clock.add(2);
        assertSame(t, t.phase(MATCH).lap());
        clock.add(3);
        t.close();
        assertEquals(lines(
                "search 0+6 bytes=3",
                "  decode 1+0 phase",
                "  rerank 1+0 phase",
                "  match 3+0 phase"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void mismatchedDoneEndsThePhaseUnderItsOwnName() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        s.phase(DECODE);
        clock.add(5);
        s.done(RERANK);
        assertEquals(1, t.misuses());
        clock.add(3);
        s.span(MATCH).close();
        s.done(LOAD); // names the time since decode ended
        t.close();
        assertEquals(lines(
                "search 0+8",
                "  decode 0+5 phase misuse",
                "  load 5+3 phase",
                "  match 8+0"), tree(tKept));
        assertEquals(1, tKept.misuses());
        assertEquals(1, tKept.total(DECODE).count());
        assertEquals(0, tKept.total(RERANK).count());
    }

    @Test
    void strictThrowsOnMismatchedDoneAndKeepsThePhaseOpen() {
        Trace t = Tempo.trace(SEARCH, strict());
        Kept tKept = Kept.of(t);
        Span s = t;
        s.phase(DECODE);
        clock.add(5);
        AssertionError e = assertThrows(AssertionError.class, () -> s.done(RERANK));
        assertEquals("Tempo misuse: done(rerank) while phase decode is open", e.getMessage());
        clock.add(1);
        t.close();
        assertEquals(lines(
                "search 0+6",
                "  decode 0+6 phase"), tree(tKept));
    }

    @Test
    void boundariesLeaveTheSpansOpenInThem() {
        for (Options o : new Options[] {opts(), strict()}) {
            Trace t = Tempo.trace(SEARCH, o);
            Kept tKept = Kept.of(t);
            Span s = t;
            Span load = s.span(LOAD);
            clock.add(4);
            s.phase(DECODE);       // load stays open: a child may cross a boundary
            clock.add(2);
            load.close();
            clock.add(3);
            s.done(DECODE);
            load = s.span(LOAD);
            s.done(MATCH);         // a named stretch, load still open
            clock.add(1);
            load.close();
            t.close();
            assertEquals(lines(
                    "search 0+10",
                    "  load 0+6",
                    "  decode 4+5 phase",
                    "  match 9+0 phase",
                    "  load 9+1"), tree(tKept));
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void phaseAndDoneReturnTheSpan() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        assertSame(s, s.phase(DECODE).set(BYTES, 7)); // the attribute goes to the span
        clock.add(4);
        assertSame(s, s.phase(RERANK).fail());        // and so does the flag
        clock.add(6);
        assertSame(s, s.done());
        clock.add(2);
        s.done(MATCH);
        t.close();
        assertEquals(lines(
                "search 0+12 failed bytes=7",
                "  decode 0+4 phase",
                "  rerank 4+6 phase",
                "  match 10+2 phase"), tree(tKept));
        assertEquals("0.000000012s = 0.000000004s (decode) + 0.000000006s (rerank) + 0.000000002s (match)", tKept.toRuntime(9));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void phaseCallsOnAClosedSpanAreMisuse() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span j = t.span(JOIN);
            Span p = j.phase(LOAD);
            j.close();                     // ends its phase too
            assertSame(j, p.phase(MATCH));
            assertSame(j, j.done(LOAD));
            assertSame(j, j.done());
            p.set(BYTES, 1);               // after close: ignored
            assertEquals(4, t.misuses());
            t.close();
            assertEquals(lines("search 0+0", "  join 0+0", "    load 0+0 phase"), tree(tKept));
        }
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Span j = t.span(JOIN);
            j.close();
            AssertionError e = assertThrows(AssertionError.class, () -> j.phase(LOAD));
            assertEquals("Tempo misuse: span used after close", e.getMessage());
        }
    }

    @Test
    void nullNamesInPhases() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        s.phase((Name) null);
        clock.add(2);
        s.done((Name) null);     // ends the open phase; no second misuse for the mismatch
        clock.add(3);
        s.done((Name) null);
        t.close();
        assertEquals(3, tKept.misuses());
        assertEquals(lines(
                "search 0+5",
                "  ? 0+2 phase misuse",
                "  ? 2+3 phase misuse"), tree(tKept));
        Trace u = Tempo.trace(SEARCH, strict());
        Kept uKept = Kept.of(u);
        assertThrows(AssertionError.class, () -> u.phase((Name) null));
        assertThrows(AssertionError.class, () -> u.done((Name) null));
        u.close();
        assertEquals(lines("search 0+0"), tree(uKept));
    }

    @Test
    void phasesOnAForeignThreadOrNoopAreIgnored() throws Exception {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span s = t;
            s.phase(DECODE);
            assertNull(onOtherThread(() -> {
                assertSame(s, s.phase(LOAD));
                s.done();
                s.done(LOAD);
                s.set(BYTES, 1).fail();
            }));
            assertEquals(5, t.misuses());
            assertSame(NOOP, NOOP.phase(DECODE));
            assertSame(NOOP, NOOP.phase(DECODE).set(BYTES, 1).fail().phase(LOAD).done());
            assertSame(NOOP, NOOP.done(LOAD).done().lap());
            assertEquals(0, NOOP.elapsedNanos());
            t.close();
            assertEquals(lines("search 0+0", "  decode 0+0 phase"), tree(tKept));
            assertEquals(5, tKept.misuses());
        }
    }

    @Test
    void aPhaseIsARowNotADepth() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Span s = t;
            for (int d = 1; d < 35; d++) s = s.span(LOAD);
            clock.add(1);
            s.phase(DECODE); // a row under the deepest span: it needs no room on the stack
            clock.add(2);
            s.done();
            s.done(MATCH);
            assertEquals(0, t.dropped());
            assertEquals(0, t.misuses());
            List<String> deepest = new ArrayList<>();
            t.forEachSpan(v -> {
                if (v.depth() == 35) deepest.add(v.name() + " " + v.startNanos() + "+" + v.durationNanos());
            });
            assertEquals(List.of("decode 1+2", "match 3+0"), deepest);
        }
    }

    @Test
    void aPhasePastTheLimitIsCutOffButStillABoundary() {
        try (Trace t = Tempo.trace(SEARCH, opts().limit(0))) {
            clock.add(1);
            assertSame(t, t.phase(DECODE)); // no row within the limit: cut off
            clock.add(2);
            t.done(DECODE);                  // still the open phase: no mismatch
            assertEquals(0, t.dropped());
            assertEquals(1, t.cutOff());
            assertEquals(0, t.misuses());
            assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", t.total(DECODE).toString()); // like a span past it
            assertEquals("0.000s", t.toRuntime(3));
        }
    }

    @Test
    void phasesOfCutOffSpansCountTowardsTheTotals() {
        Trace t = Tempo.trace(SEARCH, opts().limit(0));
        Kept tKept = Kept.of(t);
        try (Span cut = t.span(MATCH)) {
            Span p = cut.phase(DECODE);
            assertSame(cut, p);
            p.set(BYTES, 1);   // no row to keep it
            clock.add(3);
            cut.phase(RERANK);
            clock.add(2);
            cut.done(RERANK);
            cut.done(LOAD);                    // a named stretch of no time
        }
        t.close();
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
        assertEquals(2, tKept.total(RERANK).sum());
        assertEquals(1, tKept.total(LOAD).count());
        assertFalse(tree(tKept).contains("phase"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void strictStaysSilentOnCorrectPhases() throws Exception {
        try (Trace t = Tempo.trace(SEARCH, strict())) {
            Span s = t;
            s.done(DECODE);
            s.phase(RERANK).set(BYTES, 1);
            s.span(LOAD).close();
            s.done(RERANK).phase(MATCH).fail();
            s.lap();
            s.done(JOIN);
            assertEquals(0, t.misuses());
        }
    }

    @Test
    void phasesAllocateNothingOnceWarm() {
        int rounds = 2_000; // three rows per round: two phases and a span
        for (int i = 0; i < 3; i++) { // as large as the trace measured: the thread pools as many handles and chunks
            Trace warm = Tempo.trace(SEARCH, opts());
            phases(warm, rounds + 1);
            warm.close();
        }
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        phases(t, 1); // creates the phase state and the handles
        assertEquals(0, allocatedBy(() -> phases(t, rounds)), "bytes allocated by " + rounds + " rounds");
        t.close();
        assertEquals(0, tKept.misuses());
    }

    private void phases(Span root, int rounds) {
        for (int i = 0; i < rounds; i++) {
            root.phase(DECODE).set(BYTES, i).fail();
            root.span(LOAD).close();
            clock.add(1);
            root.done(DECODE).done(RERANK);
        }
    }

    // ---- run / call -----------------------------------------------------------------------------------

    @Test
    void runAndCallTimeTheirBody() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            root.run(DECODE, () -> clock.add(12));
            int n = root.call(LOAD, () -> {
                clock.add(30);
                return 42;
            });
            assertEquals(42, n);
            t.close();
            assertEquals(lines("search 0+42", "  decode 0+12", "  load 12+30"), tree(tKept));
        }
    }

    @Test
    void runAndCallFlagFailuresAndRethrowUnwrapped() {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            Span root = t;
            IOException io = new IOException("disk");
            try {
                root.run(LOAD, () -> {
                    clock.add(3);
                    throw io;
                });
                fail();
            } catch (IOException e) { // the checked type is preserved
                assertSame(io, e);
            }
            RuntimeException boom = new IllegalArgumentException("boom");
            assertSame(boom, assertThrows(IllegalArgumentException.class, () -> root.call(MATCH, () -> {
                throw boom;
            })));
            t.close();
            assertEquals(lines("search 0+3", "  load 0+3 failed", "  match 3+0 failed"), tree(tKept));
            assertEquals(0, tKept.misuses());
        }
    }

    @Test
    void runOnNoopStillRunsTheBody() throws Exception {
        int[] ran = {0};
        NOOP.run(LOAD, () -> ran[0]++);
        int seven = NOOP.call(LOAD, () -> 7);
        assertEquals(7, seven);
        assertEquals(1, ran[0]);
    }

    // ---- thread slot ----------------------------------------------------------------------------------

    @Test
    void currentFollowsTheInnermostOpenSpan() {
        assertSame(NOOP, Tempo.current());
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            Kept tKept = Kept.of(t);
            assertSame(t, Tempo.current());
            try (Span d = t.span(DECODE)) {
                assertSame(d, Tempo.current());
                Tempo.current().span(LOAD).close();
            }
            assertSame(t, Tempo.current());
            t.close();
            assertSame(NOOP, Tempo.current());
            assertEquals(lines("search 0+0", "  decode 0+0", "    load 0+0"), tree(tKept));
        }
    }

    @Test
    void nestedTracesRestoreTheOuterOne() {
        try (Trace outer = Tempo.trace(SEARCH, opts())) {
            try (Trace inner = Tempo.trace(RERANK, opts())) {
                assertSame(inner, Tempo.current());
            }
            assertSame(outer, Tempo.current());
        }
        assertSame(NOOP, Tempo.current());
    }

    @Test
    void nestedTracesClosedOutOfOrderHealTheInnerOnes() {
        Trace a = Tempo.trace(SEARCH, opts());
        Kept aKept = Kept.of(a);
        Trace b = Tempo.trace(DECODE, opts());
        Trace c = Tempo.trace(RERANK, opts());
        b.close(); // heals c
        assertSame(a, Tempo.current());
        c.close(); // closed already: a trace closes idempotently
        assertSame(a, Tempo.current());
        a.close();
        assertSame(NOOP, Tempo.current());
        assertEquals(1, aKept.misuses());
        assertEquals(lines("search 0+0", "  decode 0+0", "    rerank 0+0 healed"), tree(aKept));
    }

    @Test
    void aNestedTraceJoinsTheOuterOneAndRendersItsSubtree() {
        Trace outer = Tempo.trace(SEARCH, opts().wallClock(() -> 1794567890123L));
        Kept outerKept = Kept.of(outer);
        clock.add(10_000);
        Trace inner;
        Kept innerKept;
        try (Span d = Tempo.span(DECODE)) {
            clock.add(5_000);
            inner = Tempo.trace(RERANK, strict()); // a nested Trace Block: strict in its subtree, on the outer trace's clock
            innerKept = Kept.of(inner);
            assertSame(inner, Tempo.current());
            inner.phase(LOAD);
            clock.add(3_000);
            Tempo.span(LOAD).close();
            Tempo.span(MATCH).close();
            inner.done();
            clock.add(2_000);
            inner.close();
            inner.close(); // idempotent
        }
        clock.add(1_000);
        outer.close();
        assertEquals(lines(
                "search 0+21000",
                "  decode 10000+10000",
                "    rerank 15000+5000",
                "      load 15000+3000 phase",
                "      load 18000+0",
                "      match 18000+0"), tree(outerKept));
        assertEquals(lines(
                "rerank 0+5000",
                "  load 0+3000 phase",
                "  load 3000+0",
                "  match 3000+0"), tree(innerKept));
        String main = Thread.currentThread().getName();
        assertEquals(Map.of("name", "rerank", "start", 0L, "dur", 5L, "thread", 0L, "id", 0L, "parent", -1L),
                ((List<?>) WireDecoder.decode(innerKept.toHeader()).get("spans")).get(0));
        assertEquals(1794567890123L, WireDecoder.decode(innerKept.toHeader()).get("wall")); // 15 µs later: the same millisecond
        assertEquals(main, ((List<?>) WireDecoder.decode(innerKept.toHeader()).get("threads")).get(0));
        assertEquals("load;dur=0.003, total;dur=0.005", innerKept.toServerTiming());
        assertEquals(5_000, innerKept.elapsedNanos());
        assertEquals(5_000, innerKept.snapshot().elapsedNanos());
        assertEquals("count=1 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", innerKept.total(MATCH).toString()); // its own subtree (BlockTest has more)
        assertEquals(1, outerKept.total(MATCH).count());
        assertEquals(0, outerKept.misuses());
        assertEquals("", inner.toHeader()); // its handle: stale, misuse
        assertEquals(1, outerKept.misuses());
    }

    @Test
    void aTraceStartedInATaskJoinsAsASubtreeOnTheWorkersThread() throws Exception {
        ExecutorService pool = worker("worker-1");
        try (Trace t = Tempo.trace(SEARCH, opts().cpu(false))) {
            Kept tKept = Kept.of(t);
            Task h = Tempo.task(MATCH);
            String header = pool.submit(() -> {
                try (Span w = h.tryBegin()) {
                    clock.add(2_000);
                    Trace sub = Tempo.trace(LOAD);
                    Kept subKept = Kept.of(sub);
                    Tempo.span(DECODE).close();
                    clock.add(1_000);
                    sub.close();
                    return subKept.toHeader();
                }
            }).get();
            assertTrue(header.contains(";T=worker-1;N=load:decode;S=00.0.1/11.0.0;"), header);
            t.close();
            assertEquals(lines(
                    "search 0+3000",
                    "  match 0+3000 handoff~0 @worker-1",
                    "    load 2000+1000 @worker-1",
                    "      decode 2000+0 @worker-1"), tree(tKept));
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void aTraceLeftOpenAndReleasedIsNotJoined() {
        Trace leaked = Tempo.trace(SEARCH, opts());
        try (Trace t = Tempo.trace(RERANK, opts())) {
            Kept tKept = Kept.of(t);
            assertSame(t, Tempo.current());
            t.close();
            assertEquals(lines("rerank 0+0"), tree(tKept));
        }
        assertSame(leaked, Tempo.current());
        leaked.close();
    }

    @Test
    void otherThreadsSeeNoCurrentSpan() throws Exception {
        try (Trace t = Tempo.trace(SEARCH, opts())) {
            AtomicReference<Span> seen = new AtomicReference<>();
            onOtherThread(() -> seen.set(Tempo.current()));
            assertSame(NOOP, seen.get());
        }
    }

    // ---- handoffs -------------------------------------------------------------------------------------

    static final Name QUEUED = Tempo.name("queued"), POOL_WAIT = Tempo.name("pool-wait");

    /** One named thread; tasks run one after another in submit order. */
    static ExecutorService worker(String name) {
        return Executors.newSingleThreadExecutor(r -> new Thread(r, name));
    }

    @Test
    void handoffRecordsQueueWaitAndRunOnTheWorker() throws Exception {
        ExecutorService pool = worker("worker-1");
        try {
            Trace t = Tempo.trace(SEARCH, opts().cpu(false));
            Kept tKept = Kept.of(t);
            Span root = t;
            clock.add(10);
            Task h = Tempo.task(MATCH).set(QUEUED, 3);
            clock.add(30);
            pool.submit(() -> {
                assertSame(NOOP, Tempo.current());
                try (Span m = h.tryBegin()) {
                    assertSame(m, Tempo.current());
                    clock.add(5);
                    try (Span l = m.span(LOAD)) {
                        l.set(BYTES, 7);
                        clock.add(20);
                    }
                    m.set(SCORE, 0.5);
                }
                assertSame(NOOP, Tempo.current());
            }).get();
            clock.add(15);
            t.close();
            assertEquals(lines(
                    "search 0+80",
                    "  match 10+25 handoff~30 @worker-1 queued=3 score=0.5",
                    "    load 45+20 @worker-1 bytes=7"), tree(tKept));
            List<String> ids = new ArrayList<>();
            tKept.forEachSpan(v -> ids.add(v.id() + "<" + v.parent() + "@" + v.depth()));
            assertEquals(List.of("0<-1@0", "1<0@1", "2<1@2"), ids);
            assertEquals(0, tKept.misuses());
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void tasksMarkFailuresAndCompleteTheirFuture() throws Exception {
        ExecutorService pool = worker("worker-1");
        try {
            Trace t = Tempo.trace(SEARCH, opts());
            Kept tKept = Kept.of(t);
            Span root = t;
            IOException io = new IOException("gone");
            Future<Object> c = pool.submit(Tempo.callable(LOAD, () -> {
                clock.add(4);
                throw io;
            }));
            assertSame(io, assertThrows(ExecutionException.class, c::get).getCause());
            RuntimeException boom = new IllegalStateException("boom");
            Future<?> r = pool.submit(Tempo.runnable(MATCH, () -> {
                throw boom;
            }));
            assertSame(boom, assertThrows(ExecutionException.class, r::get).getCause());
            Supplier<Integer> s = Tempo.supplier(DECODE, () -> {
                clock.add(2);
                return 42;
            });
            assertEquals(42, CompletableFuture.supplyAsync(s, pool).get());
            t.close();
            assertEquals(lines(
                    "search 0+6",
                    "  load 0+4 failed handoff~0 @worker-1",
                    "  match 4+0 failed handoff~0 @worker-1",
                    "  decode 4+2 handoff~0 @worker-1"), tree(tKept));
            assertEquals(0, tKept.misuses());
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void inlineHandoffIsAChildOnTheSubmittingThread() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        try (Span r = t.span(RERANK)) {
            RunnableTask h = Tempo.runnable(MATCH, () -> {
                try (Span l = Tempo.current().span(LOAD)) {
                    clock.add(4);
                }
            });
            clock.add(3);
            h.run(); // caller runs
            assertSame(r, Tempo.current());
        }
        t.close();
        assertEquals(lines(
                "search 0+7",
                "  rerank 0+7",
                "    match 0+4 handoff~3",
                "      load 3+4"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void cancelledRejectedAndNeverStartedHandoffs() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span root = t;
        Task a = Tempo.task(MATCH), b = Tempo.task(LOAD), c = Tempo.task(DECODE);
        clock.add(5);
        assertTrue(a.cancel());
        clock.add(2);
        assertTrue(b.reject());
        assertFalse(a.cancel()); // once is enough
        assertFalse(a.reject());
        assertNull(a.tryBegin()); // the cancel won the race: not misuse
        assertNull(a.tryBegin());
        assertEquals(0, t.misuses());
        clock.add(3);
        t.close();
        assertEquals(lines(
                "search 0+10",
                "  match 0+0 cancelled handoff~5",
                "  load 0+0 cancelled handoff~7",
                "  decode 0+0 handoff~10 unstarted"), tree(tKept));
        clock.add(4);
        assertEquals(lines( // read as it closed: an unstarted handoff's wait ends there
                "search 0+10",
                "  match 0+0 cancelled handoff~5",
                "  load 0+0 cancelled handoff~7",
                "  decode 0+0 handoff~10 unstarted"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void cancelOnAnotherThreadIsRecordedThere() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Task h = Tempo.task(MATCH);
        clock.add(6);
        assertNull(onThread("canceller", h::cancel));
        assertNull(h.tryBegin());
        t.close();
        assertEquals(lines("search 0+6", "  match 0+0 cancelled handoff~6 @canceller"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void beginTwiceIsMisuseAndCancelAfterBeginIsNot() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Task h = Tempo.task(MATCH);
        Span s = h.tryBegin();
        assertTrue(s.recording());
        assertNull(h.tryBegin());
        assertEquals(1, t.misuses());
        s.close();
        assertFalse(h.cancel());
        assertEquals(1, t.misuses());
        assertNull(onOtherThread(() -> h.set(QUEUED, 1)));
        assertEquals(2, t.misuses());
        t.close();
        assertEquals(lines("search 0+0", "  match 0+0 handoff~0"), tree(tKept));

        Trace u = Tempo.trace(SEARCH, strict());
        Task g = Tempo.task(MATCH);
        g.tryBegin().close();
        AssertionError e = assertThrows(AssertionError.class, g::tryBegin);
        assertEquals("Tempo misuse: task begun twice", e.getMessage());
        Task k = Tempo.task(LOAD);
        assertTrue(k.cancel());
        assertNull(k.tryBegin()); // begin after cancel is a race the cancel won, not misuse
        assertEquals("Tempo misuse: task begun twice", assertThrows(AssertionError.class, g::tryBegin).getMessage());
        Throwable foreign = onOtherThread(() -> g.set(QUEUED, 1));
        assertEquals("Tempo misuse: task used on a foreign thread", foreign.getMessage());
        u.close();
    }

    @Test
    void tasksOutsideATraceRecordNothingAndStillCancel() throws Exception {
        Task h = Tempo.task(MATCH);
        assertSame(h, h.set(QUEUED, 1).fail());
        assertEquals(0, h.elapsedNanos());
        assertTrue(h.cancel());
        assertFalse(h.reject());
        assertNull(h.tryBegin());
        Task g = Tempo.task(MATCH);
        assertSame(NOOP, g.tryBegin());
        assertFalse(g.cancel());
        int[] ran = {0};
        RunnableTask r = Tempo.runnable(MATCH, () -> ran[0]++);
        CallableTask<Integer> c = Tempo.callable(MATCH, () -> ++ran[0]);
        SupplierTask<Integer> s = Tempo.supplier(MATCH, () -> ++ran[0]);
        assertTrue(r.cancel());
        r.run();
        assertEquals(1, (int) c.call());
        assertEquals(2, (int) s.get());
        assertEquals(2, ran[0]);

        // A task made on a thread outside the trace belongs to no trace: not misuse, nothing recorded.
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        AtomicReference<Task> other = new AtomicReference<>();
        assertNull(onOtherThread(() -> other.set(Tempo.task(MATCH))));
        assertSame(NOOP, other.get().tryBegin());
        assertEquals(0, t.misuses());
        Tempo.task((Name) null).tryBegin().close();
        assertEquals(1, t.misuses());
        t.close();
        assertEquals(lines("search 0+0", "  ? 0+0 misuse handoff~0"), tree(tKept));
    }

    @Test
    void handoffsChainAcrossWorkers() throws Exception {
        ExecutorService one = worker("worker-1"), two = worker("worker-2");
        try {
            Trace t = Tempo.trace(SEARCH, opts());
            Kept tKept = Kept.of(t);
            one.submit(Tempo.runnable(MATCH, () -> {
                clock.add(2);
                RunnableTask g = Tempo.runnable(LOAD, () -> {
                    try (Span d = Tempo.current().span(DECODE)) {
                        clock.add(5);
                    }
                });
                clock.add(1);
                try {
                    two.submit(g).get();
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            })).get();
            t.close();
            assertEquals(lines(
                    "search 0+8",
                    "  match 0+8 handoff~0 @worker-1",
                    "    load 2+5 handoff~1 @worker-2",
                    "      decode 3+5 @worker-2"), tree(tKept));
        } finally {
            one.shutdown();
            two.shutdown();
        }
    }

    @Test
    void aTaskOfTheSameTraceInsideAnotherRunsInlineButIsDrawnAtItsHandoff() throws Exception {
        ExecutorService pool = worker("worker-1");
        try {
            Trace t = Tempo.trace(SEARCH, opts());
            Kept tKept = Kept.of(t);
            Task first = Tempo.task(MATCH);
            RunnableTask second = Tempo.runnable(LOAD, () -> clock.add(3));
            pool.submit(() -> {
                try (Span m = first.tryBegin()) {
                    clock.add(2);
                    second.run(); // e.g. a pool that helps while it joins
                    assertSame(m, Tempo.current());
                }
            }).get();
            t.close();
            assertEquals(lines(
                    "search 0+5",
                    "  match 0+5 handoff~0 @worker-1",
                    "  load 0+3 handoff~2 @worker-1"), tree(tKept));
        } finally {
            pool.shutdown();
        }
    }

    @Test
    void interleavedTracesShareOnePoolThread() throws Exception {
        ExecutorService pool = worker("worker-1"), ra = worker("request-a"), rb = worker("request-b");
        try {
            Trace a = ra.submit(() -> Tempo.trace(SEARCH, opts().cpu(false))).get();
            Trace b = rb.submit(() -> Tempo.trace(RERANK, opts().cpu(false))).get(); // two requests alive at once
            Kept aKept = ra.submit(() -> Kept.of(a)).get(), bKept = rb.submit(() -> Kept.of(b)).get();
            for (int i = 0; i < 2; i++) {
                int queued = i;
                for (Trace t : List.of(a, b)) {
                    Task h = (t == a ? ra : rb).submit(() -> Tempo.task(MATCH).set(QUEUED, queued)).get();
                    pool.submit(() -> {
                        try (Span m = h.tryBegin()) {
                            assertSame(m, Tempo.current());
                            m.span(LOAD).close();
                            clock.add(1);
                        }
                        assertSame(NOOP, Tempo.current());
                    }).get();
                }
            }
            rb.submit(b::close).get();
            ra.submit(a::close).get();
            assertEquals(lines(
                    "search 0+4",
                    "  match 0+1 handoff~0 @worker-1 queued=0",
                    "    load 0+0 @worker-1",
                    "  match 2+1 handoff~0 @worker-1 queued=1",
                    "    load 2+0 @worker-1"), tree(aKept));
            assertEquals(lines(
                    "rerank 0+4",
                    "  match 1+1 handoff~0 @worker-1 queued=0",
                    "    load 1+0 @worker-1",
                    "  match 3+1 handoff~0 @worker-1 queued=1",
                    "    load 3+0 @worker-1"), tree(bKept));
            assertEquals(0, pool.submit(TempoTest::cachedLanes).get()); // one lane per trace, retired as it closed
        } finally {
            pool.shutdown();
            ra.shutdown();
            rb.shutdown();
        }
    }

    /** More traces than the slot caches interleave on one pool thread; each keeps one lane there. */
    @Test
    void moreInterleavedTracesThanCachedLanesReuseTheirLane() throws Exception {
        ExecutorService pool = worker("worker-1");
        List<ExecutorService> requests = new ArrayList<>();
        try {
            List<Trace> traces = new ArrayList<>();
            List<Kept> kept = new ArrayList<>();
            for (int k = 0; k < 6; k++) {
                requests.add(worker("request-" + k)); // a request thread each: a trace started inside another joins it
                Trace t = requests.get(k).submit(() -> Tempo.trace(SEARCH, opts().cpu(false))).get();
                traces.add(t);
                kept.add(requests.get(k).submit(() -> Kept.of(t)).get());
            }
            for (int i = 0; i < 3; i++) {
                for (int k = 0; k < traces.size(); k++) {
                    Trace t = traces.get(k);
                    Task h = requests.get(k).submit(() -> Tempo.task(MATCH)).get();
                    pool.submit(() -> h.tryBegin().close()).get();
                }
            }
            for (int k = traces.size() - 1; k >= 0; k--) requests.get(k).submit(traces.get(k)::close).get();
            for (Kept t : kept) {
                assertEquals(2, t.ctx().lanesById().length); // the root's and worker-1's
                assertEquals(lines(
                        "search 0+0",
                        "  match 0+0 handoff~0 @worker-1",
                        "  match 0+0 handoff~0 @worker-1",
                        "  match 0+0 handoff~0 @worker-1"), tree(t));
                assertEquals(0, t.misuses() + t.dropped());
            }
            assertEquals(0, pool.submit(TempoTest::cachedLanes).get()); // retired as their traces closed
        } finally {
            pool.shutdown();
            for (ExecutorService r : requests) r.shutdown();
        }
    }

    /** Begin and close in separate callbacks of one thread: lane roots of two traces close out of order. */
    @Test
    void laneRootsClosedOutOfOrderAndReopenedRestoreTheCurrentSpan() throws Exception {
        Task[] hs = new Task[3];
        Trace[] ts = new Trace[2];
        Kept[] ks = new Kept[2];
        ExecutorService r1 = worker("request-1"), r2 = worker("request-2");
        r1.submit(() -> {
            ts[0] = Tempo.trace(SEARCH, opts().cpu(false));
            ks[0] = Kept.of(ts[0]);
            hs[0] = Tempo.task(MATCH);
            hs[1] = Tempo.task(LOAD);
        }).get();
        r2.submit(() -> {
            ts[1] = Tempo.trace(RERANK, opts().cpu(false));
            ks[1] = Kept.of(ts[1]);
            hs[2] = Tempo.task(MATCH);
        }).get();
        String here = assertTimeoutPreemptively(java.time.Duration.ofSeconds(30), () -> {
            Span a = hs[0].tryBegin();
            clock.add(1);
            Span b = hs[2].tryBegin();
            clock.add(1);
            a.close();
            assertSame(b, Tempo.current());
            Span a2 = hs[1].tryBegin(); // reopens the lane a closed
            assertSame(a2, Tempo.current());
            clock.add(1);
            b.close();
            assertSame(a2, Tempo.current());
            clock.add(1);
            a2.close();
            assertSame(NOOP, Tempo.current());
            return Thread.currentThread().getName();
        });
        r1.submit(() -> ts[0].close()).get();
        r2.submit(() -> ts[1].close()).get();
        r1.shutdown();
        r2.shutdown();
        assertEquals(lines(
                "search 0+4",
                "  match 0+2 handoff~0 @" + here,
                "  load 0+2 handoff~2 @" + here), tree(ks[0])); // drawn at the submit
        assertEquals(lines("rerank 0+4", "  match 0+2 handoff~1 @" + here), tree(ks[1]));
        assertEquals(2, ks[0].ctx().lanesById().length);
        assertEquals(0, ks[0].misuses() + ks[1].misuses());
    }

    static int cachedLanes() {
        int n = 0;
        for (Tempo.Lane l : Tempo.SLOT.get().lanes) {
            if (l != null && !l.retired() && l.ctx.live(l.gen)) n++;
        }
        return n;
    }

    @Test
    void aPoolThreadMovesOnAfterItsTraceEnds() throws Exception {
        ExecutorService pool = worker("worker-1");
        try {
            Trace a = Tempo.trace(SEARCH, opts());
            Kept aKept = Kept.of(a);
            int[] ran = {0};
            Task early = Tempo.task(LOAD);
            RunnableTask late = Tempo.runnable(MATCH, () -> ran[0]++);
            pool.submit(() -> early.tryBegin().close()).get();
            a.close();

            Trace b = Tempo.trace(RERANK, opts());
            Kept bKept = Kept.of(b);
            Task h = Tempo.task(DECODE);
            pool.submit(() -> {
                h.tryBegin().close();
                assertSame(NOOP, Tempo.current());
            }).get();
            assertEquals(1, pool.submit(TempoTest::cachedLanes).get()); // the released trace's lane is gone

            pool.submit(() -> {
                late.run(); // a straggler of the released trace runs and records nothing
                assertSame(NOOP, Tempo.current());
            }).get();
            assertEquals(1, ran[0]);
            b.close();
            assertEquals(lines("rerank 0+0", "  decode 0+0 handoff~0 @worker-1"), tree(bKept));
            assertEquals(lines("search 0+0", "  load 0+0 handoff~0 @worker-1", "  match 0+0 handoff~0 unstarted"), tree(aKept));
            assertEquals(0, aKept.misuses() + bKept.misuses());
        } finally {
            pool.shutdown();
        }
    }

    /** A closed trace's lanes retire into their threads' pools, and the threads' next trace takes them again. */
    @Test
    void aClosedTracesLanesGoBackToTheirThreadsPools() throws Exception {
        ExecutorService pool = worker("worker-1");
        try {
            Trace t = Tempo.trace(SEARCH, opts());
            Task h = Tempo.task(MATCH);
            pool.submit(() -> h.tryBegin().close()).get();
            Tempo.Lane[] lanes = t.ctx().lanesById();
            assertEquals(2, lanes.length);
            assertEquals(1, pool.submit(TempoTest::cachedLanes).get());
            t.close();
            assertTrue(lanes[0].retired() && lanes[1].retired());
            assertEquals(0, pool.submit(TempoTest::cachedLanes).get());
            Trace u = Tempo.trace(RERANK, opts());
            Task g = Tempo.task(MATCH);
            pool.submit(() -> g.tryBegin().close()).get();
            assertSame(lanes[1], u.ctx().lanesById()[1]); // the worker's one lane; this thread's pool may hold more
            u.close();
        } finally {
            pool.shutdown();
        }
    }

    /**
     * A live render races tasks begun on an old lane whose handoffs sit on lanes registered after the
     * render read the registry. Such a task is left out until its lane is read; the render never throws.
     */
    @Test
    void renderingWhileNewLanesHandOffNeverThrows() throws Exception {
        int n = 1000;
        Trace t = Tempo.trace(SEARCH, opts().lanes(n + 2).limit(Integer.MAX_VALUE).cpu(false)); // no handoff is cut off
        for (int i = 0; i < 4000; i++) t.set(BYTES, i); // a slow first shape widens the window (within the lane's room)
        AtomicBoolean stop = new AtomicBoolean();
        Kept tKept = Kept.of(t);
        AtomicReference<Throwable> thrown = new AtomicReference<>();
        SynchronousQueue<Task> queue = new SynchronousQueue<>();
        Task first = Tempo.task(LOAD);
        Thread worker = new Thread(() -> { // lane 1, begins the nested handoffs of the newer lanes
            try {
                first.tryBegin().close();
                while (!stop.get()) {
                    Task h = queue.poll(1, TimeUnit.MILLISECONDS);
                    if (h != null) h.tryBegin().close();
                }
            } catch (Throwable e) {
                thrown.compareAndSet(null, e);
            }
        }, "worker-1");
        Task[] outer = tasks(n);
        Thread starter = new Thread(() -> { // each on a thread of its own: registers a new lane
            try {
                for (int i = 0; i < n && thrown.get() == null; i++) {
                    Task o = outer[i];
                    Throwable e = onThread("fresh-" + i, () -> {
                        try (Span s = o.tryBegin()) {
                            queue.put(Tempo.task(MATCH));
                        } catch (InterruptedException x) {
                            throw new AssertionError(x);
                        }
                    });
                    if (e != null) thrown.compareAndSet(null, e);
                }
            } catch (InterruptedException e) {
                thrown.compareAndSet(null, e);
            } finally {
                stop.set(true);
            }
        }, "starter");
        worker.start();
        starter.start();
        try {
            while (!stop.get()) assertWellFormed(t); // the owner renders while the lanes register and hand off
        } finally {
            stop.set(true);
            starter.join();
            worker.join();
        }
        t.close();
        if (thrown.get() != null) throw new AssertionError(thrown.get());
        assertEquals(2 + 2 * n, assertWellFormed(tKept));
        tKept.forEachSpan(v -> assertFalse(v.neverStarted()));
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** Checks the ids, parents, depths and durations of every record; returns the count. */
    static int assertWellFormed(Trace t) {
        List<Integer> depths = new ArrayList<>();
        t.forEachSpan(v -> {
            assertEquals(depths.size(), v.id());
            assertTrue(v.parent() >= -1 && v.parent() < v.id(), "parent " + v.parent() + " of " + v.id());
            assertEquals(v.parent() < 0 ? 0 : depths.get(v.parent()) + 1, v.depth());
            assertNotNull(v.name());
            assertTrue(v.durationNanos() >= 0 && v.waitNanos() >= 0);
            depths.add(v.depth());
        });
        return depths.size();
    }

    static int assertWellFormed(Kept t) {
        List<Integer> depths = new ArrayList<>();
        t.forEachSpan(v -> {
            assertEquals(depths.size(), v.id());
            assertTrue(v.parent() >= -1 && v.parent() < v.id(), "parent " + v.parent() + " of " + v.id());
            assertEquals(v.parent() < 0 ? 0 : depths.get(v.parent()) + 1, v.depth());
            assertNotNull(v.name());
            assertTrue(v.durationNanos() >= 0 && v.waitNanos() >= 0);
            depths.add(v.depth());
        });
        return depths.size();
    }

    @Test
    void aTaskOfAnotherTraceRestoresTheCurrentSpan() throws Exception {
        AtomicReference<Trace> other = new AtomicReference<>();
        AtomicReference<Kept> otherKept = new AtomicReference<>();
        AtomicReference<RunnableTask> handoff = new AtomicReference<>();
        Span[] decode = {null};
        ExecutorService request = worker("request-2");
        request.submit(() -> {
            Trace b = Tempo.trace(RERANK, opts());
            otherKept.set(Kept.of(b));
            handoff.set(Tempo.runnable(MATCH, () -> {
                assertNotSame(decode[0], Tempo.current());
                Tempo.current().span(LOAD).close();
                clock.add(2);
            }));
            other.set(b);
        }).get();
        Trace a = Tempo.trace(SEARCH, opts());
        Kept aKept = Kept.of(a);
        try (Span d = a.span(DECODE)) {
            decode[0] = d;
            handoff.get().run();
            assertSame(d, Tempo.current());
        }
        a.close();
        assertSame(NOOP, Tempo.current());
        request.submit(() -> other.get().close()).get();
        request.shutdown();
        String here = Thread.currentThread().getName();
        assertEquals(lines("search 0+2", "  decode 0+2"), tree(aKept));
        assertEquals(lines(
                "rerank 0+2",
                "  match 0+2 handoff~0 @" + here,
                "    load 0+0 @" + here), tree(otherKept.get()));
    }

    @Test
    void aStragglerOnTheRequestThreadLeavesTheRootAlone() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        RunnableTask h = Tempo.runnable(MATCH, () -> clock.add(3));
        clock.add(1);
        t.close();
        clock.add(2);
        h.run();
        assertEquals(1, tKept.elapsedNanos());
        assertEquals(lines("search 0+1", "  match 0+0 handoff~1 unstarted"), tree(tKept)); // run after the close: not recorded
        assertEquals(0, tKept.misuses());
        assertSame(NOOP, Tempo.current());
    }

    /**
     * A task begun on a thread past the lane limit is cut off with its queue wait; one begun with tryBegin, its run
     * not counted, and what the worker opens before it closes the task's span stays out of the trace.
     */
    @Test
    void tasksPastTheLaneLimitAreCutOffWithTheirWait() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts().lanes(2).cpu(false));
        Kept tKept = Kept.of(t);
        Span root = t;
        Task a = Tempo.task(MATCH), b = Tempo.task(MATCH), c = Tempo.task(MATCH);
        clock.add(4);
        assertNull(onThread("w1", () -> a.tryBegin().close()));
        clock.add(3);
        assertNull(onThread("w2", () -> {
            Span s = b.tryBegin();
            assertSame(NOOP, s);
            try (s; Span l = Tempo.span(LOAD)) {
                assertSame(NOOP, l); // the worker's thread is in no trace
                clock.add(5); // the run, not counted
            }
        }));
        c.tryBegin().close(); // inline on a lane the trace has
        t.close();
        assertEquals(0, tKept.dropped());
        assertEquals(1, tKept.cutOff());
        assertEquals(0, tKept.misuses());
        // the two tasks that ran recorded, and the waits of all three
        assertEquals("count=2 sum=0 mean=0 min=0 max=0 waitSum=23 waitMax=12", tKept.total(MATCH).toString());
        assertEquals(0, tKept.total(LOAD).count());
        assertEquals(lines(
                "search 0+12",
                "  match 0+0 handoff~4 @w1",
                "  match 0+0 handoff~12"), tree(tKept));
    }

    /** Pool threads interleave tasks of concurrent traces; every span lands in its own trace (real threads and clock). */
    @Test
    void concurrentTracesKeepTheirTasksApart() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(4);
        int traces = 8, tasks = 200;
        List<Kept> done = new ArrayList<>();
        try {
            List<Callable<Kept>> requests = new ArrayList<>();
            for (int k = 0; k < traces; k++) {
                long stamp = k;
                requests.add(() -> {
                    Trace t = Tempo.trace(SEARCH);
                    Kept kept = Kept.of(t);
                    List<Future<?>> fs = new ArrayList<>();
                    for (int i = 0; i < tasks; i++) {
                        RunnableTask h = Tempo.runnable(MATCH, () -> {
                            Tempo.current().set(BYTES, stamp);
                            Tempo.current().span(LOAD).set(BYTES, stamp).close();
                        });
                        h.set(QUEUED, stamp);
                        fs.add(pool.submit(h));
                    }
                    for (Future<?> f : fs) f.get();
                    t.close();
                    return kept;
                });
            }
            ExecutorService requestThreads = Executors.newFixedThreadPool(traces);
            try {
                for (Future<Kept> f : requestThreads.invokeAll(requests)) done.add(f.get());
            } finally {
                requestThreads.shutdown();
            }
            for (int k = 0; k < traces; k++) {
                Kept t = done.get(k);
                long stamp = k;
                int[] handoffs = {0}, spans = {0};
                t.forEachSpan(v -> {
                    spans[0]++;
                    if (v.handoff()) {
                        handoffs[0]++;
                        assertFalse(v.neverStarted());
                        assertEquals(2, v.attributes());
                    }
                    for (int i = 0; i < v.attributes(); i++) assertEquals(stamp, v.longAttribute(i));
                    if (v.depth() == 2) assertEquals(LOAD, v.name());
                });
                assertEquals(tasks, handoffs[0]);
                assertEquals(1 + 2 * tasks, spans[0]);
                assertEquals(0, t.misuses() + t.dropped());
                assertTrue(t.ctx().lanesById().length <= 1 + 4, "lanes: " + t.ctx().lanesById().length); // root + pool
            }
        } finally {
            pool.shutdown();
        }
    }

    /** A trace for the allocation tests: tasks drawn, or cut off (limit 0). */
    private Trace allocTrace(int mode) {
        return Tempo.trace(SEARCH, opts().limit(mode == 1 ? 0 : Integer.MAX_VALUE));
    }

    /**
     * Cost promise 2: a task is the one object its submit allocates, drawn or cut off past the limit, and
     * its run on the worker (a span inside it included) allocates nothing. Cut off, the first tasks fill the
     * worker lane's room for events that only the totals read; past it, the trace's lane-less totals take
     * them, created once.
     */
    @Test
    void aTaskAllocatesItsOneObjectAndItsRunNothing() throws Exception {
        ExecutorService pool = worker("worker-1");
        int n = 2_000;
        try {
            for (int mode = 0; mode < 2; mode++) {
                for (int round = 0; round < 3; round++) { // fills the chunk pool and loads every class on the path
                    Trace warm = allocTrace(mode);
                    Task[] hs = tasks(2 * n);
                    pool.submit(() -> run(hs)).get();
                    warm.close();
                }
                Trace t = allocTrace(mode);
                Kept tKept = Kept.of(t);
                try (t) {
                    Task[] first = tasks(n);
                    pool.submit(() -> run(first)).get(); // creates the worker's lane for the trace, and fills its room
                    Task[] hs = new Task[n];
                    long submit = allocatedBy(() -> {
                        for (int i = 0; i < n; i++) hs[i] = Tempo.task(MATCH);
                    });
                    assertTrue(submit > 0 && submit % n == 0 && submit / n <= 64, "mode " + mode + ": task() allocated " + submit + " B for " + n);
                    assertEquals(0, pool.submit(() -> allocatedBy(() -> run(hs))).get(), "mode " + mode + ": bytes the tasks allocated");
                }
                assertEquals(mode == 1 ? 4 * n : 0, tKept.cutOff()); // past the limit each task and its span
                assertEquals(2 * n, tKept.total(MATCH).count());
                assertEquals(2 * n, tKept.total(LOAD).count());
                assertEquals(0, tKept.misuses() + tKept.dropped());
            }
        } finally {
            pool.shutdown();
        }
    }

    static final Runnable NOTHING = () -> { };

    /**
     * Cost promise 2 for tasks with a body: {@code Tempo.runnable} allocates the task, which is its own
     * future, and nothing else; so does a submit to {@code Tempo.executor}, whose future is the task.
     */
    /**
     * A thread that runs the tasks of other threads' traces: once it has a lane in each, running a task
     * allocates nothing, also with more traces interleaving than its slot remembers lanes of (four). A
     * lane of a later trace takes the arrays of a retired one, so it costs only itself, and a task's span
     * takes its handle from the thread's pool, filled here by an earlier trace.
     */
    @Test
    void aPoolThreadRunsTasksOfInterleavedTracesWithoutAllocating() throws Exception {
        int traces = 8, rounds = 40;
        Trace earlier = Tempo.trace(SEARCH, new Options().limit(traces * rounds));
        for (int i = 0; i < traces * rounds; i++) earlier.span(LOAD).close();
        earlier.close();
        List<java.util.concurrent.ArrayBlockingQueue<RunnableTask>> queues = new ArrayList<>();
        CountDownLatch done = new CountDownLatch(1);
        List<Thread> submitters = new ArrayList<>();
        AtomicReference<Throwable> failed = new AtomicReference<>();
        for (int i = 0; i < traces; i++) {
            java.util.concurrent.ArrayBlockingQueue<RunnableTask> q = new java.util.concurrent.ArrayBlockingQueue<>(rounds);
            queues.add(q);
            Thread th = new Thread(() -> {
                try {
                    Trace t = Tempo.trace(SEARCH, new Options());
                    for (int r = 0; r < rounds; r++) q.put(Tempo.runnable(MATCH, NOTHING));
                    done.await();
                    t.close();
                } catch (Throwable e) {
                    failed.set(e);
                }
            });
            th.start();
            submitters.add(th);
        }
        long warm = 0;
        for (int r = 0; r < rounds; r++) {
            for (java.util.concurrent.ArrayBlockingQueue<RunnableTask> q : queues) {
                RunnableTask task = q.take();
                long b = allocatedBy(task::run);
                if (r >= rounds / 2) warm += b;
            }
        }
        done.countDown();
        for (Thread th : submitters) th.join();
        assertNull(failed.get());
        assertEquals(0, warm, "bytes the worker allocated for " + traces * rounds / 2 + " tasks once it had its lanes");

        // a lane in a later trace: taken from the worker's pool, nothing allocated
        long[] lane = new long[1];
        for (int k = 0; k < 6; k++) {
            java.util.concurrent.ArrayBlockingQueue<RunnableTask> q = new java.util.concurrent.ArrayBlockingQueue<>(1);
            CountDownLatch ran = new CountDownLatch(1);
            Thread th = new Thread(() -> {
                try {
                    Trace t = Tempo.trace(SEARCH, new Options());
                    q.put(Tempo.runnable(MATCH, NOTHING));
                    ran.await();
                    t.close();
                } catch (Throwable e) {
                    failed.set(e);
                }
            });
            th.start();
            RunnableTask task = q.take();
            lane[0] = allocatedBy(task::run);
            ran.countDown();
            th.join();
        }
        assertNull(failed.get());
        assertEquals(0, lane[0], "a pool thread's lane of a new trace");
    }

    @Test
    void aRunnableTaskAndAnExecutorSubmitAllocateOneObject() throws Exception {
        ExecutorService inline = new java.util.concurrent.AbstractExecutorService() { // runs every task at once
            public void execute(Runnable r) { r.run(); }
            public void shutdown() { }
            public List<Runnable> shutdownNow() { return List.of(); }
            public boolean isShutdown() { return false; }
            public boolean isTerminated() { return false; }
            public boolean awaitTermination(long timeout, TimeUnit unit) { return true; }
        };
        ExecutorService match = Tempo.executor(inline, MATCH);
        int n = 2_000;
        RunnableTask[] rs = new RunnableTask[n];
        Future<?>[] fs = new Future<?>[n];
        for (int mode = 0; mode < 3; mode++) {
            boolean warm = false; // one clean round once compiled: the JVM allocates now and then (steadyAllocatedBy)
            for (int round = 0; round < 8; round++) {
                Trace t = allocTrace(mode);
                Kept tKept = Kept.of(t);
                try (t) {
                    // the lane's first event creates its event table, once per trace; cut off, the runs fill the
                    // lane's room for events that only the totals read, and the trace's lane-less totals take the rest
                    for (int i = 0; i < 2_100; i++) Tempo.runnable(MATCH, NOTHING).run();
                    long made = allocatedBy(() -> {
                        for (int i = 0; i < n; i++) rs[i] = Tempo.runnable(MATCH, NOTHING);
                    });
                    long ran = allocatedBy(() -> {
                        for (int i = 0; i < n; i++) rs[i].run();
                    });
                    long submitted = allocatedBy(() -> {
                        for (int i = 0; i < n; i++) fs[i] = match.submit(NOTHING);
                    });
                    if (round >= 4 && !warm)
                        warm = made > 0 && made % n == 0 && made / n <= 80 && ran == 0 && submitted == made;
                    if (round == 7 && !warm) { // warm, compiled
                        assertTrue(made > 0 && made % n == 0 && made / n <= 80, "mode " + mode + ": runnable() allocated " + made + " B for " + n);
                        assertEquals(0, ran, "mode " + mode + ": bytes the tasks allocated as they ran");
                        assertEquals(made, submitted, "mode " + mode + ": a submit allocates its task, which is the future");
                    }
                }
                for (Future<?> f : fs) assertTrue(f.isDone() && f instanceof RunnableTask);
                assertEquals(2 * n + 2_100, tKept.total(MATCH).count());
                assertEquals(0, tKept.misuses() + tKept.dropped());
            }
        }
    }

    private static Task[] tasks(int n) {
        Task[] hs = new Task[n];
        for (int i = 0; i < n; i++) hs[i] = Tempo.task(MATCH);
        return hs;
    }

    private static void run(Task[] hs) {
        for (Task h : hs) {
            Span s = h.tryBegin();
            Tempo.span(LOAD).close();
            s.close();
        }
    }

    private static int count(Trace t) {
        int[] n = {0};
        t.forEachSpan(v -> n[0]++);
        return n[0];
    }

    private static int count(Kept t) {
        int[] n = {0};
        t.forEachSpan(v -> n[0]++);
        return n[0];
    }

    // ---- totals ---------------------------------------------------------------------------------------

    @Test
    void totalsCountWhatIsAddedWithoutASpan() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.add(MATCH, 5);
        t.add(MATCH, 3);
        t.add(MATCH, 9);
        t.add(MATCH, -4); // clamped
        assertNull(onOtherThread(() -> t.add(MATCH, 11)));
        assertEquals("count=5 sum=28 mean=5 min=0 max=11 waitSum=0 waitMax=0", t.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", t.total(DECODE).toString());
        assertEquals(0, t.total((Name) null).count());
        assertEquals(0, t.total(MATCH).waitSum());
        clock.add(7);
        t.close();
        assertEquals(lines("search 0+7"), tree(tKept)); // no span, no lane
        assertEquals(1, tKept.ctx().lanesById().length);
        t.add(MATCH, 1); // after the trace's close: its handle is stale, misuse
        assertEquals(5, tKept.total(MATCH).count());
        assertEquals(1, tKept.misuses());
    }

    @Test
    void totalsAreTheSameWhateverTheTraceDraws() {
        List<String> got = new ArrayList<>();
        for (int mode = 0; mode < 2; mode++) {
            Trace t = Tempo.trace(SEARCH, opts().limit(mode == 1 ? 0 : 512)); // drawn, cut off
            Kept tKept = Kept.of(t);
            for (int i = 1; i <= 3; i++) {
                try (Span s = Tempo.span(MATCH)) {
                    clock.add(i);
                    Tempo.span(LOAD).close();
                }
            }
            t.phase(MATCH); // a phase counts towards its name
            clock.add(4);
            t.done(MATCH);
            t.add(MATCH, 10);
            t.close();
            got.add(tKept.total(MATCH).toString() + " / " + tKept.total(LOAD).count());
        }
        assertEquals(Collections.nCopies(2, "count=5 sum=20 mean=4 min=1 max=10 waitSum=0 waitMax=0 / 3"), got);
    }

    @Test
    void totalsGrowPastTheirFirstTable() {
        Trace t = Tempo.trace(SEARCH, opts());
        Name[] names = new Name[40];
        for (int i = 0; i < names.length; i++) names[i] = Tempo.name("aggregate-" + i);
        for (int round = 1; round <= 3; round++)
            for (int i = 0; i < names.length; i++) t.add(names[i], i * round);
        for (int i = 0; i < names.length; i++) {
            Tempo.Total a = t.total(names[i]);
            assertEquals(3, a.count());
            assertEquals(6L * i, a.sum());
            assertEquals(2L * i, a.mean());
            assertEquals(i, a.min());
            assertEquals(3L * i, a.max());
        }
        t.close();
    }

    @Test
    void totalsAreExactUnderContention() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        int threads = 8, adds = 20_000;
        Name[] names = {MATCH, LOAD, DECODE};
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> fs = new ArrayList<>();
            for (int k = 0; k < threads; k++) {
                fs.add(pool.submit(() -> {
                    go.await();
                    for (int i = 0; i < adds; i++) t.add(names[i % 3], i % 100);
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get();
        } finally {
            pool.shutdown();
        }
        long count = 0, sum = 0;
        for (Name n : names) {
            Tempo.Total a = t.total(n);
            count += a.count();
            sum += a.sum();
            assertEquals(0, a.min());
            assertEquals(99, a.max());
        }
        long perThreadSum = 0;
        for (int i = 0; i < adds; i++) perThreadSum += i % 100;
        assertEquals((long) threads * adds, count);
        assertEquals(threads * perThreadSum, sum);
        assertEquals(1, t.ctx().lanesById().length);
        t.close();
    }

    @Test
    void totalsAllocateNothingOnceWarm() {
        Trace t = Tempo.trace(SEARCH, opts());
        Runnable calls = () -> {
            for (int i = 0; i < 10_000; i++) t.add(MATCH, i);
        };
        calls.run();
        assertEquals(0, allocatedBy(calls));
        t.close();
    }

    @Test
    void addCountsEveryThreadWithoutALock() throws Exception {
        Name n = Tempo.name("threads-added");
        Trace t = Tempo.trace(SEARCH, opts());
        int threads = 8, adds = 50_000;
        CountDownLatch go = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Future<?>> fs = new ArrayList<>();
            for (int k = 0; k < threads; k++) {
                fs.add(pool.submit(() -> {
                    go.await();
                    for (int i = 0; i < adds; i++) t.add(n, i % 7);
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get();
        } finally {
            pool.shutdown();
        }
        long perThread = 0;
        for (int i = 0; i < adds; i++) perThread += i % 7;
        assertEquals((long) threads * adds, t.total(n).count());
        assertEquals(threads * perThread, t.total(n).sum());
        t.close();
    }

    @Test
    void runAndCallRunTheBodyOutsideATrace() {
        Name timed = Tempo.name("timed-body");
        assertEquals(42, (int) Tempo.call(timed, () -> 42));
        int[] ran = {0};
        Tempo.run(timed, () -> {
            ran[0]++;
        });
        assertEquals(1, ran[0]);
        IOException e = assertThrows(IOException.class, () -> Tempo.run(timed, () -> {
            throw new IOException("unwrapped");
        }));
        assertEquals("unwrapped", e.getMessage());
        assertEquals("x", Tempo.call("timed-string", () -> "x"));
        assertSame(NOOP, Tempo.current());
    }

    @Test
    void spansOutsideATraceAllocateNothingOnceWarm() {
        Name outside = Tempo.name("outside-alloc");
        Runnable calls = () -> {
            for (int i = 0; i < 10_000; i++) {
                Tempo.span(outside).close();
                Tempo.span("outside-alloc").close();
            }
        };
        for (int i = 0; i < 3; i++) calls.run();
        assertEquals(0, allocatedBy(calls));
    }

    // ---- CPU time -------------------------------------------------------------------------------------

    /** {@code name=cpu} per span in visiting order. */
    static String cpus(Trace t) {
        StringBuilder b = new StringBuilder();
        t.forEachSpan(s -> b.append(b.length() == 0 ? "" : " ").append(s.name()).append('=').append(s.cpuNanos()));
        return b.toString();
    }

    static String cpus(Kept t) {
        StringBuilder b = new StringBuilder();
        t.forEachSpan(s -> b.append(b.length() == 0 ? "" : " ").append(s.name()).append('=').append(s.cpuNanos()));
        return b.toString();
    }

    @Test
    void cpuTimeIsMeasuredAtLaneRootsAndOnRequest() throws Exception {
        Clock cpu = new Clock();
        Trace t = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true));
        Kept tKept = Kept.of(t);
        Span s = t;
        Span a = s.span(LOAD);
        cpu.add(5);
        clock.add(10);
        a.close();
        Span b = s.span(MATCH).cpu();
        cpu.add(3);
        clock.add(4);
        b.close();
        Span c = s.span(JOIN).cpu().cpu(); // asking twice keeps the first read
        c.span(SCORE).cpu();
        cpu.add(2);
        c.close(); // heals SCORE, which is measured too
        Task h = Tempo.task(DECODE);
        assertNull(onThread("worker", () -> {
            Span w = h.tryBegin();
            cpu.add(7);
            clock.add(9);
            w.close();
        }));
        Span open = s.span(RERANK).cpu();
        cpu.add(1);
        assertEquals("search=-1 load=-1 match=3 join=2 score=2 decode=7 rerank=-1", cpus(t)); // open: not yet
        open.close();
        t.close();
        assertEquals("search=18 load=-1 match=3 join=2 score=2 decode=7 rerank=1", cpus(tKept));
        assertEquals(1, tKept.misuses());
    }

    @Test
    void cpuTimeIsOffUnlessAskedFor() {
        Clock cpu = new Clock();
        Options[] options = {
                opts().cpuClock(cpu),                // off by default: not even on request
                opts().cpuClock(cpu).cpu(true),      // on: the root, and the span that asks
                opts().cpuClock(cpu).cpu(false),     // off
                opts().cpuClock(() -> -1).cpu(true), // a clock that reads -1: not measured
        };
        List<String> got = new ArrayList<>();
        for (Options o : options) {
            Trace t = Tempo.trace(SEARCH, o);
            Kept tKept = Kept.of(t);
            cpu.add(1);
            Span x = t.span(LOAD).cpu();
            cpu.add(4);
            x.close();
            t.close();
            got.add(cpus(tKept));
        }
        assertEquals(List.of("search=-1 load=-1", "search=5 load=4", "search=-1 load=-1", "search=-1 load=-1"), got);
    }

    @Test
    void realCpuTimeIsReadFromTheThread() {
        assumeTrue(Tempo.Cpu.now() >= 0, "thread CPU time is not supported here");
        Trace t = Tempo.trace(SEARCH, opts().cpu(true));
        Kept tKept = Kept.of(t);
        Span s = t.span(LOAD).cpu();
        long x = 1;
        for (int i = 0; i < 1_000_000; i++) x = x * 31 + i;
        s.set(BYTES, x).close();
        t.close();
        tKept.forEachSpan(v -> assertTrue(v.cpuNanos() >= 0, v.name() + " cpu " + v.cpuNanos()));
    }

    @Test
    void tempoLoadsAndRecordsWithoutJavaManagement() throws Exception {
        String java = Paths.get(System.getProperty("java.home"), "bin", "java").toString();
        String cp = location(WithoutManagement.class) + File.pathSeparator + location(Tempo.class);
        Process p = new ProcessBuilder(java, "--limit-modules", "java.base", "-cp", cp, WithoutManagement.class.getName())
                .redirectErrorStream(true).start();
        String out = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
        assertTrue(p.waitFor(60, TimeUnit.SECONDS), out);
        assertEquals(0, p.exitValue(), out);
        assertEquals("management=false search cpu=-1 decode cpu=-1", out);
    }

    static String location(Class<?> c) throws Exception {
        return Paths.get(c.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
    }

    @Test
    void spansPastTheLimitAndAddsAllocateNothingOnceWarm() {
        Name agg = Tempo.name("alloc-agg"), heard = Tempo.name("alloc-heard");
        Trace t = Tempo.trace(SEARCH, opts().limit(512));
        Kept tKept = Kept.of(t);
        Span s = t;
        Runnable calls = () -> {
            for (int i = 0; i < 10_000; i++) {
                s.span(agg).close();
                Span h = s.span(heard);
                clock.add(1);
                h.close();
                t.add(heard, 1);
            }
        };
        for (int i = 0; i < 3; i++) calls.run();
        assertEquals(0, allocatedBy(calls));
        t.close();
        assertEquals(80_000, tKept.total(heard).sum());
    }

    // ---- release and memory ---------------------------------------------------------------------------

    /** A trace's handle reads empty once the trace closed, each read of the trace misuse; a span's elapsed time is no read of it. */
    @Test
    void aClosedTracesHandleReadsEmpty() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.span(DECODE).close();
        clock.add(5);
        assertEquals(5, t.elapsedNanos());
        t.close();
        assertEquals(5, tKept.elapsedNanos());
        assertEquals(0, t.elapsedNanos()); // its lane retired with the trace
        assertEquals(0, tKept.misuses());
        assertEquals("", tree(t));
        assertSame(NOOP, t.span(LOAD)); // use after close
        assertEquals(2, tKept.misuses());
    }

    /** Bytes {@code body} allocates on this thread, net of the probe's own allocation. */
    /**
     * {@link #allocatedBy} of a body that can run again, run up to five times until one window is clean:
     * the JVM itself allocates now and then on a thread that allocates nothing (tens to hundreds of bytes
     * at a deoptimization or a compiled transition), while a body that allocates does so every time.
     */
    static long steadyAllocatedBy(Runnable body) {
        long bytes = allocatedBy(body);
        for (int i = 1; i < 5 && bytes != 0; i++) bytes = allocatedBy(body);
        return bytes;
    }

    static long allocatedBy(Runnable body) {
        java.lang.management.ThreadMXBean bean = ManagementFactory.getThreadMXBean();
        assumeTrue(bean instanceof com.sun.management.ThreadMXBean);
        com.sun.management.ThreadMXBean mx = (com.sun.management.ThreadMXBean) bean;
        assumeTrue(mx.isThreadAllocatedMemorySupported() && mx.isThreadAllocatedMemoryEnabled());
        long tid = Thread.currentThread().getId();
        long a = mx.getThreadAllocatedBytes(tid), b = mx.getThreadAllocatedBytes(tid);
        body.run();
        long c = mx.getThreadAllocatedBytes(tid);
        return (c - b) - (b - a);
    }

    @Test
    void recordedSpansAllocateNothingOnceWarm() {
        int spans = 8_000;
        for (int round = 0; round < 3; round++) { // fills the chunk and handle pools, loads every class on the path
            Trace warm = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
            record(warm, spans + 1);
            warm.close();
        }

        Trace t = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
        record(t, 1); // creates the event table
        assertEquals(0, allocatedBy(() -> record(t, spans)), "bytes allocated by " + spans + " spans");
        t.close();
    }

    @Test
    void spansPastTheLimitAllocateNothing() {
        Trace t = Tempo.trace(SEARCH, opts().limit(0));
        Kept tKept = Kept.of(t);
        Span c = t;
        Runnable calls = () -> {
            for (int i = 0; i < 8_000; i++) {
                c.span(MATCH).close();
                Tempo.span(MATCH).close();
                NOOP.span(LOAD).set(BYTES, i).fail().close();
            }
        };
        calls.run();
        assertEquals(0, steadyAllocatedBy(calls));
        t.close();
        assertEquals(0, tKept.misuses());
        assertTrue(tKept.cutOff() >= 32_000 && tKept.cutOff() % 16_000 == 0, "cut off " + tKept.cutOff());
        assertEquals(tKept.cutOff(), tKept.total(MATCH).count());
        assertEquals(0, tKept.total(LOAD).count());
    }

    /** Cost promise 1: a trace's start and close, a span in it included, allocate nothing once the thread is warm. */
    @Test
    void aTraceStartAndCloseAllocateNothingOnceWarm() {
        Options o = opts();
        Runnable lifecycle = () -> {
            Trace t = Tempo.trace(SEARCH, o);
            t.span(LOAD).close();
            t.close();
        };
        for (int i = 0; i < 1_000; i++) lifecycle.run();
        assertEquals(0, steadyAllocatedBy(lifecycle), "bytes of a trace's start and close");
    }

    private void record(Span root, int spans) {
        for (int i = 0; i < spans; i++) {
            try (Span s = root.span(LOAD)) {
                s.set(BYTES, i);
                clock.add(1);
            }
            root.span(MATCH).close();
        }
    }
}
