package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.RunnableTask;
import io.github.dualuse.tempo.Tempo.Task;
import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.allocatedBy;
import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.onThread;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The limit: spans, phases, nested Trace Blocks and tasks past it are cut off, counted as cut off and still
 * in the totals; in strict mode a record past it throws.
 */
class LimitTest {

    static final Name SEARCH = TempoTest.SEARCH, DECODE = TempoTest.DECODE, RERANK = TempoTest.RERANK,
            LOAD = TempoTest.LOAD, MATCH = TempoTest.MATCH, BYTES = TempoTest.BYTES, INDEX = Tempo.name("index");

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts(int limit) {
        return new Options().clock(clock).limit(limit);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    /** Opens and closes a detail span {@code name} under {@code s} for each duration, one tick apart. */
    private void spans(Span s, Name name, long... durations) {
        for (long d : durations) {
            Span x = s.span(name);
            clock.add(d);
            x.close();
            clock.add(1);
        }
    }

    /** Past the limit a span is cut off: not drawn, counted as dropped, and still in the totals of its name. */
    @Test
    void spansPastTheLimitAreCutOffAndStillCounted() {
        Trace t = Tempo.trace(SEARCH, opts(3));
        Kept tKept = Kept.of(t);
        spans(t, LOAD, 4, 1, 6, 2, 9, 3, 5);
        t.span(DECODE).close(); // late: the limit is spent first come, first served
        t.close();
        assertEquals(lines(
                "search 0+37",
                "  load 0+4",
                "  load 5+1",
                "  load 7+6"), tree(tKept));
        assertEquals(5, tKept.cutOff());
        assertEquals(0, t.ctx().unspent());
        assertEquals("count=7 sum=30 mean=4 min=1 max=9 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals("count=1 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
        assertEquals(tKept.total(LOAD).toString(), tKept.snapshot().total(LOAD).toString());
        assertTrue(tKept.toHeader().contains(";x=0.5;"), tKept.toHeader());
        assertEquals(5, tKept.snapshot().cutOff());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** Every span counts against the limit; past it, a span is cut off with everything under it. */
    @Test
    void aSpanPastTheLimitIsCutOffWithEverythingUnderIt() {
        Trace t = Tempo.trace(SEARCH, opts(2));
        Kept tKept = Kept.of(t);
        Span s = t;
        Span m = s.span(MATCH);      // the limit's first row
        spans(m, LOAD, 3);           // and its last
        spans(m, LOAD, 5, 2, 7);     // past it: cut off
        Span d = m.span(DECODE);     // cut off, and so is its child, whatever the limit
        assertEquals(Tempo.Lane.FRAME, d.row);
        spans(d, LOAD, 1);
        d.close();
        m.close();
        spans(s, LOAD, 6);
        t.close();
        assertEquals(lines(
                "search 0+30",
                "  match 0+23",
                "    load 0+3"), tree(tKept));
        assertEquals(6, tKept.cutOff());
        assertEquals(0, t.ctx().unspent());
        assertEquals("count=6 sum=24 mean=4 min=1 max=7 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * A nested Trace Block opened under a cut-off span is cut off too, with all it opens, whatever limit its
     * Options name (it has none of its own); it still counts its own totals.
     */
    @Test
    void aNestedTraceBlockUnderACutOffSpanIsCutOffAndKeepsItsTotals() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Kept tKept = Kept.of(t);
        Span s = t;
        for (int i = 0; i < 2; i++) {
            Span m = s.span(MATCH);
            spans(m, LOAD, 2 + i);
            Trace d = Tempo.trace(DECODE, new Options().limit(10));
            Kept dKept = Kept.of(d);
            assertEquals(Tempo.Lane.FRAME, d.row);
            Span r = d.span(RERANK);
            assertEquals(Tempo.Lane.FRAME, r.row);
            clock.add(3);
            r.close();
            d.close();
            assertEquals(3, dKept.elapsedNanos());
            assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", dKept.total(DECODE).toString());
            assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", dKept.total(RERANK).toString());
            assertEquals(dKept.total(RERANK).toString(), dKept.snapshot().total(RERANK).toString());
            assertEquals(0, dKept.total(MATCH).count());
            assertEquals("v1;x=0.1;T=%3F;N=%3F;S=00.0.0;e=1", dKept.toHeader()); // nothing to draw: the fallback, rerank dropped
            assertEquals(1, dKept.cutOff());
            assertEquals(3, dKept.snapshot().elapsedNanos());
            assertEquals(dKept.toRuntime(9), dKept.snapshot().toRuntime(9));
            m.close();
        }
        t.close();
        assertEquals(lines("search 0+13"), tree(tKept));
        assertEquals(8, tKept.cutOff());
        assertEquals("count=2 sum=13 mean=6 min=6 max=7 waitSum=0 waitMax=0", tKept.total(MATCH).toString());
        assertEquals("count=2 sum=5 mean=2 min=2 max=3 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", tKept.total(RERANK).toString());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * A phase is a row like a span: past the limit it is cut off, and so is every phase of a cut-off span;
     * all count in the totals and as cut off, and stay boundaries of their span.
     */
    @Test
    void phasesPastTheLimitAndOfACutOffSpanCountInTheTotals() {
        Trace t = Tempo.trace(SEARCH, opts(1));
        Kept tKept = Kept.of(t);
        Span s = t;
        spans(s, LOAD, 0, 1);       // the first is recorded, the second cut off
        s.done(DECODE);             // names the time so far, cut off
        spans(s, LOAD, 2, 0, 1);
        s.done(RERANK);
        spans(s, LOAD, 3);          // unphased
        s.phase(MATCH);
        spans(s, LOAD, 4);
        s.done(MATCH);
        Span x = s.span(DECODE);    // cut off, with phases
        x.phase(MATCH);
        clock.add(2);
        x.done();
        clock.add(1);
        x.done(RERANK);             // names the time since the last boundary
        x.close();
        t.close();
        assertEquals(lines(
                "search 0+21",
                "  load 0+0"), tree(tKept));
        assertEquals(12, tKept.cutOff()); // six loads, the decode span and five phases
        assertEquals("count=7 sum=11 mean=1 min=0 max=4 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals("count=2 sum=7 mean=3 min=2 max=5 waitSum=0 waitMax=0", tKept.total(MATCH).toString());
        assertEquals("count=2 sum=7 mean=3 min=1 max=6 waitSum=0 waitMax=0", tKept.total(RERANK).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** A lane takes the limit in batches and gives back what it holds as it goes idle: none is stranded. */
    @Test
    void idleLanesGiveBackTheRowsTheyHold() throws Exception {
        int limit = 4096, lanes = 10; // batches of 4
        Trace t = Tempo.trace(SEARCH, opts(limit));
        Kept tKept = Kept.of(t);
        Span s = t;
        Task[] hs = new Task[lanes];
        for (int i = 0; i < lanes; i++) hs[i] = Tempo.task(MATCH);
        assertEquals(limit - 2 * lanes, t.ctx().unspent()); // a task takes two rows at its submit: none left held
        for (int i = 0; i < lanes; i++) {
            int before = limit - 2 * lanes - i;
            Task h = hs[i];
            assertNull(onThread("worker-" + i, () -> {
                try (Span w = h.tryBegin()) { // its row was taken at the submit
                    w.span(LOAD).close();
                    assertEquals(before - 4, t.ctx().unspent()); // the lane holds the rest of its batch while open
                }
            }));
        }
        assertEquals(limit - 3 * lanes, t.ctx().unspent()); // one row used per lane, the rest given back when idle
        for (int i = 0; i < 5_000; i++) s.span(LOAD).close();
        t.close();
        int[] rows = {0};
        tKept.forEachSpan(v -> {
            if (v.name() == LOAD) rows[0]++;
        });
        assertEquals(limit - 2 * lanes, rows[0]);
        assertEquals(5_000 + lanes - rows[0], tKept.cutOff());
        assertEquals(5_000 + lanes, tKept.total(LOAD).count());
        assertEquals(0, t.ctx().unspent());
    }

    /** Lanes refill their batches concurrently; every span is recorded or cut off, and the limit is conserved. */
    @Test
    void contendedLimitIsSpentExactlyOnce() throws Exception {
        int threads = 8, tasks = 200, perTask = 20, limit = 4096, batch = 4;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            Trace t = Tempo.trace(SEARCH, new Options().limit(limit));
            Kept tKept = Kept.of(t);
            CountDownLatch go = new CountDownLatch(1);
            List<Future<?>> fs = new ArrayList<>();
            for (int i = 0; i < tasks; i++) {
                Runnable task = Tempo.runnable(MATCH, () -> {
                    for (int k = 0; k < perTask; k++) Tempo.current().span(LOAD).close();
                });
                fs.add(pool.submit(() -> {
                    go.await();
                    task.run();
                    return null;
                }));
            }
            go.countDown();
            for (Future<?> f : fs) f.get();
            t.close();
            int[] rows = {0};
            tKept.forEachSpan(v -> {
                if (v.name() == LOAD) rows[0]++;
            });
            assertEquals(tasks * perTask, rows[0] + tKept.cutOff());
            assertTrue(tKept.cutOff() > 0);
            assertEquals(limit, 2 * tasks + rows[0] + t.ctx().unspent()); // every lane is idle: nothing is held
            // the handoffs took theirs first; the workers and the request thread each hold less than a batch
            assertTrue(rows[0] >= limit - 2 * tasks - (threads + 1) * (batch - 1), "recorded " + rows[0]);
            assertEquals(tasks * perTask, tKept.total(LOAD).count());
            assertEquals(0, tKept.misuses() + tKept.dropped());
        } finally {
            pool.shutdown();
        }
    }

    /** A cut-off span measures no CPU time: {@link Span#cpu()} on it reads no clock. */
    @Test
    void aCutOffSpanReadsNoCpuClock() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        int[] reads = {0};
        Trace t = Tempo.trace(SEARCH, opts(0).cpuClock(() -> {
            reads[0]++;
            return cpu.t;
        }).cpu(true));
        Kept tKept = Kept.of(t);
        Span s = t;
        int before = reads[0];
        for (long d : new long[] {3, 4}) {
            Span x = s.span(LOAD).cpu();
            cpu.add(d - 1);
            clock.add(d);
            x.close();
        }
        assertEquals(before, reads[0]);
        s.span(LOAD).close();
        t.add(LOAD, 10);         // lane-less, beside the cut-off spans
        t.close();
        assertEquals("count=4 sum=17 mean=4 min=0 max=10 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals(tKept.total(LOAD).toString(), tKept.snapshot().total(LOAD).toString());
    }

    /** Spans cut off in many nested Trace Blocks are events on their lane: nothing is left out of the totals. */
    @Test
    void spansCutOffInManyNestedTraceBlocksAreAllCounted() {
        Trace t = Tempo.trace(SEARCH, opts(0)); // the nested Trace Blocks are cut off too
        int opened = 5_000;
        Kept tKept = Kept.of(t);
        for (int i = 0; i < opened; i++) {
            Trace m = Tempo.trace(MATCH);
            Kept mKept = Kept.of(m);
            Span x = m.span(LOAD);
            clock.add(1);
            x.close();
            m.close();
            if (i == 0) assertEquals("count=1 sum=1 mean=1 min=1 max=1 waitSum=0 waitMax=0", mKept.total(LOAD).toString());
        }
        t.close();
        int[] rows = {0};
        tKept.forEachSpan(v -> {
            if (v.name() == LOAD) rows[0]++;
        });
        assertEquals(0, rows[0]);
        assertEquals(2 * opened, tKept.cutOff());
        assertEquals(0, tKept.dropped());
        assertEquals("count=5000 sum=5000 mean=1 min=1 max=1 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
        assertEquals(0, tKept.misuses());
    }

    @Test
    void traceAggregateSumsInPlaceWhatTheSnapshotSums() {
        Trace t = Tempo.trace(SEARCH, opts(7)); // two spans, two tasks (two rows each) and one span
        Span s = t;
        Kept tKept = Kept.of(t);
        Span a = s.span(MATCH);
        clock.add(3);
        a.close();
        Span c = s.span(MATCH).cancel(); // cancelled, but not a task: it counts
        clock.add(2);
        c.close();
        Task h = Tempo.task(MATCH);
        clock.add(4);
        Span b = h.tryBegin();               // inline task: waited 4, ran 5
        clock.add(5);
        b.close();
        Task g = Tempo.task(MATCH);
        clock.add(6);
        g.cancel();                       // a cancelled task: its wait counts, its row does not
        spans(s, MATCH, 1, 7);            // recorded, then cut off
        t.add(MATCH, 9);
        Span open = s.span(MATCH);        // open: left out
        clock.add(20);
        String expected = "count=6 sum=27 mean=4 min=1 max=9 waitSum=10 waitMax=6";
        assertEquals(expected, t.total(MATCH).toString());
        assertEquals(expected, t.snapshot().total(MATCH).toString());
        assertEquals(expected, t.snapshot().total("match").toString());
        open.close();
        t.close();
        assertEquals("count=7 sum=47 mean=6 min=1 max=20 waitSum=10 waitMax=6", tKept.total(MATCH).toString());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** Trace.total reads the lanes in place: one result object per call, however large the trace. */
    @Test
    void traceAggregateCopiesNothing() {
        Trace t = Tempo.trace(SEARCH, opts(100));
        Kept tKept = Kept.of(t);
        Span s = t;
        for (int i = 0; i < 5_000; i++) {
            s.span(MATCH).set(DECODE, i).close();
            spans(s, LOAD, 1);
        }
        t.add(LOAD, 1);
        int calls = 1_000;
        Runnable reads = () -> {
            for (int i = 0; i < calls; i++) t.total(LOAD);
        };
        for (int i = 0; i < 3; i++) reads.run();
        long bytes = allocatedBy(reads);
        assertTrue(bytes <= 72L * calls, bytes + " B for " + calls + " calls");
        assertEquals("count=5001 sum=5001 mean=1 min=1 max=1 waitSum=0 waitMax=0", t.total(LOAD).toString());
        t.close();
        assertEquals("count=5001 sum=5001 mean=1 min=1 max=1 waitSum=0 waitMax=0", tKept.total(LOAD).toString());
    }

    @Test
    void cutOffSpansAllocateNothingOnceWarm() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Kept tKept = Kept.of(t);
        Span s = t;
        Runnable cuts = () -> {
            for (int i = 0; i < 10_000; i++) {
                Span m = s.span(MATCH);
                m.span(LOAD).close();
                m.close();
            }
        };
        for (int i = 0; i < 3; i++) cuts.run();
        assertEquals(0, allocatedBy(cuts));
        t.close();
        assertEquals(80_000, tKept.cutOff());
        assertEquals(40_000, tKept.total(LOAD).count());
    }

    // ---- tasks past the limit -----------------------------------------------------------------------

    /**
     * Past the limit a task is cut off wherever it runs, on two workers or the submitting thread
     * (caller-runs): drawn nowhere, its run and queue wait in the totals; a task submitted under a span
     * cut off is cut off with it.
     */
    @Test
    void tasksPastTheLimitAreCutOffWithTheirWaitsInTheTotals() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(2));
        Kept tKept = Kept.of(t);
        Span s = t;
        RunnableTask first = Tempo.runnable(MATCH, () -> clock.add(1)); // the limit: its record and its run
        Task[] load = new Task[3];
        for (int i = 0; i < 3; i++) {
            clock.add(10);
            load[i] = Tempo.task(LOAD);    // submitted at 10, 20, 30
        }
        clock.add(10);
        assertNull(onThread("w1", () -> {
            clock.add(5);
            Span x = load[0].tryBegin();     // waited 35
            assertEquals(Tempo.Lane.FRAME, x.row);
            clock.add(15);
            x.fail().close();
        }));
        assertNull(onThread("w2", () -> {
            Span x = load[1].tryBegin();     // waited 40
            clock.add(5);
            x.fail().close();
        }));
        Span x = load[2].tryBegin();         // caller-runs, waited 35
        clock.add(10);
        x.fail().close();
        Span rerank = s.span(RERANK);
        Task m1 = Tempo.task(MATCH), m2 = Tempo.task(MATCH);
        clock.add(2);
        assertNull(onThread("w1", () -> {
            m1.tryBegin().fail().close();    // waited 2
            clock.add(3);
            Span y = m2.tryBegin();          // waited 5
            clock.add(4);
            y.close();
        }));
        rerank.close();
        assertNull(onThread("w1", first::run));
        t.close();
        assertEquals(lines(
                "search 0+85",
                "  match 0+1 handoff~84 @w1"), tree(tKept));
        assertEquals("count=3 sum=30 mean=10 min=5 max=15 waitSum=110 waitMax=40", tKept.total(LOAD).toString());
        assertEquals(tKept.total(LOAD).toString(), tKept.snapshot().total(LOAD).toString());
        assertEquals("count=3 sum=5 mean=1 min=0 max=4 waitSum=91 waitMax=84", tKept.total(MATCH).toString());
        assertEquals(tKept.total(MATCH).toString(), tKept.snapshot().total(MATCH).toString());
        assertEquals(6, tKept.cutOff()); // the three loads, rerank and the two handoffs under it
        assertTrue(tKept.toHeader().contains(";x=0.6;"), tKept.toHeader());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * A task submitted under a record cut off is cut off with it wherever it runs: begun inline under a
     * recorded span while a refund has made rows available again, its spans are still cut off, and they
     * count in the totals of the nested Trace Block it was submitted in.
     */
    @Test
    void aTaskSubmittedUnderACutOffRecordStaysCutOffWhereverItRuns() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(4096)); // lanes take batches of 4
        Task w = Tempo.task(MATCH);
        Kept tKept = Kept.of(t);
        CountDownLatch holding = new CountDownLatch(1), go = new CountDownLatch(1);
        Throwable[] failed = {null};
        Thread worker = new Thread(() -> {
            try (Span x = w.tryBegin()) {
                Tempo.span(LOAD).close();     // takes a batch of 4 and keeps 3
                holding.countDown();
                go.await();
            } catch (Throwable e) {
                failed[0] = e;
            }
        }, "w1");
        worker.start();
        holding.await();
        Span m = t.span(MATCH);
        while (t.cutOff() == 0) Tempo.span(LOAD).close(); // spends the rest
        Span x = Tempo.span(DECODE);         // cut off
        Trace b = Tempo.trace(RERANK);       // under it: cut off
        Task h = Tempo.task(LOAD);           // under it: cut off
        Tempo.Scope rb = b.stop();           // its record, read below after its depth opened again
        b.close();
        x.close();
        go.countDown();
        worker.join();                       // its lane is idle: the rows it kept are back
        assertNull(failed[0]);
        assertEquals(3, t.ctx().unspent());
        try (Span r = h.tryBegin()) {        // inline under the recorded match
            Tempo.span(DECODE).close();
        }
        m.close();
        t.close();
        String tree = tree(tKept);
        assertFalse(tree.contains("decode") || tree.contains("rerank"), tree);
        assertEquals(3, t.ctx().unspent());
        assertEquals(2, rb.cutOff());        // the handoff and the decode in its task
        assertEquals(1, t.ctx().total(DECODE.id, rb).count());
        assertEquals(2, tKept.total(DECODE).count());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * All that opens in a task cut off is cut off with it, begun inline under a recorded span or not:
     * spans, a nested Trace Block and what opens in it, and the tasks submitted there. Each counts as cut
     * off and in the totals of its name.
     */
    @Test
    void allThatOpensInACutOffTaskIsCutOff() {
        Trace t = Tempo.trace(SEARCH, opts(1));
        Kept tKept = Kept.of(t);
        Span m = t.span(MATCH);              // the limit's one row
        Task h = Tempo.task(LOAD);           // past it
        try (Span r = h.tryBegin()) {        // inline under match
            Tempo.span(DECODE).close();
            try (Trace b = Tempo.trace(RERANK)) {
                b.span(DECODE).close();
                assertEquals(1, b.cutOff());
            }
            Tempo.task(RERANK).tryBegin().close();
        }
        m.close();
        t.close();
        assertEquals(lines(
                "search 0+0",
                "  match 0+0"), tree(tKept));
        assertEquals(5, tKept.cutOff()); // load, decode, the nested Trace Block, the decode in it, the task
        assertEquals(1, tKept.total(LOAD).count());
        assertEquals(2, tKept.total(DECODE).count());
        assertEquals(2, tKept.total(RERANK).count()); // the nested Trace Block and the task
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * Tasks cut off that never ran are drawn nowhere: cancelled or rejected, their waits count until
     * then; never started, they have no wait yet. Only their waits reach the totals, as for rows.
     */
    @Test
    void cutOffTasksThatNeverRanCountOnlyTheirWaits() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1).cpu(false)); // rerank's
        Span rerank = t.span(RERANK);
        Kept tKept = Kept.of(t);
        clock.add(10_000);
        Task a = Tempo.task(LOAD);
        clock.add(10_000);
        Task b = Tempo.task(LOAD);
        clock.add(10_000);
        a.cancel();                                    // waited 20
        clock.add(20_000);
        assertNull(onThread("canceller", b::reject));  // waited 30
        clock.add(10_000);
        Tempo.task(MATCH);                             // never started
        clock.add(10_000);
        Tempo.task(MATCH);
        clock.add(5_000);
        Tempo.task(DECODE);                            // never started
        clock.add(5_000);
        Task e = Tempo.task(DECODE);
        clock.add(5_000);
        e.cancel();                                    // waited 5
        clock.add(5_000);
        rerank.close();
        clock.add(10_000);
        t.close();
        assertEquals(lines(
                "search 0+100000",
                "  rerank 0+90000"), tree(tKept));
        assertTrue(tKept.toHeader().contains(";x=0.6;"), tKept.toHeader());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=50000 waitMax=30000", tKept.total(LOAD).toString());
        assertEquals(tKept.total(LOAD).toString(), tKept.snapshot().total(LOAD).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", tKept.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=5000 waitMax=5000", tKept.snapshot().total(DECODE).toString());
        assertEquals(6, tKept.cutOff());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /**
     * A task cut off and begun on a thread outside the trace: its spans and the tasks submitted in it are
     * cut off too, wherever those run, and all count in the totals.
     */
    @Test
    void aCutOffTaskOnAnotherThreadCutsOffItsSpansAndTasks() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).cpu(false));
        Kept tKept = Kept.of(t);
        Task h = Tempo.task(MATCH);
        Task[] g = new Task[1];
        assertNull(onThread("w1", () -> {
            clock.add(10_000);
            try (Span x = h.tryBegin()) {
                Span d = x.span(DECODE);
                assertEquals(Tempo.Lane.FRAME, d.row);
                clock.add(5_000);
                d.close();
                Span l = x.span(LOAD);
                clock.add(3_000);
                l.close();
                g[0] = Tempo.task(LOAD);
            }
        }));
        assertNull(onThread("w2", () -> {
            clock.add(2_000);
            Span y = g[0].tryBegin();
            clock.add(4_000);
            y.close();
        }));
        clock.add(6_000);
        t.close();
        assertEquals(lines("search 0+30000"), tree(tKept));
        assertTrue(tKept.toHeader().contains(";x=0.4;"), tKept.toHeader());
        assertEquals("count=1 sum=8000 mean=8000 min=8000 max=8000 waitSum=10000 waitMax=10000", tKept.total(MATCH).toString());
        assertEquals(1, tKept.total(DECODE).count());
        assertEquals("count=2 sum=7000 mean=3500 min=3000 max=4000 waitSum=2000 waitMax=2000", tKept.total(LOAD).toString());
        assertEquals(tKept.total(LOAD).toString(), tKept.snapshot().total(LOAD).toString());
        assertEquals(4, tKept.cutOff());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** Tasks cut off in different phases of a span count in its totals alike, wherever they ran. */
    @Test
    void tasksCutOffAcrossPhasesCountInTheTotals() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1)); // too few rows for a task (two), enough for the phase
        Span s = t;
        Kept tKept = Kept.of(t);
        Task h1 = Tempo.task(LOAD);
        clock.add(5);
        Span x = h1.tryBegin(); // caller-runs
        clock.add(5);
        x.close();
        Task h2 = Tempo.task(LOAD);
        assertNull(onThread("w1", () -> {
            clock.add(2);
            Span y = h2.tryBegin();
            clock.add(8);
            y.close();
        }));
        s.done(DECODE);
        Task h3 = Tempo.task(LOAD);
        assertNull(onThread("w1", () -> {
            clock.add(1);
            h3.tryBegin().close();
        }));
        clock.add(1);
        t.close();
        assertEquals(lines(
                "search 0+22",
                "  decode 0+20 phase"), tree(tKept));
        assertEquals("count=3 sum=13 mean=4 min=0 max=8 waitSum=8 waitMax=5", tKept.total(LOAD).toString());
        assertEquals(3, tKept.cutOff());
        assertEquals(0, tKept.misuses() + tKept.dropped());
    }

    /** Pool threads run tasks past the limit while a render loops: each task is counted once, nothing is lost. */
    @Test
    void contendedCutOffTasksAreCountedOnce() throws Exception {
        int threads = 8, tasks = 2000, limit = 100, recorded = limit / 2; // two rows per task
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            Trace t = Tempo.trace(SEARCH, new Options().limit(limit).cpu(false));
            Kept tKept = Kept.of(t);
            java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
            java.util.concurrent.atomic.AtomicReference<Throwable> thrown = new java.util.concurrent.atomic.AtomicReference<>();
            List<Runnable> submitted = new ArrayList<>(); // all submitted first: the limit goes to the first handoffs
            for (int i = 0; i < tasks; i++) submitted.add(Tempo.runnable(MATCH, () -> Tempo.current().span(LOAD).close()));
            Thread runner = new Thread(() -> {
                try {
                    List<Future<?>> fs = new ArrayList<>();
                    for (Runnable task : submitted) fs.add(pool.submit(task));
                    for (Future<?> f : fs) f.get();
                } catch (Throwable e) {
                    thrown.set(e);
                } finally {
                    stop.set(true);
                }
            }, "runner");
            runner.start();
            while (!stop.get()) { // the trace's thread renders while the tasks commit on the pool
                TempoTest.assertWellFormed(t);
                WireDecoder.decode(t.toHeader());
            }
            runner.join();
            t.close();
            if (thrown.get() != null) throw new AssertionError(thrown.get());
            long[] handoffs = {0};
            tKept.forEachSpan(v -> {
                if (v.handoff()) handoffs[0]++;
            });
            assertEquals(recorded, handoffs[0]);
            assertEquals(2 * tasks - recorded, tKept.cutOff()); // the handoffs past the limit, and the spans in all of them
            assertEquals(tasks, tKept.total(MATCH).count());
            assertEquals(tasks, tKept.total(LOAD).count());
            Map<String, Object> doc = WireDecoder.decode(tKept.toHeader());
            assertEquals(0L, doc.get("folded"));
            assertEquals((long) (2 * tasks - recorded), doc.get("dropped"));
            assertEquals(0, tKept.misuses());
        } finally {
            pool.shutdown();
        }
    }

    /** A task cut off that then gets no lane is counted once, as cut off at its submit; its wait still counts. */
    @Test
    void cutOffTasksPastTheLaneCapAreCountedOnce() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).lanes(2).cpu(false));
        Kept tKept = Kept.of(t);
        Task a = Tempo.task(MATCH), b = Tempo.task(MATCH), c = Tempo.task(MATCH);
        clock.add(4_000);
        assertNull(onThread("w1", () -> a.tryBegin().close()));
        clock.add(3_000);
        assertNull(onThread("w2", () -> assertSame(NOOP, b.tryBegin())));
        c.tryBegin().close(); // caller-runs
        t.close();
        assertEquals(lines("search 0+7000"), tree(tKept));
        assertEquals(0, tKept.dropped());
        assertEquals(3, tKept.cutOff());
        assertEquals("count=2 sum=0 mean=0 min=0 max=0 waitSum=18000 waitMax=7000", tKept.total(MATCH).toString());
        assertTrue(tKept.toHeader().contains(";x=0.3;"), tKept.toHeader());
        assertEquals(0, tKept.misuses());
    }

    // ---- the lane limit ------------------------------------------------------------------------------

    /**
     * A task with a body begun on a thread past the lane limit is cut off and counted so, its queue wait and
     * the body's run in the totals of its name, whichever way the body is called; spans opened in it are
     * neither drawn nor counted. printOnClose names both limits.
     */
    @Test
    void bodiesPastTheLaneLimitAreCutOffAndTimed() throws Exception {
        List<String> out = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts(7).lanes(1).cpu(false)).printOnClose(out::add, "req");
        Kept tKept = Kept.of(t);
        RunnableTask r = Tempo.runnable(MATCH, () -> {
            Tempo.span(LOAD).close(); // the thread has no lane: nothing to open it in
            clock.add(5);
        });
        Tempo.CallableTask<Integer> c = Tempo.callable(MATCH, () -> {
            clock.add(7);
            return 1;
        });
        Tempo.SupplierTask<Integer> g = Tempo.supplier(MATCH, () -> {
            clock.add(11);
            return 2;
        });
        clock.add(2);
        assertNull(onThread("w1", r));
        assertNull(onThread("w2", () -> {
            try {
                assertEquals(1, c.call());
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }));
        assertNull(onThread("w3", () -> assertEquals(2, g.get())));
        for (int i = 0; i < 4; i++) Tempo.span(DECODE).close(); // the rows the runs had reserved went back
        Tempo.span(DECODE).close(); // cut off
        t.close();
        assertEquals(lines( // the handoffs of tasks without a record are not drawn
                "search 0+25",
                "  decode 25+0",
                "  decode 25+0",
                "  decode 25+0",
                "  decode 25+0"), tree(tKept));
        assertEquals(0, t.ctx().unspent());
        assertEquals(4, tKept.cutOff());
        assertEquals(0, tKept.dropped() + tKept.misuses());
        assertEquals("count=3 sum=23 mean=7 min=5 max=11 waitSum=23 waitMax=14", tKept.total(MATCH).toString());
        assertEquals(Tempo.Total.EMPTY.toString(), tKept.total(LOAD).toString());
        assertEquals(tKept.total(MATCH).toString(), tKept.snapshot().total(MATCH).toString());
        assertNull(r.get(0, TimeUnit.SECONDS));
        assertEquals(1, c.get(0, TimeUnit.SECONDS));
        assertTrue(tKept.toHeader().contains(";x=0.4;"), tKept.toHeader());
        assertEquals(List.of("req: 2.5E-8s; 1 span cut off at the limit of 7; 3 tasks cut off at the limit of 1 lane"), out);
    }

    /**
     * The body of a task past the lane limit runs outside any trace, also on a thread inside another trace
     * (caller runs), which it is back in afterwards: what opens in the body is drawn and counted in neither.
     */
    @Test
    void aBodyPastTheLaneLimitRunsOutsideTheTraceItsThreadIsIn() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1_000).lanes(1).cpu(false));
        Kept tKept = Kept.of(t);
        RunnableTask r = Tempo.runnable(MATCH, () -> {
            assertSame(NOOP, Tempo.current());
            Tempo.span(LOAD).close();
            Tempo.runnable(INDEX, () -> clock.add(1)).run();
            clock.add(4);
        });
        assertNull(onThread("w1", () -> {
            Trace other = Tempo.trace(RERANK, opts(1_000).cpu(false));
            Kept otherKept = Kept.of(other);
            r.run(); // inline, in the other trace
            Tempo.span(DECODE).close(); // back in it
            other.close();
            assertEquals(lines("rerank 0+5", "  decode 5+0"), tree(otherKept));
            for (Name n : new Name[] {LOAD, INDEX, MATCH}) assertEquals(Tempo.Total.EMPTY.toString(), otherKept.total(n).toString());
            assertEquals(0, otherKept.cutOff() + otherKept.dropped() + otherKept.misuses());
        }));
        t.close();
        assertEquals(1, tKept.cutOff());
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", tKept.total(MATCH).toString());
        assertEquals(Tempo.Total.EMPTY.toString(), tKept.total(LOAD).toString());
        assertEquals(Tempo.Total.EMPTY.toString(), tKept.total(INDEX).toString());
        assertEquals(0, tKept.dropped() + tKept.misuses());
    }

    /**
     * In strict mode a task begun on a thread past the lane limit throws, its future completed with the
     * throwable first, so no get() waits for it; its body never runs. A cancel there throws too, the
     * future cancelled. Nothing is cut off.
     */
    @Test
    void strictTasksPastTheLaneLimitThrowAndCompleteTheirFuture() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1_000).lanes(1).strict(true).cpu(false));
        Kept tKept = Kept.of(t);
        int[] ran = {0};
        RunnableTask r = Tempo.runnable(MATCH, () -> ran[0]++);
        Tempo.CallableTask<Integer> c = Tempo.callable(MATCH, () -> ran[0]++);
        Tempo.SupplierTask<Integer> g = Tempo.supplier(MATCH, () -> ran[0]++);
        Task h = Tempo.task(MATCH);
        RunnableTask x = Tempo.runnable(MATCH, () -> ran[0]++);
        String past = "Tempo misuse: a task past the limit of 1 lane";
        assertEquals(past, onThread("w1", r).getMessage());
        assertEquals(past, assertThrows(ExecutionException.class, () -> r.get(1, TimeUnit.SECONDS)).getCause().getMessage());
        assertEquals(past, onThread("w2", () -> {
            try {
                c.call();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }).getMessage());
        assertEquals(past, assertThrows(ExecutionException.class, () -> c.get(1, TimeUnit.SECONDS)).getCause().getMessage());
        CompletableFuture<Integer> async = CompletableFuture.supplyAsync(g, run -> new Thread(run, "w3").start());
        assertEquals(past, assertThrows(ExecutionException.class, () -> async.get(1, TimeUnit.SECONDS)).getCause().getMessage());
        assertEquals(past, onThread("w4", h::tryBegin).getMessage());
        assertEquals(past, onThread("w5", () -> x.cancel(false)).getMessage());
        assertTrue(x.isCancelled());
        assertEquals(0, ran[0]);
        t.close();
        assertEquals(5, tKept.misuses());
        assertEquals(0, tKept.cutOff());
        assertEquals(Tempo.Total.EMPTY.toString(), tKept.total(MATCH).toString()); // neither waits nor runs
    }

    /** A task of a nested Trace Block past the lane limit is cut off in it and in the outer trace, its wait and run in both totals. */
    @Test
    void aTaskOfANestedTraceBlockPastTheLaneLimitCountsInIt() throws Exception {
        List<String> out = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts(1_000).lanes(1).cpu(false)).printOnClose(out::add, "req");
        Kept tKept = Kept.of(t);
        Trace in = Tempo.trace(RERANK).printOnClose(out::add, "rerank");
        Kept inKept = Kept.of(in);
        RunnableTask r = Tempo.runnable(MATCH, () -> clock.add(5));
        clock.add(2);
        assertNull(onThread("w1", r));
        in.close();
        t.close();
        assertEquals(1, inKept.cutOff());
        assertEquals(1, tKept.cutOff());
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=2 waitMax=2", inKept.total(MATCH).toString());
        assertEquals(inKept.total(MATCH).toString(), inKept.snapshot().total(MATCH).toString());
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=2 waitMax=2", tKept.total(MATCH).toString());
        assertTrue(inKept.toHeader().contains(";x=0.1;"), inKept.toHeader());
        assertTrue(tKept.toHeader().contains(";x=0.1;"), tKept.toHeader());
        assertEquals(List.of(
                "rerank: 7.0E-9s; 1 task cut off at the limit of 1 lane",
                "req: 7.0E-9s; 1 task cut off at the limit of 1 lane"), out);
    }

    // ---- the limit itself ----------------------------------------------------------------------------

    /** Without Options a trace records 100,000 rows besides its root; past them it cuts off and counts. */
    @Test
    void theDefaultLimitIsAHundredThousandRows() {
        Trace t = Tempo.trace(SEARCH, new Options().clock(clock));
        Kept tKept = Kept.of(t);
        for (int i = 0; i < 100_005; i++) Tempo.span(LOAD).close();
        t.close();
        assertEquals(5, tKept.cutOff());
        assertEquals(100_005, tKept.total(LOAD).count());
        assertEquals(0, tKept.misuses() + tKept.dropped() + t.ctx().unspent());
    }

    /**
     * A task takes two rows at its submit, its record there and its run, so its begin never fails for the
     * limit, even once spans have spent the rest.
     */
    @Test
    void aTaskTakesTwoRowsAtItsSubmitSoItsBeginNeverFails() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(3).cpu(false));
        Kept tKept = Kept.of(t);
        Task h = Tempo.task(MATCH);   // rows 1 and 2
        Tempo.span(LOAD).close();     // row 3: the limit is spent
        Tempo.span(LOAD).close();     // cut off
        assertNull(onThread("w1", () -> {
            try (Span w = h.tryBegin()) {
                assertNotEquals(Tempo.Lane.FRAME, w.row);
            }
        }));
        t.close();
        int[] drawn = {0, 0};
        tKept.forEachSpan(v -> drawn[v.name() == MATCH ? 0 : 1]++);
        assertEquals(1, drawn[0]);    // the handoff and its run, one record
        assertEquals(2, drawn[1]);    // the root and the first load
        assertEquals(1, tKept.cutOff());
        assertEquals(2, tKept.total(LOAD).count());
        assertEquals(0, tKept.misuses() + tKept.dropped() + t.ctx().unspent());
    }

    /**
     * In strict mode a span, phase, named stretch, nested Trace Block or task past the limit throws at the
     * call, which changes nothing: the open phase stays open and the trace closes as recorded.
     */
    @Test
    void strictModeThrowsAtARecordPastTheLimitAndChangesNothing() {
        Trace t = Tempo.trace(SEARCH, opts(3).strict(true));
        Kept tKept = Kept.of(t);
        Span m = Tempo.span(MATCH);  // row 1
        m.phase(DECODE);             // row 2
        clock.add(2);
        Tempo.span(LOAD).close();    // row 3: the limit is spent
        String message = "Tempo misuse: a record past the limit of 3 rows";
        assertEquals(message, assertThrows(AssertionError.class, () -> Tempo.span(LOAD)).getMessage());
        assertEquals(message, assertThrows(AssertionError.class, () -> m.phase(RERANK)).getMessage());
        clock.add(1);
        m.done();                    // decode is still the open phase: it ends now
        assertEquals(message, assertThrows(AssertionError.class, () -> m.done(RERANK)).getMessage());
        assertEquals(message, assertThrows(AssertionError.class, () -> Tempo.trace(INDEX)).getMessage());
        assertEquals(message, assertThrows(AssertionError.class, () -> Tempo.task(LOAD)).getMessage());
        assertEquals(message, assertThrows(AssertionError.class, () -> Tempo.runnable(LOAD, () -> fail("never"))).getMessage());
        assertSame(m, Tempo.current());
        m.close();
        t.close();
        assertEquals(lines(
                "search 0+3",
                "  match 0+3",
                "    decode 0+3 phase",
                "    load 2+0"), tree(tKept));
        assertEquals(0, tKept.cutOff());
        assertEquals(6, tKept.misuses());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", tKept.total(DECODE).toString());
    }

    /**
     * A nested Trace Block takes strictness from the trace: one asking for strict mode under a span cut off in
     * a lenient trace is cut off as any other, without misuse.
     */
    @Test
    void aNestedTraceBlocksStrictIsIgnoredUnderACutOffSpan() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Kept tKept = Kept.of(t);
        Span x = Tempo.span(MATCH); // cut off
        Trace in = Tempo.trace(INDEX, new Options().strict(true));
        assertSame(in, Tempo.current());
        Tempo.span((Name) null).close(); // lenient: healed as ?, counted
        assertEquals(1, in.cutOff());
        in.close();
        assertSame(x, Tempo.current());
        x.close();
        t.close();
        assertEquals(3, tKept.cutOff());
        assertEquals(1, tKept.misuses());
    }

    /**
     * The line printOnClose writes ends with what was cut off, the numbers grouped by commas whatever the
     * locale; a nested Trace Block's line counts its own.
     */
    @Test
    void printOnCloseEndsWithWhatWasCutOff() {
        List<String> out = new ArrayList<>();
        Locale was = Locale.getDefault();
        Locale.setDefault(Locale.GERMANY); // groups by dots: not used
        try {
            Trace t = Tempo.trace(SEARCH, opts(1_000)).printOnClose(out::add, "req");
            for (int i = 0; i < 2_234; i++) Tempo.span(LOAD).close();
            Trace in = Tempo.trace(RERANK).printOnClose(out::add, null); // cut off: the limit is spent
            Tempo.span(LOAD).close();
            clock.add(5);
            in.close();
            t.close();
            Trace whole = Tempo.trace(SEARCH, opts(1_000)).printOnClose(out::add, "small");
            Tempo.span(LOAD).close();
            whole.close();
            assertEquals(List.of(
                    "5.0E-9s; 1 span cut off at the limit of 1,000",
                    "req: 5.0E-9s; 1,236 spans cut off at the limit of 1,000", // the loads, the nested Trace Block and its load
                    "small: 0.0s"), out);
        } finally {
            Locale.setDefault(was);
        }
        assertEquals("0", Tempo.Lane.grouped(0));
        assertEquals("999", Tempo.Lane.grouped(999));
        assertEquals("100,000", Tempo.Lane.grouped(100_000));
        assertEquals("8,388,607", Tempo.Lane.grouped(Options.MAX_LIMIT));
    }

    /**
     * Attributes are written while a lane has room for them (eight events per row and 8,192
     * besides, twice what events for the totals only may take, so a hot loop cut off never takes their
     * room); past it they are dropped and counted, while what a task's record needs is still written.
     */
    @Test
    void attributesPastTheLanesRoomAreDroppedAndCounted() {
        Trace t = Tempo.trace(SEARCH, opts(1).cpu(false));
        Kept tKept = Kept.of(t);
        for (int i = 0; i < 5_000; i++) Tempo.span(LOAD).close(); // a row, the rest cut off: events for the totals only
        for (int i = 0; i < 10_000; i++) t.set(BYTES, i);         // two rows: room for 8,208 events
        assertEquals(10_000 - (8_208 - 4_104), t.dropped());       // the cut-off loads took 4,104 events
        t.close();
        String tree = tree(tKept);
        assertTrue(tree.contains(" bytes=4103\n  load 0+0") && !tree.contains("bytes=4104"), tree);
        assertEquals(5_000, tKept.total(LOAD).count());
        assertEquals(0, tKept.misuses());
    }

    /** Like every read of a trace, {@code cutOff()} is 0 through its handles once the trace has closed, misuse, of its nested Trace Blocks too. */
    @Test
    void cutOffIsZeroOnceClosed() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Kept tKept = Kept.of(t);
        Tempo.span(LOAD).close();
        Trace in = Tempo.trace(RERANK); // cut off: the limit is 0
        Tempo.span(LOAD).close();
        Kept inKept = Kept.of(in);
        in.close();
        t.close();
        assertEquals(1, inKept.cutOff());
        assertEquals(3, tKept.cutOff()); // a load, the nested Trace Block and its load
        assertEquals(3, tKept.snapshot().cutOff());
        assertEquals(0, t.cutOff());
        assertEquals(0, in.cutOff());
        assertEquals(0, t.snapshot().cutOff());
        assertEquals(3, tKept.misuses());
    }

}
