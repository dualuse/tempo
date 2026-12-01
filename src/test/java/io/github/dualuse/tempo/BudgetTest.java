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
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.allocatedBy;
import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.onThread;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/** The budget: spans past it are cut off, handoffs past it fold into the lane aggregates. */
class BudgetTest {

    static final Name SEARCH = TempoTest.SEARCH, DECODE = TempoTest.DECODE, RERANK = TempoTest.RERANK,
            LOAD = TempoTest.LOAD, MATCH = TempoTest.MATCH;

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts(int budget) {
        return new Options().clock(clock).budget(budget);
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

    /** Past the budget a span is cut off: not drawn, counted as dropped, and still in the totals of its name. */
    @Test
    void spansPastTheBudgetAreCutOffAndStillCounted() {
        Trace t = Tempo.trace(SEARCH, opts(3));
        spans(t, LOAD, 4, 1, 6, 2, 9, 3, 5);
        t.span(DECODE).close(); // late: the budget is spent first come, first served
        t.close();
        assertEquals(lines(
                "search 0+37",
                "  load 0+4",
                "  load 5+1",
                "  load 7+6"), tree(t));
        assertEquals(5, t.cutOff());
        assertEquals(0, t.folded());
        assertEquals(0, t.ctx.unspent());
        assertEquals("count=7 sum=30 mean=4 min=1 max=9 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals("count=1 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", t.total(DECODE).toString());
        assertEquals(t.total(LOAD).toString(), t.snapshot().total(LOAD).toString());
        assertTrue(t.toHeader().contains(";x=0.5;"), t.toHeader());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /** Every span counts against the budget; past it, a span is cut off with everything under it. */
    @Test
    void aSpanPastTheBudgetIsCutOffWithEverythingUnderIt() {
        Trace t = Tempo.trace(SEARCH, opts(2));
        Span s = t;
        Span m = s.span(MATCH);      // the budget's first
        spans(m, LOAD, 3);           // and its last
        spans(m, LOAD, 5, 2, 7);     // past it: cut off
        Span d = m.span(DECODE);     // cut off, and so is its child, whatever the budget
        assertEquals(Tempo.Lane.FRAME, d.row);
        spans(d, LOAD, 1);
        d.close();
        m.close();
        spans(s, LOAD, 6);
        t.close();
        assertEquals(lines(
                "search 0+30",
                "  match 0+23",
                "    load 0+3"), tree(t));
        assertEquals(6, t.cutOff());
        assertEquals(0, t.ctx.unspent());
        assertEquals("count=6 sum=24 mean=4 min=1 max=7 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", t.total(DECODE).toString());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * A nested Trace Block opened under a cut-off span is cut off too, with all it opens, also past a budget
     * of its own; it still counts its own totals.
     */
    @Test
    void aNestedTraceBlockUnderACutOffSpanIsCutOffAndKeepsItsTotals() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Span s = t;
        for (int i = 0; i < 2; i++) {
            Span m = s.span(MATCH);
            spans(m, LOAD, 2 + i);
            Trace d = Tempo.trace(DECODE, new Options().budget(10));
            assertEquals(Tempo.Lane.FRAME, d.row);
            Span r = d.span(RERANK);
            assertEquals(Tempo.Lane.FRAME, r.row);
            clock.add(3);
            r.close();
            d.close();
            assertEquals(3, d.elapsedNanos());
            assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", d.total(DECODE).toString());
            assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", d.total(RERANK).toString());
            assertEquals(d.total(RERANK).toString(), d.snapshot().total(RERANK).toString());
            assertEquals(0, d.total(MATCH).count());
            assertEquals("v1;x=0.1;T=%3F;N=%3F;S=00.0.0;e=1", d.toHeader()); // nothing to draw: the fallback, rerank dropped
            assertEquals(1, d.cutOff());
            assertEquals(3, d.snapshot().elapsedNanos());
            assertEquals(d.toRuntime(9), d.snapshot().toRuntime(9));
            m.close();
        }
        t.close();
        assertEquals(lines("search 0+13"), tree(t));
        assertEquals(8, t.cutOff());
        assertEquals("count=2 sum=13 mean=6 min=6 max=7 waitSum=0 waitMax=0", t.total(MATCH).toString());
        assertEquals("count=2 sum=5 mean=2 min=2 max=3 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", t.total(DECODE).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", t.total(RERANK).toString());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /** Phases are sections, not parents: a phase of a recorded span is drawn whatever the budget; one of a cut-off span counts in the totals. */
    @Test
    void phasesOfACutOffSpanCountInTheTotals() {
        Trace t = Tempo.trace(SEARCH, opts(1));
        Span s = t;
        spans(s, LOAD, 0, 1);       // the first is recorded, the second cut off
        s.done(DECODE);             // names the time so far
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
                "  decode 0+3 phase",
                "  load 0+0",
                "  rerank 3+6 phase",
                "  match 13+5 phase"), tree(t));
        assertEquals(7, t.cutOff());
        assertEquals("count=7 sum=11 mean=1 min=0 max=4 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals("count=2 sum=7 mean=3 min=2 max=5 waitSum=0 waitMax=0", t.total(MATCH).toString());
        assertEquals("count=2 sum=7 mean=3 min=1 max=6 waitSum=0 waitMax=0", t.total(RERANK).toString());
        assertEquals("count=2 sum=6 mean=3 min=3 max=3 waitSum=0 waitMax=0", t.total(DECODE).toString());
        assertEquals(0, t.misuses() + t.dropped());
    }

    @Test
    void idleLanesGiveTheirUnspentCreditsBack() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(128)); // blocks of 2
        Span s = t;
        int lanes = 10;
        Task[] hs = new Task[lanes];
        for (int i = 0; i < lanes; i++) hs[i] = Tempo.task(MATCH);
        assertEquals(128 - lanes, t.ctx.unspent()); // a handoff counts against the budget too
        for (int i = 0; i < lanes; i++) {
            int before = 128 - lanes - i;
            Task h = hs[i];
            assertNull(onThread("worker-" + i, () -> {
                try (Span w = h.tryBegin()) {
                    w.span(LOAD).close();
                    assertEquals(before - 2, t.ctx.unspent()); // the lane holds the rest of its block while open
                }
            }));
        }
        assertEquals(128 - 2 * lanes, t.ctx.unspent()); // one credit used per lane, the rest returned when idle
        for (int i = 0; i < 200; i++) s.span(LOAD).close();
        t.close();
        int[] rows = {0};
        t.forEachSpan(v -> {
            if (v.name() == LOAD) rows[0]++;
        });
        assertEquals(128 - lanes, rows[0]);
        assertEquals(200 + 2 * lanes - 128, t.cutOff());
        assertEquals(200 + lanes, t.total(LOAD).count());
        assertEquals(0, t.ctx.unspent());
    }

    /** Lanes refill their blocks concurrently; every span is recorded or cut off, and the budget is conserved. */
    @Test
    void contendedBudgetIsSpentExactlyOnce() throws Exception {
        int threads = 8, tasks = 200, perTask = 5, budget = 1000, block = budget / 64;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            Trace t = Tempo.trace(SEARCH, new Options().budget(budget));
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
            t.forEachSpan(v -> {
                if (v.name() == LOAD) rows[0]++;
            });
            assertEquals(tasks * perTask, rows[0] + t.cutOff());
            assertEquals(budget, tasks + rows[0] + t.ctx.unspent()); // every lane is idle: nothing is held
            // the handoffs took theirs first; the workers and the request thread each hold less than a block
            assertTrue(rows[0] >= budget - tasks - (threads + 1) * (block - 1), "recorded " + rows[0]);
            assertEquals(tasks * perTask, t.total(LOAD).count());
            assertEquals(0, t.misuses() + t.dropped());
            t.release();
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
        assertEquals("count=4 sum=17 mean=4 min=0 max=10 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals(t.total(LOAD).toString(), t.snapshot().total(LOAD).toString());
    }

    /** Spans cut off in many nested Trace Blocks need no aggregate entry: nothing is left out of the totals. */
    @Test
    void spansCutOffInManyNestedTraceBlocksAreAllCounted() {
        Trace t = Tempo.trace(SEARCH, opts(0));
        int opened = 5_000;
        for (int i = 0; i < opened; i++) {
            Trace m = Tempo.trace(MATCH);
            Span x = m.span(LOAD);
            clock.add(1);
            x.close();
            m.close();
            if (i == 0) assertEquals("count=1 sum=1 mean=1 min=1 max=1 waitSum=0 waitMax=0", m.total(LOAD).toString());
        }
        t.close();
        int[] rows = {0};
        t.forEachSpan(v -> {
            if (v.name() == LOAD) rows[0]++;
        });
        assertEquals(0, rows[0]);
        assertEquals(opened, t.cutOff());
        assertEquals(0, t.dropped() + t.unattributed());
        assertEquals("count=5000 sum=5000 mean=1 min=1 max=1 waitSum=0 waitMax=0", t.total(LOAD).toString());
        assertEquals(0, t.misuses());
    }

    @Test
    void traceAggregateSumsInPlaceWhatTheSnapshotSums() {
        Trace t = Tempo.trace(SEARCH, opts(3)); // the two handoffs and one span
        Span s = t;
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
        spans(s, MATCH, 1, 7);            // recorded, then folded
        t.add(MATCH, 9);
        Span open = s.span(MATCH);        // open: left out
        clock.add(20);
        String expected = "count=6 sum=27 mean=4 min=1 max=9 waitSum=10 waitMax=6";
        assertEquals(expected, t.total(MATCH).toString());
        assertEquals(expected, t.snapshot().total(MATCH).toString());
        assertEquals(expected, t.snapshot().total("match").toString());
        open.close();
        t.close();
        assertEquals("count=7 sum=47 mean=6 min=1 max=20 waitSum=10 waitMax=6", t.total(MATCH).toString());
        assertEquals(0, t.misuses() + t.dropped());
        t.release();
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", t.total(MATCH).toString());
    }

    /** Trace.total reads the lanes in place: one result object per call, however large the trace. */
    @Test
    void traceAggregateCopiesNothing() {
        Trace t = Tempo.trace(SEARCH, opts(100));
        Span s = t;
        for (int i = 0; i < 5_000; i++) {
            s.span(MATCH).set(DECODE, i).close();
            spans(s, LOAD, 1);
        }
        t.add(LOAD, 1);
        t.close();
        int calls = 1_000;
        Runnable reads = () -> {
            for (int i = 0; i < calls; i++) t.total(LOAD);
        };
        for (int i = 0; i < 3; i++) reads.run();
        long bytes = allocatedBy(reads);
        assertTrue(bytes <= 72L * calls, bytes + " B for " + calls + " calls");
        assertEquals("count=5001 sum=5001 mean=1 min=1 max=1 waitSum=0 waitMax=0", t.total(LOAD).toString());
        t.release();
    }

    @Test
    void cutOffSpansAllocateNothingOnceWarm() {
        Trace t = Tempo.trace(SEARCH, opts(0));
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
        assertEquals(80_000, t.cutOff());
        assertEquals(40_000, t.total(LOAD).count());
    }

    // ---- handoffs past the budget -------------------------------------------------------------------

    /**
     * Past the budget a handoff's task folds wherever it runs: on two workers or the submitting thread
     * (caller-runs), the occurrences meet in one aggregate under the submitting span with their queue
     * waits, mixed threads ({@code @_}) and the flags they all have; on one worker, its thread.
     */
    @Test
    void foldedHandoffsKeepTheirWaitsThreadsAndSharedFlags() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1));
        Span s = t;
        RunnableTask first = Tempo.runnable(MATCH, () -> clock.add(1)); // the budget
        Task[] load = new Task[3];
        for (int i = 0; i < 3; i++) {
            clock.add(10);
            load[i] = Tempo.task(LOAD);    // submitted at 10, 20, 30
        }
        clock.add(10);
        assertNull(onThread("w1", () -> {
            clock.add(5);
            Span x = load[0].tryBegin();     // waited 35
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
        // rerank, past the budget too, is cut off, and so are the handoffs submitted under it
        assertEquals(lines(
                "search 0+85",
                "  match 0+1 handoff~84 @w1",
                "  load 10+30 failed agg*3 min=5 max=15 maxAt=0 extent=65 handoff~110/40 @_"), tree(t));
        assertEquals("count=3 sum=30 mean=10 min=5 max=15 waitSum=110 waitMax=40", t.total(LOAD).toString());
        assertEquals(t.total(LOAD).toString(), t.snapshot().total(LOAD).toString());
        assertEquals("count=3 sum=5 mean=1 min=0 max=4 waitSum=91 waitMax=84", t.total(MATCH).toString());
        assertEquals(t.total(MATCH).toString(), t.snapshot().total(MATCH).toString());
        assertEquals(3, t.folded());
        assertEquals(3, t.cutOff()); // rerank and the two handoffs under it
        assertTrue(t.toHeader().contains(";x=3.3;"), t.toHeader());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * A task submitted under a record cut off is cut off with it wherever it runs: begun inline under a
     * recorded span while a refund has made budget available again, its spans are still cut off, and they
     * count in the totals of the nested Trace Block it was submitted in.
     */
    @Test
    void aTaskSubmittedUnderACutOffRecordStaysCutOffWhereverItRuns() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(128)); // lanes take blocks of 2
        Task w = Tempo.task(MATCH);
        CountDownLatch holding = new CountDownLatch(1), go = new CountDownLatch(1);
        Throwable[] failed = {null};
        Thread worker = new Thread(() -> {
            try (Span x = w.tryBegin()) {
                Tempo.span(LOAD).close();     // takes a block of 2 and keeps 1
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
        b.close();
        x.close();
        go.countDown();
        worker.join();                       // its lane is idle: the credit it kept is back
        assertNull(failed[0]);
        assertEquals(1, t.ctx.unspent());
        try (Span r = h.tryBegin()) {        // inline under the recorded match
            Tempo.span(DECODE).close();
        }
        m.close();
        t.close();
        String tree = tree(t);
        assertFalse(tree.contains("decode") || tree.contains("rerank"), tree);
        assertEquals(1, t.ctx.unspent());
        assertEquals(2, b.cutOff());         // the handoff and the decode in its task
        assertEquals(1, b.total(DECODE).count());
        assertEquals(2, t.total(DECODE).count());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * A folded task begun inline under a span cut off hangs from the span it was submitted from, so its
     * handoffs fold under it there, not into a summary row of the lane.
     */
    @Test
    void aFoldedTaskBegunUnderACutOffSpanHangsFromItsSubmit() {
        Trace t = Tempo.trace(SEARCH, opts(1));
        Span m = t.span(MATCH);              // the budget's one
        Task h = Tempo.task(LOAD);           // folded under match
        Span x = m.span(DECODE);             // cut off
        try (Span r = h.tryBegin()) {
            Tempo.task(RERANK).tryBegin().close();
        }
        x.close();
        m.close();
        t.close();
        String tree = tree(t);
        assertTrue(tree.lines().noneMatch(l -> l.startsWith("rerank")), tree);
        assertTrue(tree.contains("\n      rerank "), tree);
        assertEquals(1, t.total(RERANK).count());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * Folded handoffs that never ran sit on the submitting thread with no duration: all cancelled or
     * rejected ({@code ^c}, waits until then), all never started ({@code ^n}, waits until the render),
     * or some of each (no flag in common). Only their waits reach {@link Trace#aggregate}, as for rows.
     */
    @Test
    void foldedHandoffsThatNeverRanAreCancelledOrNeverStarted() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(1).cpu(false)); // rerank's
        Span rerank = t.span(RERANK);
        clock.add(10_000);
        Task a = Tempo.task(LOAD);
        clock.add(10_000);
        Task b = Tempo.task(LOAD);
        clock.add(10_000);
        a.cancel();                                    // waited 20
        clock.add(20_000);
        assertNull(onThread("canceller", b::reject));  // waited 30
        clock.add(10_000);
        Tempo.task(MATCH);                         // never started: 60 and 70
        clock.add(10_000);
        Tempo.task(MATCH);
        clock.add(5_000);
        Tempo.task(DECODE);                        // never started, the first of its aggregate: exact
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
                "  rerank 0+90000",
                "    load 10000+0 cancelled agg*2 min=0 max=0 maxAt=0 extent=40000 handoff~50000/30000",
                "    match 60000+0 agg*2 min=0 max=0 maxAt=0 extent=40000 handoff~70000/40000 unstarted",
                "    decode 75000+0 agg*2 min=0 max=0 maxAt=5000 extent=25000 handoff~30000/25000"), tree(t));
        String h = t.toHeader();
        assertTrue(h.endsWith(";x=6.0;T=" + HeaderTest.name(Thread.currentThread().getName()) + ";N=search:rerank:load:match:decode;"
                + "S=00.0.2s/11.0.2i/22.a.0~1e.u+2.0.0.14.0^c/23.1e.0~1y.14+2.0.0.14.0^n/24.f.0~u.p+2.0.0.p.5;e=5"), h);
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=50000 waitMax=30000", t.total(LOAD).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", t.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=5000 waitMax=5000", t.snapshot().total(DECODE).toString());
        assertEquals(6, t.folded());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * A group that mixes tasks that ran with tasks still queued at the render: each queued task waits from
     * its own submit in the wait sum, and the longest wait counts from the group's first submit, kept
     * within that sum, also when tasks began out of order.
     */
    @Test
    void foldedHandoffsStillQueuedWaitFromTheGroupsFirstSubmit() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).cpu(false));
        Span root = t;
        Task a = Tempo.task(LOAD);                    // at 0
        clock.add(10_000);
        Tempo.task(LOAD);                                // at 10: never starts, waits 90
        clock.add(10_000);
        Task c = Tempo.task(LOAD);                    // at 20
        clock.add(10_000);
        Tempo.task(LOAD);                                // at 30: never starts, waits 70
        clock.add(10_000);
        assertNull(onThread("w1", () -> {
            Span x = c.tryBegin();                            // at 40: waited 20, ran 10
            clock.add(10_000);
            x.close();
        }));
        clock.add(10_000);
        Span x = a.tryBegin();                                // at 60, inline: waited 60, ran 5
        clock.add(5_000);
        x.close();
        clock.add(35_000);
        t.close();
        assertEquals(lines(
                "search 0+100000",
                "  load 0+15000 agg*4 min=0 max=10000 maxAt=20000 extent=100000 handoff~240000/100000 @_"), tree(t));
        String h = t.toHeader();
        assertTrue(h.endsWith(";S=00.0.2s/11.0.f@_~6o.2s+4.0.a.2s.k;e=2"), h);
        assertEquals(4, t.folded());
    }

    /** The two probes of the review: a caller-runs task, or one begun late, beside one still queued. */
    @Test
    void foldedHandoffStillQueuedBesideOneThatRan() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).cpu(false));
        Task a = Tempo.task(LOAD);                // at 0
        clock.add(1_000);
        a.tryBegin().close();                                 // caller-runs: waited 1, ran 0
        clock.add(89_000);
        Tempo.task(LOAD);                            // at 90: never starts, waits 10
        clock.add(10_000);
        t.close();
        assertEquals(lines(
                "search 0+100000",
                "  load 0+0 agg*2 min=0 max=0 maxAt=0 extent=100000 handoff~11000/10000"), tree(t));

        Trace u = Tempo.trace(SEARCH, opts(0).cpu(false));
        Task b = Tempo.task(LOAD);                // at 0
        clock.add(50_000);
        Tempo.task(LOAD);                            // at 50: never starts, waits 50
        clock.add(10_000);
        b.tryBegin().close();                                 // at 60: waited 60
        clock.add(40_000);
        u.close();
        assertEquals(lines(
                "search 0+100000",
                "  load 0+0 agg*2 min=0 max=0 maxAt=0 extent=100000 handoff~110000/60000"), tree(u));
    }

    /**
     * A summary row of many folded handoffs that ran and one that never started: the one waits from its
     * submit, the entry's first, until the render.
     */
    @Test
    void aSummaryRowCountsTheWaitOfTheHandoffThatNeverStarted() {
        Trace t = Tempo.trace(SEARCH, opts(0).cpu(false));
        Tempo.task(LOAD);                         // never starts
        for (int i = 0; i < 10_000; i++) Tempo.task(LOAD).tryBegin().close();
        clock.add(10_000);
        t.close();
        assertEquals(lines(
                "search 0+10000",
                "  load 0+0 agg*10001 min=0 max=0 maxAt=0 extent=10000 handoff~10000/10000"), tree(t));
    }

    /**
     * A folded task begun on a thread outside the trace has no recorded span to hang its spans from: they
     * are cut off, its handoffs fold, and their aggregates are top-level nodes of the lane, which the
     * header leaves out as dropped.
     */
    @Test
    void spansInAFoldedTaskOutsideTheTraceAreCutOff() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).cpu(false));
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
        assertEquals(lines(
                "search 0+30000",
                "  match 0+8000 agg*1 min=8000 max=8000 maxAt=0 extent=18000 handoff~10000/10000 @w1",
                "load 18000+4000 agg*1 min=4000 max=4000 maxAt=0 extent=6000 handoff~2000/2000 @w2"), tree(t));
        String v = t.toHeader();
        assertTrue(v.contains(";x=1.3;") && v.endsWith(":w1;N=search:match;S=00.0.u/11.0.8@1~a.a+1.8.8.i.0;e=2"), v);
        assertEquals(1, t.total(DECODE).count());
        assertEquals(2, t.total(LOAD).count());
        assertEquals(2, t.folded());
        assertEquals(2, t.cutOff());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /**
     * The folded handoffs of a span form one aggregate under it, whatever phase they were submitted in; the
     * occurrence run inline on the submitting thread, kept in that lane by the index of its aggregate, is
     * part of it.
     */
    @Test
    void foldedHandoffsOfASpanFormOneAggregateAcrossItsPhases() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0));
        Span s = t;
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
                "  decode 0+20 phase",
                "  load 0+13 agg*3 min=0 max=8 maxAt=10 extent=21 handoff~8/5 @_"), tree(t));
        assertEquals("count=3 sum=13 mean=4 min=0 max=8 waitSum=8 waitMax=5", t.total(LOAD).toString());
        assertEquals(0, t.misuses() + t.dropped());
    }

    /** Pool threads run handoffs past the budget while a render loops: each task is counted once, nothing is lost. */
    @Test
    void contendedFoldedHandoffsAreCountedOnce() throws Exception {
        int threads = 8, tasks = 2000, budget = 100;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            Trace t = Tempo.trace(SEARCH, new Options().budget(budget).cpu(false));
            java.util.concurrent.atomic.AtomicBoolean stop = new java.util.concurrent.atomic.AtomicBoolean();
            java.util.concurrent.atomic.AtomicReference<Throwable> thrown = new java.util.concurrent.atomic.AtomicReference<>();
            Thread renderer = new Thread(() -> {
                try {
                    while (!stop.get()) {
                        TempoTest.assertWellFormed(t);
                        WireDecoder.decode(t.toHeader());
                    }
                } catch (Throwable e) {
                    thrown.set(e);
                }
            }, "renderer");
            renderer.start();
            List<Runnable> submitted = new ArrayList<>(); // all submitted first: the budget goes to the first handoffs
            for (int i = 0; i < tasks; i++) submitted.add(Tempo.runnable(MATCH, () -> Tempo.current().span(LOAD).close()));
            List<Future<?>> fs = new ArrayList<>();
            for (Runnable task : submitted) fs.add(pool.submit(task));
            for (Future<?> f : fs) f.get();
            stop.set(true);
            renderer.join();
            t.close();
            if (thrown.get() != null) throw new AssertionError(thrown.get());
            long[] handoffs = {0, 0}; // recorded, folded
            t.forEachSpan(v -> {
                if (v.handoff()) handoffs[v.aggregate() ? 1 : 0] += v.count();
            });
            assertEquals(budget, handoffs[0]);
            assertEquals(tasks - budget, handoffs[1]);
            assertEquals(tasks - budget, t.folded()); // the handoffs past the budget
            assertEquals(tasks, t.cutOff()); // the spans in all of them: past the budget, or in a folded task
            assertEquals(tasks, t.total(MATCH).count());
            assertEquals(tasks, t.total(LOAD).count());
            Map<String, Object> doc = WireDecoder.decode(t.toHeader());
            assertEquals((long) (tasks - budget), doc.get("folded"));
            assertEquals((long) tasks, doc.get("dropped"));
            assertEquals(0, t.misuses());
            t.release();
        } finally {
            pool.shutdown();
        }
    }

    /** A folded task past the lane cap is dropped, not left as never started; its wait still counts. */
    @Test
    void foldedTasksPastTheLaneCapAreDropped() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts(0).lanes(2).cpu(false));
        Span root = t;
        Task a = Tempo.task(MATCH), b = Tempo.task(MATCH), c = Tempo.task(MATCH);
        clock.add(4_000);
        assertNull(onThread("w1", () -> a.tryBegin().close()));
        clock.add(3_000);
        assertNull(onThread("w2", () -> assertSame(NOOP, b.tryBegin())));
        c.tryBegin().close(); // caller-runs
        t.close();
        assertEquals(lines(
                "search 0+7000",
                "  match 0+0 agg*2 min=0 max=0 maxAt=0 extent=7000 handoff~11000/7000 @_"), tree(t));
        assertEquals(1, t.dropped());
        assertEquals("count=2 sum=0 mean=0 min=0 max=0 waitSum=18000 waitMax=7000", t.total(MATCH).toString());
        assertTrue(t.toHeader().contains(";x=2.1;"), t.toHeader());
        assertEquals(0, t.misuses());
    }
}
