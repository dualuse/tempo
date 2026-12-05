package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.Context;
import io.github.dualuse.tempo.Tempo.Lane;
import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.RunnableTask;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Task;
import io.github.dualuse.tempo.Tempo.ThreadSlot;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.allocatedBy;
import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.onThread;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/**
 * A trace started inside another one: a nested Trace Block, which joins the outer trace as a subtree and
 * works for itself as if it were top-level, with its own totals, CPU setting, output and sub-cap; the
 * limit and strictness are the outer trace's. Its handle is its depth's, so it reads until a span or nested
 * Trace Block opens at its depth again.
 */
class BlockTest {

    static final Name SEARCH = TempoTest.SEARCH, LOAD = TempoTest.LOAD, MATCH = TempoTest.MATCH,
            RERANK = TempoTest.RERANK, DECODE = TempoTest.DECODE, INDEX = Tempo.name("index"),
            SHARD = Tempo.name("shard");

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts() {
        return new Options().clock(clock);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    private void span(Name n, long nanos) {
        try (Span s = Here.span(n)) {
            clock.add(nanos);
        }
    }

    // ---- totals: the nested Trace Block's subtree, computed on read -----------------------------------

    @Test
    void aBlockCountsItsOwnSubtreeAndTheRequestCountsEverything() {
        Trace req = Tempo.trace(SEARCH, opts().limit(2));
        Kept reqKept = Kept.of(req);
        span(LOAD, 100);                 // the request's, before the nested Trace Block
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        span(LOAD, 30);
        span(LOAD, 5);                   // past the limit: cut off, an event of the nested Trace Block
        in.add(LOAD, 2);                 // measured elsewhere, under the nested Trace Block
        in.close();
        assertEquals("count=3 sum=37 mean=12 min=2 max=30 waitSum=0 waitMax=0", inKept.total(LOAD).toString());
        assertEquals(inKept.total(LOAD).toString(), inKept.snapshot().total(LOAD).toString()); // a snapshot reads the same
        assertEquals(1, inKept.total(RERANK).count()); // the nested Trace Block's own root is in its subtree
        assertEquals(0, inKept.total(SEARCH).count());
        span(LOAD, 7);                   // the request's, after the nested Trace Block, at its depth
        assertEquals(0, inKept.total(LOAD).count()); // its handle is the load's now: no trace, misuse
        assertEquals(1, req.misuses());
        req.add(LOAD, 1);
        req.close();
        assertEquals("count=6 sum=145 mean=24 min=1 max=100 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        assertEquals(reqKept.total(LOAD).toString(), reqKept.snapshot().total(LOAD).toString());
    }

    @Test
    void sequentialBlocksEachCountTheirOwn() {
        Trace req = Tempo.trace(SEARCH, opts().limit(16));
        Kept reqKept = Kept.of(req);
        List<String> totals = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            Trace in = Tempo.trace(RERANK);
            Kept inKept = Kept.of(in);
            in.phase(DECODE);
            span(LOAD, i + 1);
            in.done();
            in.close();
            totals.add(inKept.total(LOAD).count() + "/" + inKept.total(LOAD).sum() + "/" + inKept.total(DECODE).count());
        }
        req.close();
        for (int i = 0; i < 40; i++) assertEquals("1/" + (i + 1) + "/1", totals.get(i));
        assertEquals("count=40 sum=820 mean=20 min=1 max=40 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
    }

    @Test
    void cutOffSpansCountPerBlock() {
        Trace req = Tempo.trace(SEARCH, opts().limit(1));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK);       // the one row
        span(MATCH, 3);
        Kept inKept = Kept.of(in);
        try (Span s = Here.span(MATCH)) {    // a phase of a cut-off span counts in its scope too
            s.phase(DECODE);
            clock.add(4);
        }
        in.close();
        assertEquals("count=2 sum=7 mean=3 min=3 max=4 waitSum=0 waitMax=0", inKept.total(MATCH).toString());
        assertEquals(1, inKept.total(DECODE).count());
        assertEquals(lines("rerank 0+7"), tree(inKept));
        span(MATCH, 10);
        span(MATCH, 20);
        req.close();
        assertEquals("count=4 sum=37 mean=9 min=3 max=20 waitSum=0 waitMax=0", reqKept.total(MATCH).toString());
        assertEquals(1, reqKept.total(DECODE).count());
    }

    /**
     * A nested Trace Block's total reads the nested Trace Block, not the request: on its lane only from its
     * open to its end, so the same nested Trace Block reads the same whether the request recorded a hundred
     * spans before it or ten thousand.
     */
    @Test
    void aBlocksTotalReadsTheBlockNotTheRequest() {
        Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE)); // every span a row
        long[] bytes = new long[2];
        for (int k = 0; k < 2; k++) {
            for (int i = 0; i < (k == 0 ? 100 : 10_000); i++) span(MATCH, 1);
            Trace in = Tempo.trace(RERANK);
            in.add(LOAD, 2);                           // an entry of the nested Trace Block
            for (int i = 0; i < 3; i++) span(LOAD, 1);
            in.close();
            in.total(LOAD);
            bytes[k] = allocatedBy(() -> in.total(LOAD)); // read after its close, until its depth opens again
            assertEquals("count=4 sum=5 mean=1 min=1 max=2 waitSum=0 waitMax=0", in.total(LOAD).toString());
            assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString());
        }
        req.close();
        assertEquals(bytes[0], bytes[1], "bytes of a nested Trace Block's total read after 100 and after 10,000 spans");
    }

    /**
     * The totals of every nested Trace Block, read in place from its own lanes, match its snapshot, which
     * decides its subtree over every lane: nested Trace Blocks nested at random, with tasks drawn and cut
     * off, run on other threads, inline in other nested Trace Blocks, after their nested Trace Block ended
     * and from inside other tasks, cancelled, and nested Trace Blocks opened in them.
     */
    @Test
    void aBlocksTotalsReadInPlaceMatchItsSnapshot() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            for (int seed = 0; seed < 24; seed++) {
                java.util.Random random = new java.util.Random(seed);
                Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(seed % 3 == 0 ? 0 : 6 + seed));
                Kept reqKept = Kept.of(req);
                String what = "seed " + seed;
                List<RunnableTask> later = new ArrayList<>();
                List<java.util.concurrent.Future<?>> running = new ArrayList<>();
                java.util.ArrayDeque<Trace> open = new java.util.ArrayDeque<>();
                for (int op = 0; op < 120; op++) {
                    switch (random.nextInt(9)) {
                        case 0: case 1:
                            if (open.size() < 3) {
                                Options subCap = random.nextBoolean() ? null : new Options().limit(3);
                                Trace in = Tempo.trace(open.size() % 2 == 0 ? RERANK : INDEX, subCap);
                                open.push(in);
                            }
                            break;
                        case 2:
                            if (!open.isEmpty()) {
                                for (java.util.concurrent.Future<?> f : running) f.get(); // what runs now is done: the reads agree
                                Trace in = open.pop();
                                in.close();
                                assertTotalsMatchSnapshot(in, what);
                            }
                            break;
                        case 3:
                            span(LOAD, 1);
                            break;
                        case 4:
                            span(LOAD, 2);
                            break;
                        case 5: {
                            boolean nested = random.nextBoolean();
                            RunnableTask t = Tempo.runnable(MATCH, () -> {
                                span(LOAD, 1);
                                if (nested) {
                                    Trace in = Tempo.trace(SHARD);
                                    span(DECODE, 1);
                                    Tempo.runnable(MATCH, () -> span(DECODE, 1)).run();
                                    in.close();
                                    assertTotalsMatchSnapshot(in, what); // on its own thread
                                }
                            });
                            if (random.nextBoolean()) running.add(pool.submit(t));
                            else later.add(t);
                            break;
                        }
                        case 6:
                            if (!later.isEmpty()) later.remove(random.nextInt(later.size())).run(); // inline, anywhere
                            break;
                        case 7:
                            if (!later.isEmpty()) later.remove(random.nextInt(later.size())).cancel();
                            break;
                        default:
                            Here.current().add(DECODE, 3);
                    }
                }
                for (java.util.concurrent.Future<?> f : running) f.get();
                for (RunnableTask t : later) running.add(pool.submit(t));
                for (java.util.concurrent.Future<?> f : running) f.get();
                while (!open.isEmpty()) {
                    Trace in = open.pop();
                    in.close();
                    assertTotalsMatchSnapshot(in, what);
                }
                assertTotalsMatchSnapshot(req, what); // while open: a read of the trace is its own thread's while it is open
                req.close();
                assertEquals(0, reqKept.misuses(), what);
            }
        } finally {
            pool.shutdown();
        }
    }

    /** The totals of {@code in}, read in place, match its snapshot's; on its thread, before its depth opens again. */
    private static void assertTotalsMatchSnapshot(Trace in, String what) {
        Tempo.Snapshot snap = in.snapshot();
        for (Name n : new Name[]{LOAD, MATCH, DECODE}) assertEquals(snap.total(n).toString(), in.total(n).toString(), what + " " + n);
    }

    // ---- nesting -------------------------------------------------------------------------------------

    @Test
    void blocksNestAndEachCountsItsOwnSubtree() {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Trace a = Tempo.trace(INDEX);
        Kept aKept = Kept.of(a);
        span(LOAD, 1);
        Trace b = Tempo.trace(SHARD);
        Kept bKept = Kept.of(b);
        span(LOAD, 2);
        b.close();
        assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", bKept.total(LOAD).toString());
        assertEquals(lines(
                "shard 0+2",
                "  load 0+2"), tree(bKept));
        span(LOAD, 4);
        a.close();
        assertEquals("count=3 sum=7 mean=2 min=1 max=4 waitSum=0 waitMax=0", aKept.total(LOAD).toString());
        assertEquals(lines(
                "index 0+7",
                "  load 0+1",
                "  shard 1+2",
                "    load 1+2",
                "  load 3+4"), tree(aKept));
        span(LOAD, 8);
        req.close();
        assertEquals("count=4 sum=15 mean=3 min=1 max=8 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        assertEquals(lines(
                "search 0+15",
                "  index 0+7",
                "    load 0+1",
                "    shard 1+2",
                "      load 1+2",
                "    load 3+4",
                "  load 7+8"), tree(reqKept));
    }

    // ---- nested Trace Blocks and tasks on other threads -----------------------------------------------

    /** A task submitted in a nested Trace Block carries it to the thread where it runs, also after the nested Trace Block closed. */
    @Test
    void aBlocksTasksCountAfterTheBlockClosed() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        clock.add(10);
        RunnableTask r = Tempo.runnable(MATCH, () -> span(LOAD, 5));
        clock.add(20);
        in.close();                                // before its task even began
        RunnableTask outside = Tempo.runnable(MATCH, () -> span(LOAD, 1));
        assertNull(onThread("worker-1", r::run));
        assertNull(onThread("worker-1", outside::run));
        req.close();
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", inKept.total(LOAD).toString());
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=20 waitMax=20", inKept.total(MATCH).toString());
        assertEquals("count=2 sum=6 mean=3 min=1 max=5 waitSum=25 waitMax=20", reqKept.total(MATCH).toString());
        assertEquals(inKept.total(MATCH).toString(), inKept.snapshot().total(MATCH).toString());
        assertEquals(0, reqKept.misuses() + reqKept.dropped());
    }

    /**
     * A task belongs, with everything in it, to the scope it was submitted from, wherever it runs, while
     * that scope's record is its own: one submitted in a nested Trace Block that closed, run inline in a
     * sibling nested Trace Block at the same depth, whose push reset the record, counts in neither, only in
     * the request, drawn or cut off; its spans are drawn where it was submitted.
     */
    @Test
    void aTaskOfABlockWhoseDepthWasPushedAgainCountsInTheRequestOnly() {
        String[] trees = {
                lines("search 0+5",            // drawn: at its record in the first nested Trace Block
                        "  index 0+0",
                        "    match 0+3 handoff~2",
                        "      load 2+3",
                        "  shard 0+5"),
                lines("search 0+5",            // cut off with its span
                        "  index 0+0",
                        "  shard 0+5")};
        for (int kind = 0; kind < 2; kind++) {
            Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(kind == 1 ? 2 : 512)); // 2: the two rows, no task
            Trace b1 = Tempo.trace(INDEX);
            Kept reqKept = Kept.of(req);
            RunnableTask t = Tempo.runnable(MATCH, () -> span(LOAD, 3));
            b1.close();
            Trace b2 = Tempo.trace(SHARD);
            Kept b2Kept = Kept.of(b2);
            clock.add(2);
            t.run();
            b2.close();
            req.close();
            String what = "kind " + kind;
            assertEquals("0/0", b2Kept.total(MATCH).count() + "/" + b2Kept.total(LOAD).count(), what);
            assertEquals("1/1", reqKept.total(MATCH).count() + "/" + reqKept.total(LOAD).count(), what);
            assertEquals(b2Kept.total(LOAD).toString(), b2Kept.snapshot().total(LOAD).toString(), what);
            assertEquals(reqKept.total(LOAD).toString(), reqKept.snapshot().total(LOAD).toString(), what);
            assertEquals(trees[kind], tree(reqKept), what);
            assertEquals(0, reqKept.misuses() + reqKept.dropped(), what);
        }
    }

    /**
     * A task cut off in one nested Trace Block counts its queue wait there when cancelled after the nested
     * Trace Block closed; cancelled in a sibling at the same depth, whose push reset the record, in the
     * request only.
     */
    @Test
    void aCutOffTaskCancelledAfterItsBlockCountsItsWaitThereUntilItsDepthIsPushedAgain() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        Kept reqKept = Kept.of(req);
        Trace b1 = Tempo.trace(INDEX);
        Kept b1Kept = Kept.of(b1);
        RunnableTask t = Tempo.runnable(MATCH, () -> fail("cancelled"));
        RunnableTask u = Tempo.runnable(MATCH, () -> fail("cancelled"));
        b1.close();
        clock.add(3);
        assertTrue(t.cancel());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=3 waitMax=3", b1Kept.total(MATCH).toString());
        assertEquals(b1Kept.total(MATCH).toString(), b1Kept.snapshot().total(MATCH).toString());
        Trace b2 = Tempo.trace(SHARD);
        Kept b2Kept = Kept.of(b2);
        clock.add(7);
        assertTrue(u.cancel());
        b2.close();
        req.close();
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", b2Kept.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=13 waitMax=10", reqKept.total(MATCH).toString());
        for (Kept b : new Kept[] {reqKept, b2Kept}) assertEquals(b.total(MATCH).toString(), b.snapshot().total(MATCH).toString());
        assertEquals(0, reqKept.misuses());
    }

    /** A task of the request run inline inside a nested Trace Block is the request's, not the nested Trace Block's. */
    @Test
    void aRequestsTaskRunInsideABlockIsNotTheBlocks() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Kept reqKept = Kept.of(req);
        RunnableTask t = Tempo.runnable(MATCH, () -> {
            span(LOAD, 3);
            span(DECODE, 4);
        });
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        t.run();
        in.close();
        req.close();
        assertEquals("0/0/0", inKept.total(MATCH).count() + "/" + inKept.total(LOAD).count() + "/" + inKept.total(DECODE).count());
        assertEquals("1/1/1", reqKept.total(MATCH).count() + "/" + reqKept.total(LOAD).count() + "/" + reqKept.total(DECODE).count());
        assertEquals(lines("rerank 0+7"), tree(inKept));
    }

    @Test
    void aCutOffTaskInABlockCountsInTheBlock() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        RunnableTask r = Tempo.runnable(MATCH, () -> span(LOAD, 5));
        clock.add(20);
        RunnableTask cancelled = Tempo.runnable(MATCH, () -> fail("cancelled"));
        clock.add(3);
        assertTrue(cancelled.cancel());
        r.run();                                       // inline, cut off
        in.close();
        req.close();
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=26 waitMax=23", inKept.total(MATCH).toString()); // the cancelled one waited 3
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", inKept.total(LOAD).toString());
    }

    /**
     * A nested Trace Block opened in a task cut off is cut off with all in it: it renders the fallback with
     * its wall time, and counts its own totals and what is cut off in it.
     */
    @Test
    void aBlockInACutOffTaskIsCutOff() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        Kept reqKept = Kept.of(req);
        List<String> read = Collections.synchronizedList(new ArrayList<>()); // on the worker, its thread, once it closed
        RunnableTask r = Tempo.runnable(MATCH, () -> {
            clock.add(1);
            Trace in = Tempo.trace(RERANK);
            Kept inKept = Kept.of(in);
            in.phase(DECODE);
            span(LOAD, 3);
            in.done();
            in.close();
            Collections.addAll(read, tree(inKept), inKept.toHeader(), "" + inKept.elapsedNanos(), inKept.toRuntime(-1), inKept.total(LOAD).toString(),
                    inKept.total(DECODE).toString(), "" + inKept.cutOff());
            clock.add(1);
        });
        RunnableTask other = Tempo.runnable(MATCH, () -> clock.add(2));
        clock.add(10);
        assertNull(onThread("worker-1", r::run));
        assertNull(onThread("worker-1", other::run));
        req.close();
        assertEquals(List.of("",
                "v1;x=0.2;T=%3F;N=%3F;S=00.0.0;e=1", // 3 ns of wall time: 0 µs; its phase and load cut off
                "3",
                "3.0E-9s", // no row, so no labelled phase
                "count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0",
                "count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0",
                "2"), read); // its cut-offs: the phase and the load
        assertEquals(lines("search 0+17"), tree(reqKept));
        assertEquals("count=2 sum=7 mean=3 min=2 max=5 waitSum=25 waitMax=15", reqKept.total(MATCH).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        assertEquals(5, reqKept.cutOff()); // and the two tasks and the nested Trace Block
        assertEquals(0, reqKept.misuses() + reqKept.dropped());
    }

    // ---- the nested Trace Block's options -------------------------------------------------------------

    /**
     * A nested Trace Block's row and all in it count against the trace's limit, first come, first served,
     * whatever its own limit: that is a sub-cap on the rows in it, its own row not counted, on top of the
     * trace's limit, which a nested Trace Block in it shares unless it sets its own.
     */
    @Test
    void aNestedTraceBlocksLimitIsASubCapUnderTheTracesLimit() {
        Trace req = Tempo.trace(SEARCH, opts().limit(4));
        Kept reqKept = Kept.of(req);
        span(MATCH, 1);
        Trace in = Tempo.trace(RERANK, new Options().limit(100)); // its row and two loads: the trace's limit is spent
        for (int i = 0; i < 3; i++) span(LOAD, 1);
        Kept inKept = Kept.of(in);
        in.close();
        assertEquals(1, inKept.cutOff());
        assertEquals(3, inKept.total(LOAD).count());
        span(MATCH, 1);
        req.close();
        assertEquals(lines(
                "search 0+5",
                "  match 0+1",
                "  rerank 1+3",
                "    load 1+1",
                "    load 2+1"), tree(reqKept));
        assertEquals(2, reqKept.cutOff()); // the last load and the last match
        assertEquals(2, reqKept.total(MATCH).count());
        assertEquals(0, req.ctx().unspent());

        Trace wide = Tempo.trace(SEARCH, opts());
        Kept wideKept = Kept.of(wide);
        Trace capped = Tempo.trace(RERANK, new Options().limit(3));
        Kept cappedKept = Kept.of(capped);
        span(LOAD, 1);
        Trace inner = Tempo.trace(INDEX);   // a row of the sub-cap, which it shares
        span(LOAD, 1);
        span(LOAD, 1);                      // past the sub-cap: cut off, in both
        assertEquals(1, inner.cutOff());
        inner.close();
        span(LOAD, 1);                      // past it too
        capped.close();
        assertEquals(2, cappedKept.cutOff());
        assertEquals(4, cappedKept.total(LOAD).count());
        assertEquals(lines(
                "rerank 0+4",
                "  load 0+1",
                "  index 1+2",
                "    load 1+1"), tree(cappedKept));
        span(MATCH, 1);                     // the trace's again: drawn
        wide.close();
        assertEquals(2, wideKept.cutOff());
        assertEquals(1, wideKept.total(MATCH).count());
        assertEquals(0, wideKept.misuses());
    }

    /** What a nested Trace Block's Options leave unset comes from the request; what they set applies. */
    @Test
    void aBlockInheritsWhatItsOptionsLeaveUnset() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true).limit(600).headerBytes(256));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options());
        Kept inKept = Kept.of(in);
        for (int i = 0; i < 550; i++) span(LOAD, 1); // the request's limit of 600, not the default
        in.close();
        assertEquals(0, req.cutOff());
        assertEquals(49, req.ctx().unspent()); // the nested Trace Block's row and its loads; a lane takes one row at a time at this limit
        assertTrue(in.measuresCpu());
        assertTrue(inKept.toHeader().length() <= 256 && inKept.toHeader().contains("x="), inKept.toHeader());
        assertEquals(0, inKept.cutOff());

        Trace own = Tempo.trace(INDEX, new Options().headerBytes(3000).cpu(false)); // in's depth: its handle and record
        for (int i = 0; i < 4; i++) span(MATCH, 1);
        Kept ownKept = Kept.of(own);
        for (int i = 0; i < 46; i++) span(LOAD, 1);
        own.close();
        req.close();
        assertEquals(2, reqKept.cutOff()); // the request's limit: 551 rows before, 49 left for own's row and 48 spans
        assertEquals(2, ownKept.cutOff());
        assertEquals(0, req.ctx().unspent());
        assertFalse(own.measuresCpu());
        // its own header limit: no ladder; the spans cut off in it count as dropped
        assertTrue(ownKept.toHeader().length() > 256 && ownKept.toHeader().contains(";x=0.2;"), ownKept.toHeader());

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Trace lenient = Tempo.trace(RERANK, new Options());
        assertThrows(AssertionError.class, () -> Here.span((Name) null));
        lenient.close();
        strict.close();
    }

    /** A nested Trace Block takes strictness from the trace: its own setting is ignored, either way. */
    @Test
    void aNestedTraceBlockTakesStrictnessFromTheTrace() {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options().strict(true));
        Here.span((Name) null).close(); // the request is lenient: healed as ?, counted
        in.close();
        req.close();
        assertEquals(1, reqKept.misuses());

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Trace lenient = Tempo.trace(RERANK, new Options().strict(false));
        assertThrows(AssertionError.class, () -> Here.span((Name) null));
        Span kept = Here.span(LOAD);
        kept.close();
        assertThrows(AssertionError.class, () -> kept.set(DECODE, 1)); // a strict trace lends every span a handle of its own
        lenient.close();
        strict.close();
    }

    @Test
    void cpuCarriesIntoTheBlocksTasks() throws Exception {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(false));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options().strict(true).cpu(true)); // its strict is ignored
        RunnableTask misused = Tempo.runnable(MATCH, () -> Here.span((Name) null).close());
        RunnableTask measured = Tempo.runnable(MATCH, () -> cpu.add(7));
        in.close();
        RunnableTask outside = Tempo.runnable(MATCH, () -> {
            cpu.add(3);
            Here.span((Name) null).close();
        });
        assertNull(onThread("worker-1", misused::run)); // lenient: counted only
        assertNull(onThread("worker-1", measured::run));
        assertNull(onThread("worker-1", outside::run));
        req.close();
        StringBuilder b = new StringBuilder();
        reqKept.forEachSpan(v -> b.append(v.name()).append('=').append(v.cpuNanos()).append(' '));
        assertEquals("search=-1 rerank=0 match=0 ?=-1 match=7 match=-1 ?=-1 ", b.toString());
        assertEquals(2, reqKept.misuses());
    }

    @Test
    void aBlockWritesItsOutputWithItsOwnLimit() {
        Trace req = Tempo.trace(SEARCH, opts().wallClock(() -> 1794567890123L));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options().headerBytes(256));
        Kept inKept = Kept.of(in);
        for (int i = 0; i < 40; i++) span(LOAD, 1);
        in.close();
        req.close();
        assertTrue(inKept.toHeader().length() <= 256, inKept.toHeader());
        assertTrue(inKept.toHeader().contains("x="), inKept.toHeader());           // past its limit: the ladder
        assertTrue(reqKept.toHeader().length() > 256 && !reqKept.toHeader().contains("x="), reqKept.toHeader());
        assertEquals(inKept.toHeader(), inKept.snapshot().toHeader());
    }

    @Test
    void aBlockPrintsItsOwnRuntimeWhenItCloses() {
        Trace req = Tempo.trace(SEARCH, opts());
        List<String> out = new ArrayList<>();
        Trace in = Tempo.trace(RERANK, Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT.to(out::add)));
        in.phase(LOAD);
        clock.add(2_000_000);
        in.done();
        in.close();
        req.close();
        assertEquals(List.of("rerank: 0.002s = 0.002s (load)"), out);
    }

    /** CPU time is off by default; a nested Trace Block takes the request's setting unless it sets its own. */
    @Test
    void aBlockTakesTheRequestsCpuSettingUnlessItSetsItsOwn() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu));   // off by default
        Trace on = Tempo.trace(RERANK, new Options().cpu(true)); // its own: on
        Trace inner = Tempo.trace(INDEX);                         // unset: the enclosing nested Trace Block's, on
        Span load = Here.span(LOAD);                             // a span: not measured
        cpu.add(3);
        Kept reqKept = Kept.of(req);
        load.close();
        assertTrue(inner.measuresCpu());
        inner.close();
        assertTrue(on.measuresCpu());
        on.close();
        Trace off = Tempo.trace(MATCH);                           // unset: the request's, off
        Here.span(DECODE).close();
        off.close();
        req.close();
        assertFalse(req.measuresCpu() || off.measuresCpu());
        assertEquals("search=-1 rerank=3 index=3 load=-1 match=-1 decode=-1", TempoTest.cpus(reqKept));

        Trace measured = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true));
        Kept measuredKept = Kept.of(measured);
        Trace taken = Tempo.trace(RERANK);                        // unset: the request's, on
        Trace own = Tempo.trace(INDEX, new Options().cpu(false)); // its own: off
        cpu.add(2);
        own.close();
        taken.close();
        measured.close();
        assertEquals("search=2 rerank=2 index=-1", TempoTest.cpus(measuredKept));
    }

    // ---- top-level and nested, the same code ---------------------------------------------------------

    /**
     * The same nested Trace Block, top-level and inside a request, reports the same for itself, when the request's
     * limit leaves it the rows its own limit gives it top-level (its own limit is ignored nested).
     */
    @Test
    void theSameBlockReportsTheSameTopLevelAndNested() {
        String top = block(null);
        Trace req = Tempo.trace(SEARCH, opts().limit(4)); // the load, the nested Trace Block's row, and two rows in it
        span(LOAD, 50);
        String nested = block(req);
        req.close();
        assertEquals(top, nested);
    }

    private String block(Trace outer) {
        Trace in = Tempo.trace(INDEX, outer == null ? opts().limit(2) : new Options().limit(2));
        Kept k = Kept.of(in);
        in.phase(DECODE);
        for (int i = 1; i <= 4; i++) span(LOAD, i);
        in.done();
        in.close();
        return TempoTest.tree(k) + k.total(LOAD) + " runtime=" + k.toRuntime(9);
    }

    // ---- cost ----------------------------------------------------------------------------------------

    @Test
    void aNestedTraceAndSpansInsideItAllocateNothing() {
        int n = 1_000;
        boolean warm = false;
        for (int round = 0; round < 8 && !warm; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
            Trace first = Tempo.trace(RERANK); // the lane's first nested Trace Block makes its depth's handle, once per lane
            span(LOAD, 1);
            first.close();
            long nested = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.trace(RERANK).close();
            });
            Trace in = Tempo.trace(INDEX);
            long spans = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Here.span(LOAD).close();
                    in.add(MATCH, 1);          // an entry in the nested Trace Block's scope
                }
            });
            in.close();
            req.close();
            warm = round >= 3 && nested == 0 && spans == 0;
            if (round == 7) {
                assertEquals(0, nested, "bytes allocated by " + n + " nested Trace Blocks");
                assertEquals(0, spans, "bytes allocated by spans and adds in a nested Trace Block");
            }
        }
    }

    /**
     * A nested Trace Block called 6,000 times in one request, each call with a task run on a pool: the
     * totals of the request and of every call stay exact. Within the default limit everything is drawn;
     * with a limit of 5,000 rows (three per call: the nested Trace Block's row and two for its task) the
     * calls past it are cut off, their tasks run on the pool all the same and still count in their call.
     */
    @Test
    void sixThousandBlockCallsWithATaskOnAPoolKeepTheirTotalsExact() throws Exception {
        int n = 6_000;
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(4);
        try {
            for (Options o : new Options[] {opts().cpu(false), opts().cpu(false).limit(5_000)}) {
                String what = "limit " + o.limit;
                Trace req = Tempo.trace(SEARCH, o);
                Kept reqKept = Kept.of(req);
                String[] calls = new String[n];
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    Kept inKept = Kept.of(in);
                    RunnableTask t = Tempo.runnable(MATCH, () -> clock.add(1));
                    pool.execute(t);
                    t.get();
                    in.close();
                    calls[i] = inKept.total(MATCH) + " " + inKept.total(RERANK).count(); // until the next call takes its depth
                }
                req.close();
                assertEquals("count=" + n + " sum=" + n + " mean=1 min=1 max=1 waitSum=0 waitMax=0", reqKept.total(MATCH).toString(), what);
                assertEquals(n, reqKept.total(RERANK).count(), what);
                assertEquals(0, reqKept.dropped() + reqKept.misuses(), what);
                // 1,666 calls fit 4,998 rows; the next two draw their row but not their task, the rest nothing
                assertEquals(o.limit == 5_000 ? 2 + 2 * (n - 1_668) : 0, reqKept.cutOff(), what);
                int[] rows = {0};
                reqKept.forEachSpan(v -> rows[0]++);
                assertEquals(o.limit == 5_000 ? 1 + 2 * 1_666 + 2 : 1 + 2 * n, rows[0], what); // a handoff and its task are one span
                assertEquals(reqKept.total(MATCH).toString(), reqKept.snapshot().total(MATCH).toString(), what);
                String call = "count=1 sum=1 mean=1 min=1 max=1 waitSum=0 waitMax=0 1";
                for (int i = 0; i < n; i++) assertEquals(call, calls[i], what + ", call " + i);
            }
        } finally {
            pool.shutdown();
        }
    }

    /** Adds in many nested Trace Blocks are events on each one's own row: each counts its own, the request all of them. */
    @Test
    void addsInManyBlocksEachCountInTheirOwn() {
        int n = 2_000;
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        for (int i = 0; i < n; i++) {
            Trace in = Tempo.trace(RERANK);
            Kept inKept = Kept.of(in);
            in.add(MATCH, i + 1);                // an event on the nested Trace Block's row
            in.close();
            Tempo.Total t = inKept.total(MATCH);     // until the next one takes its depth
            assertEquals(1 + "/" + (i + 1), t.count() + "/" + t.sum());
            if (i == 7) assertEquals(t.toString(), inKept.snapshot().total(MATCH).toString());
        }
        req.close();
        assertEquals("count=2000 sum=2001000 mean=1000 min=1 max=2000 waitSum=0 waitMax=0", reqKept.total(MATCH).toString());
        assertEquals(reqKept.total(MATCH).toString(), reqKept.snapshot().total(MATCH).toString());
    }

    /**
     * An add counts in the nested Trace Block it names and the ones enclosing it, not in one nested in it:
     * from inside an inner nested Trace Block, one of the outer one's counts in the outer one only, drawn or
     * cut off.
     */
    @Test
    void anAddInAnOuterBlockFromAnInnerOneCountsInTheOuterOnly() {
        for (int limit : new int[] {100_000, 1}) {
            String what = "limit " + limit;
            Trace req = Tempo.trace(SEARCH, opts().limit(limit));
            Kept reqKept = Kept.of(req);
            Trace outer = Tempo.trace(INDEX);             // the one row at limit 1
            Span cut = Here.span(DECODE);                // cut off at limit 1: all below is too
            Trace inner = Tempo.trace(SHARD);
            Kept innerKept = Kept.of(inner);
            Kept outerKept = Kept.of(outer);
            Trace innermost = Tempo.trace(RERANK);
            Kept innermostKept = Kept.of(innermost);
            outer.add(LOAD, 1);
            inner.add(LOAD, 2);
            innermost.add(LOAD, 4);
            span(LOAD, 8);
            innermost.close();
            inner.close();
            cut.close();
            outer.close();
            req.close();
            assertEquals("4/15", outerKept.total(LOAD).count() + "/" + outerKept.total(LOAD).sum(), what);
            assertEquals("3/14", innerKept.total(LOAD).count() + "/" + innerKept.total(LOAD).sum(), what);
            assertEquals("2/12", innermostKept.total(LOAD).count() + "/" + innermostKept.total(LOAD).sum(), what);
            assertEquals("4/15", reqKept.total(LOAD).count() + "/" + reqKept.total(LOAD).sum(), what);
            for (Kept b : new Kept[] {reqKept, outerKept, innerKept, innermostKept}) {
                assertEquals(b.total(LOAD).toString(), b.snapshot().total(LOAD).toString(), what);
            }
            assertEquals(limit == 1 ? 4 : 0, reqKept.cutOff(), what);
        }
    }

    /**
     * Nested Trace Blocks cut off, one after the other at the same depth and one inside the other, each
     * count only what was written in them, their own wall time included.
     */
    @Test
    void nestedTraceBlocksCutOffCountOnlyTheirOwn() {
        Trace req = Tempo.trace(SEARCH, opts().limit(0));
        Kept reqKept = Kept.of(req);
        Span cut = Here.span(DECODE);
        Trace a = Tempo.trace(INDEX);
        Kept aKept = Kept.of(a);
        span(LOAD, 1);
        Trace b = Tempo.trace(SHARD);
        Kept bKept = Kept.of(b);
        span(LOAD, 2);
        a.add(MATCH, 3);                                 // a's, from inside b
        b.close();
        assertEquals("1/2 0/0 1/2", bKept.total(LOAD).count() + "/" + bKept.total(LOAD).sum() + " " + bKept.total(MATCH).count() + "/"
                + bKept.total(MATCH).sum() + " " + bKept.total(SHARD).count() + "/" + bKept.total(SHARD).sum());
        a.close();
        assertEquals(Lane.FRAME, a.row);
        assertEquals("2/3 1/3 1/3", aKept.total(LOAD).count() + "/" + aKept.total(LOAD).sum() + " " + aKept.total(MATCH).count() + "/"
                + aKept.total(MATCH).sum() + " " + aKept.total(INDEX).count() + "/" + aKept.total(INDEX).sum());
        for (Trace x : new Trace[] {a, b}) {
            for (Name n : new Name[] {LOAD, MATCH, INDEX, SHARD}) assertEquals(x.total(n).toString(), x.snapshot().total(n).toString());
        }
        Trace c = Tempo.trace(INDEX);                    // after a, at its depth: its record, reset
        span(LOAD, 4);
        Kept cKept = Kept.of(c);
        c.close();
        assertEquals("1/4 0/0 1/4", cKept.total(LOAD).count() + "/" + cKept.total(LOAD).sum() + " " + cKept.total(MATCH).count() + "/"
                + cKept.total(MATCH).sum() + " " + cKept.total(INDEX).count() + "/" + cKept.total(INDEX).sum());
        cut.close();
        req.close();
        assertEquals("count=3 sum=7 mean=2 min=1 max=4 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        for (Kept x : new Kept[] {reqKept, cKept}) {
            for (Name n : new Name[] {LOAD, MATCH, INDEX, SHARD}) assertEquals(x.total(n).toString(), x.snapshot().total(n).toString());
        }
        assertEquals(0, reqKept.misuses());
    }

    /**
     * Past the room a lane has for events for the totals (fewer events of any kind than four per row and
     * 4,096 besides), what only the totals read goes to the lane-less totals: they stay exact, and the lane's events stop growing.
     */
    @Test
    void pastTheEventsALaneKeepsForTheTotalsTheyStayExact() {
        int n = 10_000;
        Trace req = Tempo.trace(SEARCH, opts().limit(0));
        Kept reqKept = Kept.of(req);
        for (int i = 0; i < n; i++) span(LOAD, 1);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        for (int i = 0; i < n; i++) span(LOAD, 2);
        in.close();
        assertTrue(req.lane.eventCount <= 4 * req.lane.rowCount + Lane.ROOM, req.lane.eventCount + " events");
        req.close();
        assertEquals("count=20000 sum=30000 mean=1 min=1 max=2 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        assertEquals("count=10000 sum=20000 mean=2 min=2 max=2 waitSum=0 waitMax=0", inKept.total(LOAD).toString());
        assertEquals(reqKept.total(LOAD).toString(), reqKept.snapshot().total(LOAD).toString());
        assertEquals(inKept.total(LOAD).toString(), inKept.snapshot().total(LOAD).toString());
    }

    /**
     * On a large lane, events for the totals only stop at the lane's room (four per row and 4,096 besides),
     * while a task that begins there afterwards still has its structural events: it is drawn, and all
     * totals stay exact.
     */
    @Test
    void eventsForTheTotalsLeaveRoomForATaskOnALargeLane() {
        int rows = 270_000, adds = 1_100_000; // more than the room: the rest goes to the lane-less totals
        Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE).cpu(false));
        Kept reqKept = Kept.of(req);
        for (int i = 0; i < rows; i++) span(LOAD, 1);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        for (int i = 0; i < adds; i++) in.add(MATCH, 1);
        assertTrue(req.lane.eventCount <= 4 * req.lane.rowCount + Lane.ROOM, req.lane.eventCount + " events");
        Tempo.runnable(DECODE, () -> span(LOAD, 2)).run();
        in.close();
        req.close();
        assertEquals(0, reqKept.dropped());
        assertEquals(1, reqKept.total(DECODE).count());
        assertEquals(1, inKept.total(DECODE).count());
        assertEquals(adds, inKept.total(MATCH).count());
        assertEquals(adds, reqKept.total(MATCH).count());
        assertEquals(rows + 1, reqKept.total(LOAD).count());
        assertEquals(1, inKept.total(LOAD).count());
        int[] drawn = {0};
        reqKept.forEachSpan(v -> {
            if (v.name() == DECODE) drawn[0]++;
        });
        assertTrue(drawn[0] > 0, "the task is drawn");
    }

    /**
     * An add to an outer nested Trace Block from a task of an inner one on another thread counts in the
     * outer one and the request, not in the inner one: that lane never entered the outer one, so the add
     * goes to its lane-less totals.
     */
    @Test
    void anAddToAnOuterBlockFromATaskOfAnInnerOneOnAnotherThreadCountsInTheOuterOnly() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Kept reqKept = Kept.of(req);
        Trace outer = Tempo.trace(INDEX);
        Kept outerKept = Kept.of(outer);
        Trace inner = Tempo.trace(SHARD);
        Kept innerKept = Kept.of(inner);
        RunnableTask task = Tempo.runnable(MATCH, () -> {
            outer.add(LOAD, 1);
            inner.add(LOAD, 2);
        });
        inner.close();
        outer.close();
        assertNull(onThread("worker-1", task::run));
        req.close();
        assertEquals("2/3", outerKept.total(LOAD).count() + "/" + outerKept.total(LOAD).sum());
        assertEquals("1/2", innerKept.total(LOAD).count() + "/" + innerKept.total(LOAD).sum());
        assertEquals("2/3", reqKept.total(LOAD).count() + "/" + reqKept.total(LOAD).sum());
        for (Kept b : new Kept[] {reqKept, outerKept, innerKept}) assertEquals(b.total(LOAD).toString(), b.snapshot().total(LOAD).toString());
    }

    /** The key of an event for the totals only keeps its name and the two depths that decide its nested Trace Blocks cut off. */
    @Test
    void anAddEventsKeyKeepsItsNameAndDepths() {
        for (int id : new int[] {0, 1, 4_095, Tempo.ADD_NAMES - 1}) {
            for (int high = -1; high < Lane.MAX_DEPTH; high++) {
                for (int low = -1; low <= high; low++) {
                    int key = Tempo.addKey(Tempo.ADD_WAIT, id, high, low);
                    assertEquals(Tempo.ADD_WAIT, key & Tempo.KIND_MASK);
                    assertEquals(id, Tempo.addName(key));
                    for (int d = 0; d < Lane.MAX_DEPTH; d++) assertEquals(low < d && d <= high, Tempo.addIn(key, d));
                }
            }
        }
    }

    /**
     * A request that calls a nested Trace Block hundreds of times, each with a task, allocates per call the
     * task only. Each loop runs once before it is measured: a depth's handle is made with the first span there.
     */
    @Test
    void manyBlockCallsWithATaskAllocateTheirTaskOnly() {
        int n = 400;
        Runnable nothing = () -> { };
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE).cpu(false));
            Tempo.runnable(MATCH, nothing).run();
            try (Trace in = Tempo.trace(RERANK)) {
                Tempo.runnable(MATCH, nothing).run();
            }
            long tasks = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.runnable(MATCH, nothing).run();
            });
            long blocks = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.trace(RERANK).close();
            });
            long both = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    Tempo.runnable(MATCH, nothing).run();
                    in.close();
                }
            });
            req.close();
            if (round >= 3 && both == tasks + blocks && blocks % n == 0 && tasks % n == 0) return;
            if (round == 9) assertEquals(tasks + blocks, both, "bytes of " + n + " nested Trace Block calls with a task each");
        }
    }

    /** Add counts in its nested Trace Block and the scopes enclosing it, from inside it, its task and after it. */
    @Test
    void addCountsInTheBlockFromInsideItsTasksAndAfter() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Kept reqKept = Kept.of(req);
        Trace outer = Tempo.trace(INDEX);
        Kept outerKept = Kept.of(outer);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        in.add(LOAD, 1);                               // in the nested Trace Block: its lane's entry
        Here.current().add(LOAD, 2);
        RunnableTask task = Tempo.runnable(MATCH, () -> Here.current().add(LOAD, 4));
        in.close();
        outer.close();
        in.add(LOAD, 8);                               // after the nested Trace Block closed: lane-less
        assertNull(onThread("worker-1", task::run));  // in the nested Trace Block's task, on its worker's lane
        assertNull(onThread("worker-2", () -> in.add(LOAD, 16))); // a thread outside the trace
        req.add(LOAD, 32);
        req.close();
        assertEquals("count=5 sum=31 mean=6 min=1 max=16 waitSum=0 waitMax=0", inKept.total(LOAD).toString());
        assertEquals("count=5 sum=31 mean=6 min=1 max=16 waitSum=0 waitMax=0", outerKept.total(LOAD).toString());
        assertEquals("count=6 sum=63 mean=10 min=1 max=32 waitSum=0 waitMax=0", reqKept.total(LOAD).toString());
        assertEquals(inKept.total(LOAD).toString(), inKept.snapshot().total(LOAD).toString());
        assertEquals(reqKept.total(LOAD).toString(), reqKept.snapshot().total(LOAD).toString());
    }

    /** A nested Trace Block and an add in it allocate nothing, also in a nested Trace Block called hundreds of times. */
    @Test
    void addInABlockAllocatesNothing() {
        int n = 400;
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
            Tempo.trace(RERANK).close(); // makes its depth's handle, once per lane
            long blocks = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.trace(RERANK).close();
            });
            long adds = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    in.add(LOAD, 5);
                    in.close();
                }
            });
            req.close();
            if (round >= 3 && adds == 0 && blocks == 0) return;
            if (round == 9) assertEquals("0 0", blocks + " " + adds, "bytes of " + n + " nested Trace Block calls, and with an add each");
        }
    }

    /**
     * Spans and phases cut off past the limit in a nested Trace Block allocate nothing, also in a nested
     * Trace Block called hundreds of times: their totals go to the lane, not to its record's lane-less
     * totals. A span drawn there first makes its depth's handle, before the measurement.
     */
    @Test
    void spansCutOffInANestedTraceBlockAllocateNothing() {
        int n = 200;
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(2 * n + 2)); // a row for each nested Trace Block, none in them
            Kept reqKept = Kept.of(req);
            try (Trace in = Tempo.trace(RERANK)) {
                Here.span(LOAD).close();
            }
            long blocks = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.trace(RERANK).close();
            });
            long cut = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    try (Span s = Here.span(LOAD)) {
                        s.phase(DECODE);
                    }
                    in.close();
                }
            });
            req.close();
            assertEquals(n + 1, reqKept.total(LOAD).count());
            assertEquals(2 * n, reqKept.cutOff()); // each load and its phase
            if (round >= 3 && cut == blocks && blocks % n == 0) return;
            if (round == 9) assertEquals(blocks, cut, "bytes of " + n + " nested Trace Block calls with a span cut off each");
        }
    }

    // ---- stop-points: a nested Trace Block's handle and record --------------------------------------

    /**
     * A nested Trace Block's handle is its depth's, as a span's: the next span or nested Trace Block opened
     * there takes it again, and the nested Trace Block then reads as nothing (misuse). Opening and closing
     * one costs no object.
     */
    @Test
    void aNestedTraceBlockIsItsDepthsHandle() {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        span(LOAD, 2);
        in.close();
        assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", inKept.total(LOAD).toString()); // until its depth opens again
        in.close();                                      // closing it again does nothing
        assertEquals(0, req.misuses());
        Span s = Here.span(MATCH);
        assertSame(in, s);                               // the depth's handle, now the match's
        s.close();
        assertEquals(Tempo.Total.EMPTY.toString(), inKept.total(LOAD).toString()); // a span read as a trace: empty, misuse
        assertEquals("", inKept.toHeader());
        assertEquals(2, req.misuses());
        Trace again = Tempo.trace(INDEX);
        assertSame(in, again);
        again.close();
        req.close();
        assertEquals(lines(
                "search 0+2",
                "  rerank 0+2",
                "    load 0+2",
                "  match 2+0",
                "  index 2+0"), tree(reqKept));
    }

    /**
     * While a nested Trace Block is open, a handle of a span outside it records nothing: a span opened on it
     * is NOOP, and an attribute, flag or phase on it is ignored, each counted as misuse. Within the nested
     * Trace Block, a span opened on a handle that is not the innermost heals as in any trace.
     */
    @Test
    void anOuterHandleIsBlockedWhileANestedTraceBlockIsOpen() {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Span outer = Here.span(LOAD);
        Trace in = Tempo.trace(RERANK);
        assertSame(NOOP, req.span(MATCH));
        assertSame(NOOP, outer.span(MATCH));
        outer.set(DECODE, 1).fail().phase(DECODE).done();
        req.waiting();
        outer.add(MATCH, 5);                             // an add is no write to the span: it counts
        assertEquals(7, req.misuses());
        in.span(MATCH);
        in.span(DECODE).close();                         // heals: closes the match, counted
        assertSame(in, Here.current());
        assertEquals(8, req.misuses());
        in.close();
        outer.set(DECODE, 2);                            // innermost outside nested Trace Blocks again
        outer.close();
        req.close();
        assertEquals(lines(
                "search 0+0",
                "  load 0+0 decode=2",
                "    rerank 0+0",
                "      match 0+0 healed",
                "      decode 0+0"), tree(reqKept));
        assertEquals(2, reqKept.total(MATCH).count());       // the add and the healed match

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Kept strictKept = Kept.of(strict);
        Trace nested = Tempo.trace(RERANK);
        assertThrows(AssertionError.class, () -> strict.span(MATCH));
        assertThrows(AssertionError.class, () -> strict.set(DECODE, 1));
        assertSame(nested, Here.current());
        nested.close();
        strict.close();
        assertEquals(2, strictKept.misuses());
    }

    /**
     * Closing an outer handle closes the nested Trace Blocks left open above it first, each counted as
     * misuse and each with its printer's line, the innermost first; the spans healed with them count once.
     * So a leaked nested Trace Block never keeps its trace open.
     */
    @Test
    void closingAnOuterHandleClosesTheNestedTraceBlocksLeftOpenAboveIt() {
        List<String> out = new ArrayList<>();
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Options printed = Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT.to(out::add));
        Trace a = Tempo.trace(INDEX, printed);
        Here.span(LOAD);                                 // left open
        Tempo.trace(RERANK, printed);                    // left open too
        clock.add(1_000_000);
        req.close();
        assertSame(NOOP, Here.current());
        assertEquals(List.of("rerank: 0.001s", "index: 0.001s"), out);
        assertEquals(3, reqKept.misuses());                   // two nested Trace Blocks and one heal of spans
        assertEquals(lines(
                "search 0+1000000",
                "  index 0+1000000 healed",
                "    load 0+1000000 healed",
                "      rerank 0+1000000 healed"), tree(reqKept));
        assertSame(NOOP, a.span(LOAD));                   // closed: misuse

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Tempo.trace(INDEX);
        assertThrows(AssertionError.class, strict::close); // thrown once it closed
        assertSame(NOOP, Here.current());
        assertEquals(1, strict.misuses());
    }

    /**
     * An onClose that opens a nested trace while the nested Trace Blocks left open are closed for it (an
     * instrumented logger) does not reset those whose onClose runs after it: each prints its own line.
     */
    @Test
    void anOnCloseOpeningANestedTraceKeepsTheOnCloseOfTheOthersPopped() {
        for (boolean strict : new boolean[] {false, true}) {
            List<String> out = new ArrayList<>();
            Consumer<String> log = line -> {
                try (Trace x = Tempo.trace(DECODE)) {
                    clock.add(500);
                }
                out.add(line);
            };
            Trace req = Tempo.trace(SEARCH, opts().strict(strict));
            Options logged = Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT.to(log));
            Trace a = Tempo.trace(INDEX, logged);
            clock.add(1_000_000);
            Tempo.trace(RERANK, logged); // left open
            clock.add(1_000_000);
            if (strict) assertThrows(AssertionError.class, a::close); // thrown once it closed
            else a.close();
            assertEquals(List.of("rerank: 0.001s", "index: 0.002s"), out);
            assertEquals(1, req.misuses());              // the nested Trace Block left open
            assertSame(req, Here.current());
            req.close();
        }
    }

    /**
     * Inside the onClose of a trace's root, the trace is closed: a trace opened there is a new one, and the
     * thread has no open span of the closed trace.
     */
    @Test
    void aTraceOpenedInTheOnCloseOfARootIsANewTrace() {
        List<String> out = new ArrayList<>();
        Context[] inner = new Context[1];
        Span[] current = new Span[1];
        Trace req = Tempo.trace(SEARCH, opts().onClose(Tempo.Printer.DEFAULT.to(line -> {
            try (Trace x = Tempo.trace(DECODE)) {
                inner[0] = x.ctx();
                Here.span(LOAD).close();
            }
            out.add(line);
        })));
        Kept reqKept = Kept.of(req);
        Tempo.trace(RERANK, Options.DEFAULTS.onClose(Tempo.Printer.DEFAULT.to(line -> {
            current[0] = Here.current();
            out.add(line);
        })));
        Here.span(LOAD);                                // left open: popped with the nested Trace Block
        clock.add(1_000_000);
        req.close();
        assertEquals(List.of("rerank: 0.001s", "search: 0.001s"), out);
        assertSame(NOOP, current[0]);
        assertNotNull(inner[0]);
        assertNotSame(req.ctx(), inner[0]);
        assertEquals(0, inner[0].misuses());
        assertEquals(2, reqKept.misuses());                  // the nested Trace Block left open, and one heal of spans
    }

    /** A nested Trace Block past the depth cap is the inert NOOP: it records nothing, and closing it does nothing. */
    @Test
    void aNestedTraceBlockPastTheDepthCapIsNoop() {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        for (int d = 1; d < Lane.MAX_DEPTH; d++) Here.span(LOAD);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        assertSame(NOOP, in);
        in.close();
        assertEquals(0, inKept.total(LOAD).count());
        req.close();
        assertEquals(1, reqKept.dropped());
        assertEquals(1, reqKept.misuses());                   // the spans left open, healed
    }

    /** A nested Trace Block reads only on its thread: elsewhere it is empty, counted as misuse. */
    @Test
    void aNestedTraceBlockReadsOnlyOnItsThread() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK);
        span(LOAD, 1);
        String[] read = new String[2];
        assertNull(onThread("worker-1", () -> {
            read[0] = in.toHeader();
            read[1] = in.total(LOAD).toString();
        }));
        assertEquals("", read[0]);
        assertEquals(Tempo.Total.EMPTY.toString(), read[1]);
        assertEquals(2, req.misuses());
        assertEquals(1, in.total(LOAD).count());
        in.close();
        req.close();
        assertNull(onThread("worker-1", () -> assertEquals(1, reqKept.total(LOAD).count()))); // the trace's root: any thread
    }

    /**
     * The record of a nested Trace Block is reused at its depth: what the earlier one counted off its lanes
     * (an add from a thread outside the trace) does not show in the next one there.
     */
    @Test
    void aReusedRecordStartsEmpty() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts());
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK);
        Kept inKept = Kept.of(in);
        assertNull(onThread("worker-1", () -> in.add(LOAD, 4))); // lane-less: no lane of this trace there
        in.close();
        assertEquals("1/4", inKept.total(LOAD).count() + "/" + inKept.total(LOAD).sum());
        Trace next = Tempo.trace(INDEX);
        assertSame(in, next);
        assertEquals("0/0", next.total(LOAD).count() + "/" + next.total(LOAD).sum());
        next.close();
        req.close();
        assertEquals(1, reqKept.total(LOAD).count());
        assertEquals(0, reqKept.misuses());
    }

    /** A task submitted under a sub-cap takes its two rows from it, at its submit; past it, the task is cut off. */
    @Test
    void aTaskTakesItsRowsFromTheSubCap() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options().limit(3));
        RunnableTask drawn = Tempo.runnable(MATCH, () -> span(LOAD, 1));
        RunnableTask cut = Tempo.runnable(MATCH, () -> span(LOAD, 1)); // one row left: cut off
        drawn.run();
        cut.run();
        assertEquals(2, in.cutOff());                     // the second task and its load
        assertEquals(2, in.total(MATCH).count());
        assertEquals(2, in.total(LOAD).count());
        in.close();
        req.close();
        assertEquals(lines(
                "search 0+2",
                "  rerank 0+2",
                "    match 0+1 handoff~0",
                "      load 0+1"), tree(reqKept));
    }

    // ---- immutable options ---------------------------------------------------------------------------

    @Test
    void optionsAreImmutableAndEverySetterReturnsACopy() {
        Options base = Options.DEFAULTS;
        Options[] derived = {
                base.limit(64), base.cpu(true), base.cpuClock(() -> 1), base.wallClock(() -> 1), base.headerBytes(1),
                base.clock(() -> 1), base.lanes(1), base.strict(true)};
        for (Options o : derived) assertNotSame(base, o);
        assertEquals(100_000, base.limit);
        assertFalse(base.cpu);
        assertNull(base.cpuClock);
        assertEquals(3000, base.headerBytes);
        assertSame(Tempo.SYSTEM_CLOCK, base.clock);
        assertEquals(256, base.lanes);
        assertFalse(base.strict);
        Options block = base.limit(64).strict(true), debug = block.cpu(true);
        assertEquals(64, debug.limit);
        assertEquals(Options.MAX_LIMIT, base.limit(Integer.MAX_VALUE).limit); // a task's row at its submit fits
        assertEquals(0, base.limit(-1).limit);
        assertTrue(debug.strict);
        assertTrue(debug.cpu);
        assertFalse(block.cpu || block.isSet(Options.CPU)); // a derived setting never leaks back
    }

    @Test
    void aBlockKeepsTheRequestsClockAndLanes() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().lanes(1));
        Kept reqKept = Kept.of(req);
        Trace in = Tempo.trace(RERANK, new Options().clock(() -> 0).lanes(64));
        clock.add(5);
        in.close();
        Task t = Here.task(MATCH);
        assertNull(onThread("worker-1", () -> assertSame(NOOP, t.begin()))); // the request's one lane: none left
        req.close();
        assertEquals(lines(
                "search 0+5",
                "  rerank 0+5"), tree(reqKept));
        assertEquals(1, reqKept.cutOff());
        assertEquals(0, reqKept.dropped());
    }
}
