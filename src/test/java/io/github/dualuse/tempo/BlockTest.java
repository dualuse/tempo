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
import java.util.concurrent.atomic.AtomicReference;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.allocatedBy;
import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.onThread;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/**
 * A trace started inside another one: a nested Trace Block, which joins the outer trace as a subtree and
 * works for itself as if it were top-level, with its own totals, strictness, CPU setting and output;
 * the limit is the outer trace's.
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
        try (Span s = Tempo.span(n)) {
            clock.add(nanos);
        }
    }

    // ---- totals: the nested Trace Block's subtree, computed on read -----------------------------------

    @Test
    void aBlockCountsItsOwnSubtreeAndTheRequestCountsEverything() {
        Trace req = Tempo.trace(SEARCH, opts().limit(2));
        span(LOAD, 100);                 // the request's, before the nested Trace Block
        Trace in = Tempo.trace(RERANK);
        span(LOAD, 30);
        span(LOAD, 5);                   // past the limit: cut off, an event of the nested Trace Block
        in.add(LOAD, 2);                 // measured elsewhere, under the nested Trace Block
        in.close();
        span(LOAD, 7);                   // the request's, after the nested Trace Block
        req.add(LOAD, 1);
        req.close();
        assertEquals("count=3 sum=37 mean=12 min=2 max=30 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=6 sum=145 mean=24 min=1 max=100 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString()); // a snapshot reads the same
        assertEquals(req.total(LOAD).toString(), req.snapshot().total(LOAD).toString());
        assertEquals(1, in.total(RERANK).count()); // the nested Trace Block's own root is in its subtree
        assertEquals(0, in.total(SEARCH).count());
        assertEquals(0, req.misuses());
        req.release();
        assertEquals(0, in.total(LOAD).count());
    }

    @Test
    void sequentialBlocksEachCountTheirOwn() {
        Trace req = Tempo.trace(SEARCH, opts().limit(16));
        List<String> totals = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            Trace in = Tempo.trace(RERANK);
            in.phase(DECODE);
            span(LOAD, i + 1);
            in.done();
            in.close();
            totals.add(in.total(LOAD).count() + "/" + in.total(LOAD).sum() + "/" + in.total(DECODE).count());
        }
        req.close();
        for (int i = 0; i < 40; i++) assertEquals("1/" + (i + 1) + "/1", totals.get(i));
        assertEquals("count=40 sum=820 mean=20 min=1 max=40 waitSum=0 waitMax=0", req.total(LOAD).toString());
        req.release();
    }

    @Test
    void cutOffSpansCountPerBlock() {
        Trace req = Tempo.trace(SEARCH, opts().limit(1));
        Trace in = Tempo.trace(RERANK);       // the one row
        span(MATCH, 3);
        try (Span s = Tempo.span(MATCH)) {    // a phase of a cut-off span counts in its scope too
            s.phase(DECODE);
            clock.add(4);
        }
        in.close();
        span(MATCH, 10);
        span(MATCH, 20);
        req.close();
        assertEquals("count=2 sum=7 mean=3 min=3 max=4 waitSum=0 waitMax=0", in.total(MATCH).toString());
        assertEquals("count=4 sum=37 mean=9 min=3 max=20 waitSum=0 waitMax=0", req.total(MATCH).toString());
        assertEquals(1, in.total(DECODE).count());
        assertEquals(1, req.total(DECODE).count());
        assertEquals(lines("rerank 0+7"), tree(in));
        req.release();
    }

    /**
     * A nested Trace Block's total reads the nested Trace Block, not the request: on its lane only from its
     * open to its end, so the same nested Trace Block reads the same whether the request recorded a hundred
     * spans before it or ten thousand.
     */
    @Test
    void aBlocksTotalReadsTheBlockNotTheRequest() {
        Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE)); // every span a row
        Trace[] blocks = new Trace[2];
        long[] bytes = new long[2];
        for (int k = 0; k < 2; k++) {
            for (int i = 0; i < (k == 0 ? 100 : 10_000); i++) span(MATCH, 1);
            Trace in = blocks[k] = Tempo.trace(RERANK);
            in.add(LOAD, 2);                           // an entry of the nested Trace Block
            for (int i = 0; i < 3; i++) span(LOAD, 1);
            in.close();
            in.total(LOAD);
            bytes[k] = allocatedBy(() -> in.total(LOAD));
        }
        req.close();
        assertEquals(bytes[0], bytes[1], "bytes of a nested Trace Block's total read after 100 and after 10,000 spans");
        for (Trace in : blocks) {
            assertEquals("count=4 sum=5 mean=1 min=1 max=2 waitSum=0 waitMax=0", in.total(LOAD).toString());
            assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString());
        }
        req.release();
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
                List<Trace> blocks = Collections.synchronizedList(new ArrayList<>());
                List<RunnableTask> later = new ArrayList<>();
                List<java.util.concurrent.Future<?>> running = new ArrayList<>();
                java.util.ArrayDeque<Trace> open = new java.util.ArrayDeque<>();
                for (int op = 0; op < 120; op++) {
                    switch (random.nextInt(9)) {
                        case 0: case 1:
                            if (open.size() < 3) {
                                Trace in = Tempo.trace(open.size() % 2 == 0 ? RERANK : INDEX, random.nextBoolean() ? null : new Options().limit(3));
                                blocks.add(in);
                                open.push(in);
                            }
                            break;
                        case 2:
                            if (!open.isEmpty()) open.pop().close();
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
                                    blocks.add(in);
                                    span(DECODE, 1);
                                    Tempo.runnable(MATCH, () -> span(DECODE, 1)).run();
                                    in.close();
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
                            Tempo.current().add(DECODE, 3);
                    }
                }
                for (java.util.concurrent.Future<?> f : running) f.get();
                for (RunnableTask t : later) running.add(pool.submit(t));
                for (java.util.concurrent.Future<?> f : running) f.get();
                while (!open.isEmpty()) open.pop().close();
                req.close();
                for (Trace in : blocks) {
                    Tempo.Snapshot snap = in.snapshot();
                    for (Name n : new Name[]{LOAD, MATCH, DECODE}) assertEquals(snap.total(n).toString(), in.total(n).toString(), "seed " + seed + " " + n);
                }
                assertEquals(0, req.misuses(), "seed " + seed);
                req.release();
            }
        } finally {
            pool.shutdown();
        }
    }

    // ---- nesting -------------------------------------------------------------------------------------

    @Test
    void blocksNestAndEachCountsItsOwnSubtree() {
        Trace req = Tempo.trace(SEARCH, opts());
        Trace a = Tempo.trace(INDEX);
        span(LOAD, 1);
        Trace b = Tempo.trace(SHARD);
        span(LOAD, 2);
        b.close();
        span(LOAD, 4);
        a.close();
        span(LOAD, 8);
        req.close();
        assertEquals("count=3 sum=7 mean=2 min=1 max=4 waitSum=0 waitMax=0", a.total(LOAD).toString());
        assertEquals("count=1 sum=2 mean=2 min=2 max=2 waitSum=0 waitMax=0", b.total(LOAD).toString());
        assertEquals("count=4 sum=15 mean=3 min=1 max=8 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(lines(
                "index 0+7",
                "  load 0+1",
                "  shard 1+2",
                "    load 1+2",
                "  load 3+4"), tree(a));
        assertEquals(lines(
                "shard 0+2",
                "  load 0+2"), tree(b));
        assertEquals(lines(
                "search 0+15",
                "  index 0+7",
                "    load 0+1",
                "    shard 1+2",
                "      load 1+2",
                "    load 3+4",
                "  load 7+8"), tree(req));
        req.release();
    }

    // ---- nested Trace Blocks and tasks on other threads -----------------------------------------------

    /** A task submitted in a nested Trace Block carries it to the thread where it runs, also after the nested Trace Block closed. */
    @Test
    void aBlocksTasksCountAfterTheBlockClosed() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Trace in = Tempo.trace(RERANK);
        clock.add(10);
        RunnableTask r = Tempo.runnable(MATCH, () -> span(LOAD, 5));
        clock.add(20);
        in.close();                                // before its task even began
        RunnableTask outside = Tempo.runnable(MATCH, () -> span(LOAD, 1));
        assertNull(onThread("worker-1", r::run));
        assertNull(onThread("worker-1", outside::run));
        req.close();
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=20 waitMax=20", in.total(MATCH).toString());
        assertEquals("count=2 sum=6 mean=3 min=1 max=5 waitSum=25 waitMax=20", req.total(MATCH).toString());
        assertEquals(in.total(MATCH).toString(), in.snapshot().total(MATCH).toString());
        assertEquals(0, req.misuses() + req.dropped());
        req.release();
    }

    /**
     * A task belongs, with everything in it, to the scope it was submitted from, wherever it runs: one
     * submitted in a nested Trace Block that closed and run inline in a sibling nested Trace Block counts in
     * the first only, drawn or cut off, and its spans are drawn where it was submitted.
     */
    @Test
    void aTaskSubmittedInOneBlockAndRunInAnotherBelongsToTheFirst() {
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
            RunnableTask t = Tempo.runnable(MATCH, () -> span(LOAD, 3));
            b1.close();
            Trace b2 = Tempo.trace(SHARD);
            clock.add(2);
            t.run();
            b2.close();
            req.close();
            String what = "kind " + kind;
            assertEquals("1/1", b1.total(MATCH).count() + "/" + b1.total(LOAD).count(), what);
            assertEquals("0/0", b2.total(MATCH).count() + "/" + b2.total(LOAD).count(), what);
            assertEquals("1/1", req.total(MATCH).count() + "/" + req.total(LOAD).count(), what);
            assertEquals(b1.total(LOAD).toString(), b1.snapshot().total(LOAD).toString(), what);
            assertEquals(b2.total(LOAD).toString(), b2.snapshot().total(LOAD).toString(), what);
            assertEquals(b1.total(MATCH).toString(), b1.snapshot().total(MATCH).toString(), what);
            assertEquals(trees[kind], tree(req), what);
            assertEquals(0, req.misuses() + req.dropped(), what);
            req.release();
        }
    }

    /** A task cut off in one nested Trace Block and cancelled in another counts its queue wait in the first only. */
    @Test
    void aCutOffTaskCancelledInAnotherBlockCountsItsWaitInTheFirst() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        Trace b1 = Tempo.trace(INDEX);
        RunnableTask t = Tempo.runnable(MATCH, () -> fail("cancelled"));
        b1.close();
        Trace b2 = Tempo.trace(SHARD);
        clock.add(7);
        assertTrue(t.cancel());
        b2.close();
        req.close();
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=7 waitMax=7", b1.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=0 waitMax=0", b2.total(MATCH).toString());
        assertEquals("count=0 sum=0 mean=0 min=0 max=0 waitSum=7 waitMax=7", req.total(MATCH).toString());
        for (Trace b : new Trace[] {req, b1, b2}) assertEquals(b.total(MATCH).toString(), b.snapshot().total(MATCH).toString());
        req.release();
    }

    /** A task of the request run inline inside a nested Trace Block is the request's, not the nested Trace Block's. */
    @Test
    void aRequestsTaskRunInsideABlockIsNotTheBlocks() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        RunnableTask t = Tempo.runnable(MATCH, () -> {
            span(LOAD, 3);
            span(DECODE, 4);
        });
        Trace in = Tempo.trace(RERANK);
        t.run();
        in.close();
        req.close();
        assertEquals("0/0/0", in.total(MATCH).count() + "/" + in.total(LOAD).count() + "/" + in.total(DECODE).count());
        assertEquals("1/1/1", req.total(MATCH).count() + "/" + req.total(LOAD).count() + "/" + req.total(DECODE).count());
        assertEquals(lines("rerank 0+7"), tree(in));
        req.release();
    }

    @Test
    void aCutOffTaskInABlockCountsInTheBlock() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        Trace in = Tempo.trace(RERANK);
        RunnableTask r = Tempo.runnable(MATCH, () -> span(LOAD, 5));
        clock.add(20);
        RunnableTask cancelled = Tempo.runnable(MATCH, () -> fail("cancelled"));
        clock.add(3);
        assertTrue(cancelled.cancel());
        r.run();                                       // inline, cut off
        in.close();
        req.close();
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=26 waitMax=23", in.total(MATCH).toString()); // the cancelled one waited 3
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", in.total(LOAD).toString());
        req.release();
    }

    /**
     * A nested Trace Block opened in a task cut off is cut off with all in it: it renders the fallback with
     * its wall time, and counts its own totals and what is cut off in it.
     */
    @Test
    void aBlockInACutOffTaskIsCutOff() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).limit(0));
        AtomicReference<Trace> block = new AtomicReference<>();
        RunnableTask r = Tempo.runnable(MATCH, () -> {
            clock.add(1);
            Trace in = Tempo.trace(RERANK);
            in.phase(DECODE);
            span(LOAD, 3);
            in.done();
            in.close();
            block.set(in);
            clock.add(1);
        });
        RunnableTask other = Tempo.runnable(MATCH, () -> clock.add(2));
        clock.add(10);
        assertNull(onThread("worker-1", r::run));
        assertNull(onThread("worker-1", other::run));
        req.close();
        Trace in = block.get();
        assertEquals("", tree(in));
        assertEquals("v1;x=0.2;T=%3F;N=%3F;S=00.0.0;e=1", in.toHeader()); // 3 ns of wall time: 0 µs; its phase and load cut off
        assertEquals(3, in.elapsedNanos());
        assertEquals("3.0E-9s", in.toRuntime(-1)); // no row, so no labelled phase
        assertEquals(lines("search 0+17"), tree(req));
        assertEquals("count=2 sum=7 mean=3 min=2 max=5 waitSum=25 waitMax=15", req.total(MATCH).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", in.total(DECODE).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(2, in.cutOff());  // the phase and the load
        assertEquals(5, req.cutOff()); // and the two tasks and the nested Trace Block
        assertEquals(0, req.misuses() + req.dropped());
        req.release();
    }

    // ---- the nested Trace Block's options -------------------------------------------------------------

    /**
     * A nested Trace Block has no limit of its own: its row and all in it count against the trace's limit,
     * first come, first served, and a limit in its Options is ignored.
     */
    @Test
    void aNestedTraceBlockTakesTheTracesLimitAndIgnoresItsOwn() {
        Trace req = Tempo.trace(SEARCH, opts().limit(4));
        span(MATCH, 1);
        Trace in = Tempo.trace(RERANK, new Options().limit(100)); // its row and two loads: the limit is spent
        for (int i = 0; i < 3; i++) span(LOAD, 1);
        in.close();
        span(MATCH, 1);
        req.close();
        assertEquals(lines(
                "search 0+5",
                "  match 0+1",
                "  rerank 1+3",
                "    load 1+1",
                "    load 2+1"), tree(req));
        assertEquals(2, req.cutOff()); // the last load and the last match
        assertEquals(1, in.cutOff());
        assertEquals(3, in.total(LOAD).count());
        assertEquals(2, req.total(MATCH).count());
        assertEquals(0, req.ctx.unspent());
        req.release();
    }

    /** What a nested Trace Block's Options leave unset comes from the request; what they set applies. */
    @Test
    void aBlockInheritsWhatItsOptionsLeaveUnset() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true).limit(600).headerBytes(256));
        Trace in = Tempo.trace(RERANK, new Options());
        for (int i = 0; i < 550; i++) span(LOAD, 1); // the request's limit of 600, not the default
        in.close();
        assertEquals(0, req.cutOff());
        assertEquals(49, req.ctx.unspent()); // the nested Trace Block's row and its loads; a lane takes one row at a time at this limit
        assertTrue(in.measuresCpu());
        assertTrue(in.toHeader().length() <= 256 && in.toHeader().contains("x="), in.toHeader());

        Trace own = Tempo.trace(INDEX, new Options().limit(42).headerBytes(3000).cpu(false)); // its limit is ignored
        for (int i = 0; i < 4; i++) span(MATCH, 1);
        for (int i = 0; i < 46; i++) span(LOAD, 1);
        own.close();
        req.close();
        assertEquals(2, req.cutOff()); // the request's limit: 551 rows before, 49 left for own's row and 48 spans
        assertEquals(2, own.cutOff());
        assertEquals(0, in.cutOff());
        assertEquals(0, req.ctx.unspent());
        assertFalse(own.measuresCpu());
        // its own header limit: no ladder; the spans cut off in it count as dropped
        assertTrue(own.toHeader().length() > 256 && own.toHeader().contains(";x=0.2;"), own.toHeader());
        req.release();

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Trace lenient = Tempo.trace(RERANK, new Options());
        assertThrows(AssertionError.class, () -> Tempo.span((Name) null));
        lenient.close();
        strict.close();
        strict.release();
    }

    @Test
    void aStrictBlockThrowsInsideAndALenientOneNeverLoosensAStrictRequest() {
        Trace req = Tempo.trace(SEARCH, opts());
        Trace in = Tempo.trace(RERANK, new Options().strict(true));
        assertThrows(AssertionError.class, () -> Tempo.span((Name) null));
        Span kept = Tempo.span(LOAD);
        kept.close();
        in.close();
        Tempo.span((Name) null).close(); // the request is lenient: healed as ?, counted
        req.close();
        assertEquals(2, req.misuses());
        req.release();
        assertThrows(AssertionError.class, () -> kept.set(DECODE, 1)); // a strict nested Trace Block never pools its handles

        Trace strict = Tempo.trace(SEARCH, opts().strict(true));
        Trace lenient = Tempo.trace(RERANK, new Options().strict(false));
        assertThrows(AssertionError.class, () -> Tempo.span((Name) null));
        lenient.close();
        strict.close();
        strict.release();
    }

    @Test
    void strictAndCpuCarryIntoTheBlocksTasks() throws Exception {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(false));
        Trace in = Tempo.trace(RERANK, new Options().strict(true).cpu(true));
        RunnableTask misused = Tempo.runnable(MATCH, () -> Tempo.span((Name) null).close());
        RunnableTask measured = Tempo.runnable(MATCH, () -> cpu.add(7));
        in.close();
        RunnableTask outside = Tempo.runnable(MATCH, () -> {
            cpu.add(3);
            Tempo.span((Name) null).close(); // lenient here: counted only
        });
        assertTrue(onThread("worker-1", misused::run) instanceof AssertionError);
        assertNull(onThread("worker-1", measured::run));
        assertNull(onThread("worker-1", outside::run));
        req.close();
        StringBuilder b = new StringBuilder();
        req.forEachSpan(v -> b.append(v.name()).append('=').append(v.cpuNanos()).append(' '));
        assertEquals("search=-1 rerank=0 match=0 match=7 match=-1 ?=-1 ", b.toString());
        assertEquals(2, req.misuses());
        req.release();
    }

    @Test
    void aBlockWritesItsOutputWithItsOwnLimit() {
        Trace req = Tempo.trace(SEARCH, opts().wallClock(() -> 1794567890123L));
        Trace in = Tempo.trace(RERANK, new Options().headerBytes(256));
        for (int i = 0; i < 40; i++) span(LOAD, 1);
        in.close();
        req.close();
        assertTrue(in.toHeader().length() <= 256, in.toHeader());
        assertTrue(in.toHeader().contains("x="), in.toHeader());           // past its limit: the ladder
        assertTrue(req.toHeader().length() > 256 && !req.toHeader().contains("x="), req.toHeader());
        assertEquals(in.toHeader(), in.snapshot().toHeader());
        req.release();
    }

    @Test
    void aBlockPrintsItsOwnRuntimeWhenItCloses() {
        Trace req = Tempo.trace(SEARCH, opts());
        List<String> out = new ArrayList<>();
        Trace in = Tempo.trace(RERANK).printOnClose(out::add, "rerank");
        in.phase(LOAD);
        clock.add(2_000_000);
        in.done();
        in.close();
        req.close();
        assertEquals(List.of("rerank: 0.002s = 0.002s (load)"), out);
        req.release();
    }

    /** CPU time is off by default; a nested Trace Block takes the request's setting unless it sets its own. */
    @Test
    void aBlockTakesTheRequestsCpuSettingUnlessItSetsItsOwn() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu));   // off by default
        Trace on = Tempo.trace(RERANK, new Options().cpu(true)); // its own: on
        Trace inner = Tempo.trace(INDEX);                         // unset: the enclosing nested Trace Block's, on
        Span load = Tempo.span(LOAD).cpu();                       // asks, and is measured
        cpu.add(3);
        load.close();
        inner.close();
        on.close();
        Trace off = Tempo.trace(MATCH);                           // unset: the request's, off
        Tempo.span(DECODE).cpu().close();                         // asks, and is not measured
        off.close();
        req.close();
        assertFalse(req.measuresCpu() || off.measuresCpu());
        assertTrue(on.measuresCpu() && inner.measuresCpu());
        assertEquals("search=-1 rerank=3 index=3 load=3 match=-1 decode=-1", TempoTest.cpus(req));

        Trace measured = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true));
        Trace taken = Tempo.trace(RERANK);                        // unset: the request's, on
        Trace own = Tempo.trace(INDEX, new Options().cpu(false)); // its own: off
        cpu.add(2);
        own.close();
        taken.close();
        measured.close();
        assertEquals("search=2 rerank=2 index=-1", TempoTest.cpus(measured));
        req.release();
        measured.release();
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
        req.release();
    }

    private String block(Trace outer) {
        Trace in = Tempo.trace(INDEX, outer == null ? opts().limit(2) : new Options().limit(2));
        in.phase(DECODE);
        for (int i = 1; i <= 4; i++) span(LOAD, i);
        in.done();
        in.close();
        String r = tree(in) + in.total(LOAD) + " runtime=" + in.toRuntime(9);
        if (outer == null) in.release();
        return r;
    }

    // ---- cost ----------------------------------------------------------------------------------------

    @Test
    void aNestedTraceIsOneObjectAndSpansInsideItAllocateNothing() {
        int n = 1_000;
        Trace[] blocks = new Trace[n];
        boolean warm = false;
        for (int round = 0; round < 8 && !warm; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
            Trace first = Tempo.trace(RERANK); // the lane's first nested Trace Block sets up its scope arrays, once per lane
            span(LOAD, 1);
            first.close();
            long nested = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    blocks[i] = Tempo.trace(RERANK);
                    blocks[i].close();
                }
            });
            Trace in = Tempo.trace(INDEX);
            long spans = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Tempo.span(LOAD).close();
                    in.add(MATCH, 1);          // an entry in the nested Trace Block's scope
                }
            });
            in.close();
            req.close();
            req.release();
            warm = round >= 3 && nested > 0 && nested % n == 0 && nested / n <= 160 && spans == 0;
            if (round == 7) {
                assertTrue(nested > 0 && nested % n == 0 && nested / n <= 160, "a nested Trace Block allocated " + nested + " B for " + n);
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
                Trace[] calls = new Trace[n];
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    RunnableTask t = Tempo.runnable(MATCH, () -> clock.add(1));
                    pool.execute(t);
                    t.get();
                    in.close();
                    calls[i] = in;
                }
                req.close();
                assertEquals("count=" + n + " sum=" + n + " mean=1 min=1 max=1 waitSum=0 waitMax=0", req.total(MATCH).toString(), what);
                assertEquals(n, req.total(RERANK).count(), what);
                assertEquals(0, req.dropped() + req.misuses(), what);
                // 1,666 calls fit 4,998 rows; the next two draw their row but not their task, the rest nothing
                assertEquals(o.limit == 5_000 ? 2 + 2 * (n - 1_668) : 0, req.cutOff(), what);
                int[] rows = {0};
                req.forEachSpan(v -> rows[0]++);
                assertEquals(o.limit == 5_000 ? 1 + 2 * 1_666 + 2 : 1 + 2 * n, rows[0], what); // a handoff and its task are one span
                assertEquals(req.total(MATCH).toString(), req.snapshot().total(MATCH).toString(), what);
                for (int i = 0; i < n; i++) {
                    assertEquals("count=1 sum=1 mean=1 min=1 max=1 waitSum=0 waitMax=0", calls[i].total(MATCH).toString(), what + ", call " + i);
                    assertEquals(1, calls[i].total(RERANK).count(), what + ", call " + i);
                }
                req.release();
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
        Trace[] blocks = new Trace[n];
        for (int i = 0; i < n; i++) {
            blocks[i] = Tempo.trace(RERANK);
            blocks[i].add(MATCH, i + 1);                // an event on the nested Trace Block's row
            blocks[i].close();
        }
        req.close();
        for (int i = 0; i < n; i++) {
            Tempo.Total t = blocks[i].total(MATCH);
            assertEquals(1 + "/" + (i + 1), t.count() + "/" + t.sum());
        }
        assertEquals(blocks[7].total(MATCH).toString(), blocks[7].snapshot().total(MATCH).toString());
        assertEquals("count=2000 sum=2001000 mean=1000 min=1 max=2000 waitSum=0 waitMax=0", req.total(MATCH).toString());
        assertEquals(req.total(MATCH).toString(), req.snapshot().total(MATCH).toString());
        req.release();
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
            Trace outer = Tempo.trace(INDEX);             // the one row at limit 1
            Span cut = Tempo.span(DECODE);                // cut off at limit 1: all below is too
            Trace inner = Tempo.trace(SHARD);
            Trace innermost = Tempo.trace(RERANK);
            outer.add(LOAD, 1);
            inner.add(LOAD, 2);
            innermost.add(LOAD, 4);
            span(LOAD, 8);
            innermost.close();
            inner.close();
            cut.close();
            outer.close();
            req.close();
            assertEquals("4/15", outer.total(LOAD).count() + "/" + outer.total(LOAD).sum(), what);
            assertEquals("3/14", inner.total(LOAD).count() + "/" + inner.total(LOAD).sum(), what);
            assertEquals("2/12", innermost.total(LOAD).count() + "/" + innermost.total(LOAD).sum(), what);
            assertEquals("4/15", req.total(LOAD).count() + "/" + req.total(LOAD).sum(), what);
            for (Trace b : new Trace[] {req, outer, inner, innermost}) {
                assertEquals(b.total(LOAD).toString(), b.snapshot().total(LOAD).toString(), what);
            }
            assertEquals(limit == 1 ? 4 : 0, req.cutOff(), what);
            req.release();
        }
    }

    /**
     * Nested Trace Blocks cut off, one after the other at the same depth and one inside the other, each
     * count only what was written in them, their own wall time included.
     */
    @Test
    void nestedTraceBlocksCutOffCountOnlyTheirOwn() {
        Trace req = Tempo.trace(SEARCH, opts().limit(0));
        Span cut = Tempo.span(DECODE);
        Trace a = Tempo.trace(INDEX);
        span(LOAD, 1);
        Trace b = Tempo.trace(SHARD);
        span(LOAD, 2);
        a.add(MATCH, 3);                                 // a's, from inside b
        b.close();
        a.close();
        Trace c = Tempo.trace(INDEX);                    // after a, at its depth
        span(LOAD, 4);
        c.close();
        cut.close();
        req.close();
        assertEquals(Lane.FRAME, a.row);
        assertEquals("2/3 1/3 1/3", a.total(LOAD).count() + "/" + a.total(LOAD).sum() + " " + a.total(MATCH).count() + "/"
                + a.total(MATCH).sum() + " " + a.total(INDEX).count() + "/" + a.total(INDEX).sum());
        assertEquals("1/2 0/0 1/2", b.total(LOAD).count() + "/" + b.total(LOAD).sum() + " " + b.total(MATCH).count() + "/"
                + b.total(MATCH).sum() + " " + b.total(SHARD).count() + "/" + b.total(SHARD).sum());
        assertEquals("1/4 0/0 1/4", c.total(LOAD).count() + "/" + c.total(LOAD).sum() + " " + c.total(MATCH).count() + "/"
                + c.total(MATCH).sum() + " " + c.total(INDEX).count() + "/" + c.total(INDEX).sum());
        assertEquals("count=3 sum=7 mean=2 min=1 max=4 waitSum=0 waitMax=0", req.total(LOAD).toString());
        for (Trace x : new Trace[] {req, a, b, c}) {
            for (Name n : new Name[] {LOAD, MATCH, INDEX, SHARD}) assertEquals(x.total(n).toString(), x.snapshot().total(n).toString());
        }
        req.release();
    }

    /**
     * Past the room a lane has for events for the totals (fewer events of any kind than four per row and
     * 4,096 besides), what only the totals read goes to the lane-less totals: they stay exact, and the lane's events stop growing.
     */
    @Test
    void pastTheEventsALaneKeepsForTheTotalsTheyStayExact() {
        int n = 10_000;
        Trace req = Tempo.trace(SEARCH, opts().limit(0));
        for (int i = 0; i < n; i++) span(LOAD, 1);
        Trace in = Tempo.trace(RERANK);
        for (int i = 0; i < n; i++) span(LOAD, 2);
        in.close();
        assertTrue(req.lane.eventCount <= 4 * req.lane.rowCount + Lane.ROOM, req.lane.eventCount + " events");
        req.close();
        assertEquals("count=20000 sum=30000 mean=1 min=1 max=2 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals("count=10000 sum=20000 mean=2 min=2 max=2 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals(req.total(LOAD).toString(), req.snapshot().total(LOAD).toString());
        assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString());
        req.release();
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
        for (int i = 0; i < rows; i++) span(LOAD, 1);
        Trace in = Tempo.trace(RERANK);
        for (int i = 0; i < adds; i++) in.add(MATCH, 1);
        assertTrue(req.lane.eventCount <= 4 * req.lane.rowCount + Lane.ROOM, req.lane.eventCount + " events");
        Tempo.runnable(DECODE, () -> span(LOAD, 2)).run();
        in.close();
        req.close();
        assertEquals(0, req.dropped());
        assertEquals(1, req.total(DECODE).count());
        assertEquals(1, in.total(DECODE).count());
        assertEquals(adds, in.total(MATCH).count());
        assertEquals(adds, req.total(MATCH).count());
        assertEquals(rows + 1, req.total(LOAD).count());
        assertEquals(1, in.total(LOAD).count());
        int[] drawn = {0};
        req.forEachSpan(v -> {
            if (v.name() == DECODE) drawn[0]++;
        });
        assertTrue(drawn[0] > 0, "the task is drawn");
        req.release();
    }

    /**
     * An add to an outer nested Trace Block from a task of an inner one on another thread counts in the
     * outer one and the request, not in the inner one: that lane never entered the outer one, so the add
     * goes to its lane-less totals.
     */
    @Test
    void anAddToAnOuterBlockFromATaskOfAnInnerOneOnAnotherThreadCountsInTheOuterOnly() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Trace outer = Tempo.trace(INDEX);
        Trace inner = Tempo.trace(SHARD);
        RunnableTask task = Tempo.runnable(MATCH, () -> {
            outer.add(LOAD, 1);
            inner.add(LOAD, 2);
        });
        inner.close();
        outer.close();
        assertNull(onThread("worker-1", task::run));
        req.close();
        assertEquals("2/3", outer.total(LOAD).count() + "/" + outer.total(LOAD).sum());
        assertEquals("1/2", inner.total(LOAD).count() + "/" + inner.total(LOAD).sum());
        assertEquals("2/3", req.total(LOAD).count() + "/" + req.total(LOAD).sum());
        for (Trace b : new Trace[] {req, outer, inner}) assertEquals(b.total(LOAD).toString(), b.snapshot().total(LOAD).toString());
        req.release();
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
     * A request that calls a nested Trace Block hundreds of times, each with a task, allocates per call its
     * Trace and the task only. Each loop runs once before it is measured: a depth's handle is made with the
     * first span there.
     */
    @Test
    void manyBlockCallsWithATaskAllocateTheirTraceAndTaskOnly() {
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
            req.release();
            if (round >= 3 && both == tasks + blocks && blocks % n == 0 && tasks % n == 0) return;
            if (round == 9) assertEquals(tasks + blocks, both, "bytes of " + n + " nested Trace Block calls with a task each");
        }
    }

    /** Add counts in its nested Trace Block and the scopes enclosing it, from inside it, its task and after it. */
    @Test
    void addCountsInTheBlockFromInsideItsTasksAndAfter() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Trace outer = Tempo.trace(INDEX);
        Trace in = Tempo.trace(RERANK);
        in.add(LOAD, 1);                               // in the nested Trace Block: its lane's entry
        Tempo.current().add(LOAD, 2);
        RunnableTask task = Tempo.runnable(MATCH, () -> Tempo.current().add(LOAD, 4));
        in.close();
        outer.close();
        in.add(LOAD, 8);                               // after the nested Trace Block closed: lane-less
        assertNull(onThread("worker-1", task::run));  // in the nested Trace Block's task, on its worker's lane
        assertNull(onThread("worker-2", () -> in.add(LOAD, 16))); // a thread outside the trace
        req.add(LOAD, 32);
        req.close();
        assertEquals("count=5 sum=31 mean=6 min=1 max=16 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=5 sum=31 mean=6 min=1 max=16 waitSum=0 waitMax=0", outer.total(LOAD).toString());
        assertEquals("count=6 sum=63 mean=10 min=1 max=32 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString());
        assertEquals(req.total(LOAD).toString(), req.snapshot().total(LOAD).toString());
        req.release();
    }

    /** Add in a nested Trace Block allocates nothing past its Trace, also in a nested Trace Block called hundreds of times. */
    @Test
    void addInABlockAllocatesNothing() {
        int n = 400;
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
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
            req.release();
            if (round >= 3 && adds == blocks && blocks % n == 0) return;
            if (round == 9) assertEquals(blocks, adds, "bytes of " + n + " nested Trace Block calls with an add each");
        }
    }

    /**
     * Spans and phases cut off past the limit in a nested Trace Block allocate nothing past its Trace,
     * also in a nested Trace Block called hundreds of times: their totals go to the lane, not the Trace. A
     * span drawn there first makes its depth's handle, before the measurement.
     */
    @Test
    void spansCutOffInANestedTraceBlockAllocateNothing() {
        int n = 200;
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().limit(2 * n + 2)); // a row for each nested Trace Block, none in them
            try (Trace in = Tempo.trace(RERANK)) {
                Tempo.span(LOAD).close();
            }
            long blocks = allocatedBy(() -> {
                for (int i = 0; i < n; i++) Tempo.trace(RERANK).close();
            });
            long cut = allocatedBy(() -> {
                for (int i = 0; i < n; i++) {
                    Trace in = Tempo.trace(RERANK);
                    try (Span s = Tempo.span(LOAD)) {
                        s.phase(DECODE);
                    }
                    in.close();
                }
            });
            req.close();
            assertEquals(n + 1, req.total(LOAD).count());
            assertEquals(2 * n, req.cutOff()); // each load and its phase
            req.release();
            if (round >= 3 && cut == blocks && blocks % n == 0) return;
            if (round == 9) assertEquals(blocks, cut, "bytes of " + n + " nested Trace Block calls with a span cut off each");
        }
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
        Trace in = Tempo.trace(RERANK, new Options().clock(() -> 0).lanes(64));
        clock.add(5);
        in.close();
        Task t = Tempo.task(MATCH);
        assertNull(onThread("worker-1", () -> assertSame(NOOP, t.tryBegin()))); // the request's one lane: none left
        req.close();
        assertEquals(lines(
                "search 0+5",
                "  rerank 0+5"), tree(req));
        assertEquals(1, req.cutOff());
        assertEquals(0, req.dropped());
        req.release();
    }
}
