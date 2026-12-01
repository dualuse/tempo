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
 * A trace started inside another one: a self-contained block, which joins the outer trace as a subtree and
 * works for itself as if it were top-level, with its own totals, budget, strictness, CPU
 * setting and output.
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

    // ---- totals: the block's subtree, computed on read ------------------------------------------------

    @Test
    void aBlockCountsItsOwnSubtreeAndTheRequestCountsEverything() {
        Trace req = Tempo.trace(SEARCH, opts().budget(2));
        span(LOAD, 100);                 // the request's, before the block
        Trace in = Tempo.trace(RERANK);
        span(LOAD, 30);
        span(LOAD, 5);                   // past the budget: folded, an entry of the block
        in.add(LOAD, 2);                 // measured elsewhere, under the block
        in.close();
        span(LOAD, 7);                   // the request's, after the block
        req.add(LOAD, 1);
        req.close();
        assertEquals("count=3 sum=37 mean=12 min=2 max=30 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=6 sum=145 mean=24 min=1 max=100 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString()); // a snapshot reads the same
        assertEquals(req.total(LOAD).toString(), req.snapshot().total(LOAD).toString());
        assertEquals(1, in.total(RERANK).count()); // the block's own root is in its subtree
        assertEquals(0, in.total(SEARCH).count());
        assertEquals(0, req.misuses());
        req.release();
        assertEquals(0, in.total(LOAD).count());
    }

    @Test
    void sequentialBlocksEachCountTheirOwn() {
        Trace req = Tempo.trace(SEARCH, opts().budget(16));
        List<String> totals = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            Trace in = Tempo.trace(RERANK);
            in.phase(DECODE).label("Decode");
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
        Trace req = Tempo.trace(SEARCH, opts().budget(0));
        span(MATCH, 10);
        Trace in = Tempo.trace(RERANK);
        span(MATCH, 3);
        try (Span s = Tempo.span(MATCH)) {    // a phase of a cut-off span counts in its scope too
            s.phase(DECODE);
            clock.add(4);
        }
        in.close();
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
     * A block's total reads the block, not the request: on its lane only from its open to its end, so the
     * same block reads the same whether the request recorded a hundred spans before it or ten thousand.
     */
    @Test
    void aBlocksTotalReadsTheBlockNotTheRequest() {
        Trace req = Tempo.trace(SEARCH, opts().budget(Integer.MAX_VALUE)); // every span a row
        Trace[] blocks = new Trace[2];
        long[] bytes = new long[2];
        for (int k = 0; k < 2; k++) {
            for (int i = 0; i < (k == 0 ? 100 : 10_000); i++) span(MATCH, 1);
            Trace in = blocks[k] = Tempo.trace(RERANK);
            in.add(LOAD, 2);                           // an entry of the block
            for (int i = 0; i < 3; i++) span(LOAD, 1);
            in.close();
            in.total(LOAD);
            bytes[k] = allocatedBy(() -> in.total(LOAD));
        }
        req.close();
        assertEquals(bytes[0], bytes[1], "bytes of a block's total read after 100 and after 10,000 spans");
        for (Trace in : blocks) {
            assertEquals("count=4 sum=5 mean=1 min=1 max=2 waitSum=0 waitMax=0", in.total(LOAD).toString());
            assertEquals(in.total(LOAD).toString(), in.snapshot().total(LOAD).toString());
        }
        req.release();
    }

    /**
     * The totals of every block, read in place from the block's own lanes, match its snapshot, which
     * decides its subtree over every lane: blocks nested at random, with tasks drawn and folded,
     * run on other threads, inline in other blocks, after their block ended and from inside other tasks,
     * cancelled, and blocks opened in them.
     */
    @Test
    void aBlocksTotalsReadInPlaceMatchItsSnapshot() throws Exception {
        java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(3);
        try {
            for (int seed = 0; seed < 24; seed++) {
                java.util.Random random = new java.util.Random(seed);
                Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(seed % 3 == 0 ? 0 : 6 + seed));
                List<Trace> blocks = Collections.synchronizedList(new ArrayList<>());
                List<RunnableTask> later = new ArrayList<>();
                List<java.util.concurrent.Future<?>> running = new ArrayList<>();
                java.util.ArrayDeque<Trace> open = new java.util.ArrayDeque<>();
                for (int op = 0; op < 120; op++) {
                    switch (random.nextInt(9)) {
                        case 0: case 1:
                            if (open.size() < 3) {
                                Trace in = Tempo.trace(open.size() % 2 == 0 ? RERANK : INDEX, random.nextBoolean() ? null : new Options().budget(3));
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

    // ---- blocks and tasks on other threads -----------------------------------------------------------

    /** A task submitted in a block carries it to the thread where it runs, also after the block closed. */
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
     * submitted in a block that closed and run inline in a sibling block counts in the first only, drawn
     * or folded, and its spans are drawn where it was submitted.
     */
    @Test
    void aTaskSubmittedInOneBlockAndRunInAnotherBelongsToTheFirst() {
        String[] trees = {
                lines("search 0+5",            // drawn: at its record in the first block
                        "  index 0+0",
                        "    match 0+3 handoff~2",
                        "      load 2+3",
                        "  shard 0+5"),
                lines("search 0+5",            // folded, and its span past the budget cut off
                        "  index 0+0",
                        "    match 0+3 agg*1 min=3 max=3 maxAt=0 extent=5 handoff~2/2",
                        "  shard 0+5")};
        for (int kind = 0; kind < 2; kind++) {
            Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(kind == 1 ? 0 : 512));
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

    /** A task of the request run inline inside a block is the request's, not the block's. */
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
    void aFoldedTaskInABlockCountsInTheBlock() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(0));
        Trace in = Tempo.trace(RERANK);
        RunnableTask r = Tempo.runnable(MATCH, () -> span(LOAD, 5));
        clock.add(20);
        RunnableTask cancelled = Tempo.runnable(MATCH, () -> fail("cancelled"));
        clock.add(3);
        assertTrue(cancelled.cancel());
        r.run();                                       // inline, folded
        in.close();
        req.close();
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=26 waitMax=23", in.total(MATCH).toString()); // the cancelled one waited 3
        assertEquals("count=1 sum=5 mean=5 min=5 max=5 waitSum=0 waitMax=0", in.total(LOAD).toString());
        req.release();
    }

    /**
     * A block opened in a folded task hangs from the span the task was submitted from: the block's report is
     * complete, and the request's tree leaves out the task between them, whose time counts in its summary row.
     */
    @Test
    void aBlockInAFoldedTaskHangsFromTheSpanThatSubmittedIt() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(0));
        AtomicReference<Trace> block = new AtomicReference<>();
        RunnableTask r = Tempo.runnable(MATCH, () -> {
            clock.add(1);
            Trace in = Tempo.trace(RERANK);
            in.phase(DECODE).label("Decode");
            span(LOAD, 3);
            in.done();
            in.close();
            block.set(in);
            clock.add(1);
        });
        RunnableTask folded = Tempo.runnable(MATCH, () -> clock.add(2));
        clock.add(10);
        assertNull(onThread("worker-1", r::run));
        assertNull(onThread("worker-1", folded::run));
        req.close();
        Trace in = block.get();
        assertEquals(lines(
                "rerank 0+3",
                "  decode 0+3 phase 'Decode'"), tree(in)); // load is past the budget, as everything here: cut off
        assertEquals("Decode", in.toRuntime(-1).replaceAll(".*\\((.*)\\)", "$1"));
        assertEquals(lines(
                "search 0+17",
                "  match 0+7 agg*2 min=2 max=5 maxAt=0 extent=17 handoff~25/15 @_", // two threads named worker-1
                "  rerank 11+3 @worker-1",
                "    decode 11+3 phase 'Decode' @worker-1"), tree(req));
        assertEquals("count=2 sum=7 mean=3 min=2 max=5 waitSum=25 waitMax=15", req.total(MATCH).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", in.total(LOAD).toString());
        assertEquals("count=1 sum=3 mean=3 min=3 max=3 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(0, req.misuses() + req.dropped());
        req.release();
    }

    /**
     * A folded task begun as its trace is released may read its submitter's TASKS table after the retired
     * lane gave it to its thread's next lane, of another trace (emulated by pointing the submitter at that
     * table): the task never takes that trace's scope, so it neither counts nor throws there.
     */
    @Test
    void aLateFoldedTaskNeverTakesTheScopeOfAnotherTrace() throws Exception {
        Context first = new Context(opts().budget(0).cpu(false));
        Lane sub = first.register(new Lane(first, new ThreadSlot()));
        sub.openRoot(SEARCH, 0, -1);
        Trace block = new Trace(sub, first, sub.depth, sub.scope, new Options());
        sub.nest(block, RERANK, 0);
        Task late = new Task(sub, MATCH, null, 0);     // folded: TASKS entry 0, in the block
        assertSame(block, late.scope());

        Context second = new Context(opts().budget(0).cpu(false));
        Lane next = second.register(new Lane(second, new ThreadSlot()));
        next.openRoot(SEARCH, 0, -1);
        Trace strict = new Trace(next, second, next.depth, next.scope, new Options().strict(true));
        next.nest(strict, RERANK, 0);
        new Task(next, MATCH, null, 0);                // TASKS entry 0 of the second trace, in its strict block
        java.lang.reflect.Field aggs = Lane.class.getDeclaredField("aggs");
        aggs.setAccessible(true);
        aggs.set(sub, aggs.get(next));                 // the recycled table, as a late reader holds it

        assertSame(first.root, late.scope());
        Lane worker = first.register(new Lane(first, new ThreadSlot()));
        Span s = worker.task(late, true, 5);
        assertNotSame(NOOP, s);
        worker.openSpan((Name) null, 0).close();       // misuse: in the first trace, lenient; never the strict block's
        s.close();
        assertEquals(1, first.misuses.get());
        assertEquals(0, second.misuses.get());
    }

    /** Every block opened in a folded task hangs from the span the task was submitted from, however many. */
    @Test
    void everyBlockInAFoldedTaskHangsFromTheSpanThatSubmittedIt() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(0));
        List<Trace> blocks = Collections.synchronizedList(new ArrayList<>());
        List<RunnableTask> tasks = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            tasks.add(Tempo.runnable(MATCH, () -> {
                Trace in = Tempo.trace(RERANK);
                span(LOAD, 1);
                in.close();
                blocks.add(in);
            }));
        }
        clock.add(5);
        assertNull(onThread("worker-1", () -> tasks.forEach(RunnableTask::run)));
        req.close();
        for (Trace in : blocks) assertEquals(lines("rerank 0+1"), tree(in)); // its load cut off
        String t = tree(req);
        assertEquals(10, t.lines().filter(l -> l.startsWith("  rerank ")).count(), t);
        assertTrue(t.contains("  match 0+10 agg*10 min=1 max=1 maxAt="), t); // every task stays folded
        assertEquals("count=10 sum=10 mean=1 min=1 max=1 waitSum=0 waitMax=0", req.total(LOAD).toString());
        assertEquals(10, req.total(MATCH).count());
        assertEquals(req.total(MATCH).toString(), req.snapshot().total(MATCH).toString());
        assertEquals(0, req.misuses() + req.dropped());
        req.release();
    }

    /** A block opened in a folded task on a lane at its row cap records nothing, as a block at the cap anywhere. */
    @Test
    void aBlockInAFoldedTaskAtTheRowCapRecordsNothing() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false).budget(1));
        RunnableTask drawn = Tempo.runnable(MATCH, () -> {
            Span w = Tempo.current();
            for (int i = 1; i < Lane.MAX_ROWS; i++) w.phase(LOAD); // the task's row and these phases fill the lane
        });
        AtomicReference<Trace> block = new AtomicReference<>();
        RunnableTask folded = Tempo.runnable(MATCH, () -> {
            Trace in = Tempo.trace(RERANK);
            span(LOAD, 1);
            in.close();
            block.set(in);
        });
        assertNull(onThread("worker-1", () -> {
            drawn.run();
            folded.run();
        }));
        req.close();
        Trace in = block.get();
        assertFalse(in.recording());
        assertEquals("", in.toHeader());
        assertEquals(0, in.total(LOAD).count());
        assertEquals(Lane.MAX_ROWS, req.total(LOAD).count());  // the trace still counts the load, folded
        assertEquals(1, req.dropped());                         // the block's row
        req.release();
    }

    // ---- the block's options -------------------------------------------------------------------------

    /** The spans of a block count against its sub-budget, which comes out of the request's. */
    @Test
    void aBlockDrawsAtMostItsSubBudget() {
        Trace req = Tempo.trace(SEARCH, opts().budget(10));
        Trace in = Tempo.trace(RERANK, new Options().budget(2));
        for (int i = 0; i < 4; i++) span(LOAD, 1);
        in.close();
        assertEquals(8, req.ctx.unspent()); // the block's two came from the request's budget
        for (int i = 0; i < 3; i++) span(MATCH, 1);
        req.close();
        assertEquals(lines(
                "search 0+7",
                "  rerank 0+4",
                "    load 0+1",
                "    load 1+1",
                "  match 4+1",
                "  match 5+1",
                "  match 6+1"), tree(req));
        assertEquals(4, in.total(LOAD).count());
        assertEquals(2, req.cutOff());
        assertEquals(5, req.ctx.unspent());
        req.release();
    }

    @Test
    void aSubBudgetNeverTakesMoreThanTheRequestHasLeft() {
        Trace req = Tempo.trace(SEARCH, opts().budget(3));
        span(MATCH, 1);
        span(MATCH, 1);
        Trace in = Tempo.trace(RERANK); // no sub-budget: what the request has left, 1
        for (int i = 0; i < 3; i++) span(LOAD, 1);
        in.close();
        req.close();
        assertEquals(lines(
                "search 0+5",
                "  match 0+1",
                "  match 1+1",
                "  rerank 2+3",
                "    load 2+1"), tree(req));
        assertEquals(2, req.cutOff());
        assertEquals(0, req.ctx.unspent());
        req.release();
    }

    /** What a block's Options leave unset comes from the request; what they set applies. */
    @Test
    void aBlockInheritsWhatItsOptionsLeaveUnset() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu).cpu(true).budget(600).headerBytes(256));
        Trace in = Tempo.trace(RERANK, new Options());
        for (int i = 0; i < 550; i++) span(LOAD, 1); // no sub-budget: the request's 600, not a default 512
        in.close();
        assertEquals(0, req.cutOff());
        assertEquals(50, req.ctx.unspent());
        assertTrue(in.measuresCpu());
        assertTrue(in.toHeader().length() <= 256 && in.toHeader().contains("x="), in.toHeader());

        Trace own = Tempo.trace(INDEX, new Options().budget(42).headerBytes(3000).cpu(false));
        for (int i = 0; i < 4; i++) span(MATCH, 1);
        for (int i = 0; i < 40; i++) span(LOAD, 1);
        own.close();
        req.close();
        assertEquals(2, req.cutOff());
        assertEquals(2, own.cutOff());
        assertEquals(0, in.cutOff());
        assertEquals(8, req.ctx.unspent());
        assertFalse(own.measuresCpu());
        // its own limit: no ladder; the spans cut off in it count as dropped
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
        assertThrows(AssertionError.class, () -> kept.set(DECODE, 1)); // a strict block never pools its handles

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
        in.phase(LOAD).label("Load");
        clock.add(2_000_000);
        in.done();
        in.close();
        req.close();
        assertEquals(List.of("rerank: 0.002s = 0.002s (Load)"), out);
        req.release();
    }

    /** CPU time is off by default; a block takes the request's setting unless it sets its own. */
    @Test
    void aBlockTakesTheRequestsCpuSettingUnlessItSetsItsOwn() {
        TempoTest.Clock cpu = new TempoTest.Clock();
        Trace req = Tempo.trace(SEARCH, opts().cpuClock(cpu));   // off by default
        Trace on = Tempo.trace(RERANK, new Options().cpu(true)); // its own: on
        Trace inner = Tempo.trace(INDEX);                         // unset: the enclosing block's, on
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

    /** The same block, top-level and inside a request, reports the same for itself. */
    @Test
    void theSameBlockReportsTheSameTopLevelAndNested() {
        String top = block(null);
        Trace req = Tempo.trace(SEARCH, opts());
        span(LOAD, 50);
        String nested = block(req);
        req.close();
        assertEquals(top, nested);
        req.release();
    }

    private String block(Trace outer) {
        Trace in = Tempo.trace(INDEX, outer == null ? opts().budget(2) : new Options().budget(2));
        in.phase(DECODE).label("Decode");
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
            Trace req = Tempo.trace(SEARCH, opts().budget(Integer.MAX_VALUE));
            Trace first = Tempo.trace(RERANK); // the lane's first block sets up its scope arrays, once per lane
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
                    in.add(MATCH, 1);          // an entry in the block's scope
                }
            });
            in.close();
            req.close();
            req.release();
            warm = round >= 3 && nested > 0 && nested % n == 0 && nested / n <= 160 && spans == 0;
            if (round == 7) {
                assertTrue(nested > 0 && nested % n == 0 && nested / n <= 160, "a nested trace allocated " + nested + " B for " + n);
                assertEquals(0, spans, "bytes allocated by spans and adds in a block");
            }
        }
    }

    /**
     * A block called thousands of times in one request, each call with a task: the request's totals stay
     * exact. Past the budget each call's task folds into entries of the block's own until blocks fill their
     * share of the lane's aggregates; past it a call's task counts in the request's entries, unattributed,
     * and that block's total undercounts. The aggregate cap bounds it: 512 drawn calls, 1,536 that fill the
     * blocks' share with two entries each (the submit and the run), 512 in the rest.
     */
    @Test
    void manyBlockCallsKeepTheRequestsTotalsExact() {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Trace first = null, last = null;
        for (int i = 0; i < 2_560; i++) {
            Trace in = Tempo.trace(RERANK);
            Tempo.runnable(MATCH, () -> clock.add(1)).run();
            in.close();
            if (i == 0) first = in;
            last = in;
        }
        req.close();
        assertEquals("count=2560 sum=2560 mean=1 min=1 max=1 waitSum=0 waitMax=0", req.total(MATCH).toString());
        assertEquals(0, req.dropped());
        assertEquals(2_560 - 512 - Tempo.Aggs.SCOPED / 2, req.unattributed());
        assertEquals(1, first.total(MATCH).count());
        assertEquals(0, last.total(MATCH).count());
        req.release();
    }

    /** The entries of one name in many blocks do not share a probe chain: a find costs the same for each. */
    @Test
    void aBlocksEntriesSpreadOverTheIndex() {
        int n = 2_000;
        Trace req = Tempo.trace(SEARCH, opts());
        Trace[] blocks = new Trace[n];
        for (int i = 0; i < n; i++) {
            blocks[i] = Tempo.trace(RERANK);
            blocks[i].add(MATCH, 1);                   // an entry of the block's own
            blocks[i].close();
        }
        req.close();
        for (Trace b : blocks) assertEquals(1, b.total(MATCH).count());
        Tempo.Aggs a = req.lane.table();
        long probes = 0;
        for (Trace b : blocks) probes += a.probes(-1, 0, -1, MATCH.id, Tempo.Aggs.HIDDEN, b);
        assertTrue(probes <= 2L * n, probes + " probes to find " + n + " entries");
        req.release();
    }

    /**
     * A request that calls a block hundreds of times, each with a task, allocates per call the block's
     * Trace and the task only.
     */
    @Test
    void manyBlockCallsWithATaskAllocateTheirTraceAndTaskOnly() {
        int n = 400;
        Runnable nothing = () -> { };
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().budget(Integer.MAX_VALUE).cpu(false));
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
            if (round == 9) assertEquals(tasks + blocks, both, "bytes of " + n + " block calls with a task each");
        }
    }

    /** Add counts in its block and the scopes enclosing it, from inside the block, its task and after it. */
    @Test
    void addCountsInTheBlockFromInsideItsTasksAndAfter() throws Exception {
        Trace req = Tempo.trace(SEARCH, opts().cpu(false));
        Trace outer = Tempo.trace(INDEX);
        Trace in = Tempo.trace(RERANK);
        in.add(LOAD, 1);                               // in the block: its lane's entry
        Tempo.current().add(LOAD, 2);
        RunnableTask task = Tempo.runnable(MATCH, () -> Tempo.current().add(LOAD, 4));
        in.close();
        outer.close();
        in.add(LOAD, 8);                               // after the block closed: lane-less
        assertNull(onThread("worker-1", task::run));  // in the block's task, on its worker's lane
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

    /** Add in a block allocates nothing past the block's Trace, also in a block called hundreds of times. */
    @Test
    void addInABlockAllocatesNothing() {
        int n = 400;
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().budget(Integer.MAX_VALUE));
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
            if (round == 9) assertEquals(blocks, adds, "bytes of " + n + " block calls with an add each");
        }
    }

    /**
     * Spans and phases cut off past the budget in a nested Trace Block allocate nothing past its Trace,
     * also in a nested Trace Block called hundreds of times: their totals go to the lane, not the Trace.
     */
    @Test
    void spansCutOffInANestedTraceBlockAllocateNothing() {
        int n = 200; // two entries each: the lane keeps a table of 512 for its next trace
        for (int round = 0; round < 10; round++) {
            Trace req = Tempo.trace(SEARCH, opts().budget(0));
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
            assertEquals(n, req.total(LOAD).count());
            assertEquals(n, req.cutOff());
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
                base.budget(64), base.cpu(true), base.cpuClock(() -> 1), base.wallClock(() -> 1), base.headerBytes(1),
                base.clock(() -> 1), base.lanes(1), base.strict(true)};
        for (Options o : derived) assertNotSame(base, o);
        assertEquals(512, base.budget);
        assertFalse(base.cpu);
        assertNull(base.cpuClock);
        assertEquals(3000, base.headerBytes);
        assertSame(Tempo.SYSTEM_CLOCK, base.clock);
        assertEquals(256, base.lanes);
        assertFalse(base.strict);
        Options block = base.budget(64).strict(true), debug = block.cpu(true);
        assertEquals(64, debug.budget);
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
        assertEquals(1, req.dropped());
        req.release();
    }
}
