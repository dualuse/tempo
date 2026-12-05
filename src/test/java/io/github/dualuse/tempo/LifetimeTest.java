package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.RunnableTask;
import io.github.dualuse.tempo.Tempo.Task;
import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Snapshot;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.onThread;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/** Release, snapshots, the chunk pool, stragglers and the lane state under concurrency. */
class LifetimeTest {

    static final Name SEARCH = TempoTest.SEARCH, DECODE = TempoTest.DECODE, LOAD = TempoTest.LOAD,
            MATCH = TempoTest.MATCH, BYTES = TempoTest.BYTES, SCORE = TempoTest.SCORE, STAMP = Tempo.name("stamp");

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts() {
        return new Options().clock(clock);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    // ---- release and snapshots ---------------------------------------------------------------------

    @Test
    void aSnapshotStaysCompleteAfterReleaseAndTheReuseOfItsChunks() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts().limit(2));
        Kept tKept = Kept.of(t);
        Span s = t.set(BYTES, 7);
        s.phase(DECODE);
        s.span(LOAD).close();
        clock.add(2);
        s.span(LOAD).close(); // cut off
        s.done();
        Task h = Tempo.task(MATCH).set(SCORE, 3);
        clock.add(1);
        assertNull(onThread("worker-1", () -> {
            try (Span w = h.tryBegin()) {
                w.set(BYTES, 9);
                clock.add(4);
            }
        }));
        Span open = Tempo.trace(LOAD); // a nested Trace Block past the limit: cut off, its time in the totals
        Snapshot early = t.snapshot(); // the open root is clamped to this instant
        clock.add(5);
        open.close();
        t.close();
        Snapshot snap = tKept.snapshot();
        String expected = lines(
                "search 0+12 bytes=7",
                "  decode 0+2 phase",
                "  load 0+0"); // the second load, the match task and the nested Trace Block past the limit: cut off
        assertEquals(expected, tree(snap));
        assertEquals(lines(
                "search 0+7 open bytes=7",
                "  decode 0+2 phase",
                "  load 0+0"), tree(early));
        assertEquals("", tree(t)); // the closed trace's handle reads empty
        assertEquals("", tree(t.snapshot()));
        assertEquals(0, t.total(LOAD).count());
        assertEquals(0, t.elapsedNanos());

        Trace other = Tempo.trace(MATCH, opts()); // takes the released chunks and overwrites them
        for (int i = 0; i < 3_000; i++) other.span(DECODE).set(SCORE, -1).close();
        other.close();
        assertEquals(expected, tree(snap));
        assertEquals(12, snap.elapsedNanos());
        assertEquals("count=3 sum=5 mean=1 min=0 max=5 waitSum=0 waitMax=0", snap.total(LOAD).toString());
        assertEquals(3, snap.dropped()); // the load, the match and the nested Trace Block cut off
        assertEquals(3, snap.cutOff());
    }

    @Test
    void releaseReturnsEveryChunkAndKeepsOnlyLaneShells() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
        for (int i = 0; i < 2_000; i++) t.span(LOAD).set(BYTES, i).close();
        Task h = Tempo.task(MATCH);
        assertNull(onThread("worker-1", () -> {
            try (Span w = h.tryBegin()) {
                for (int i = 0; i < 1_000; i++) w.span(LOAD).set(BYTES, i).close();
            }
        }));
        Retained before = Retained.of(t);
        assertEquals(12, before.count(Tempo.Rows.class));
        t.close();
        Retained after = Retained.of(t);
        for (Tempo.Lane l : t.ctx().lanesById()) assertTrue(l.retired());
        assertEquals(0, after.count(Tempo.Rows.class), after.toString());
        assertEquals(0, after.count(Tempo.Events.class), after.toString()); // what it still reaches is pooled, without chunks
        assertTrue(before.bytes > 100 * 1024, "before release: " + before);
    }

    /**
     * Pool threads serve 1,000 traces; afterwards no idle thread holds a chunk through its slot, only its pooled
     * lanes with their handles, records and directories, and the contexts they reference, pooled too.
     */
    @Test
    void anIdlePoolThreadRetainsNoChunk() throws Exception {
        int threads = 4;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            for (int k = 0; k < 1_000; k++) {
                Trace t = Tempo.trace(SEARCH, new Options());
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    fs.add(pool.submit(Tempo.runnable(MATCH, () -> {
                        for (int j = 0; j < 4; j++) Tempo.current().span(LOAD).set(BYTES, j).close();
                    })));
                }
                for (Future<?> f : fs) f.get();
                t.close();
            }
            CyclicBarrier all = new CyclicBarrier(threads);
            List<Future<Retained>> slots = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                slots.add(pool.submit(() -> {
                    all.await(); // one per thread
                    return Retained.of(Tempo.SLOT.get());
                }));
            }
            for (Future<Retained> f : slots) {
                Retained r = f.get();
                assertEquals(0, r.count(Tempo.Rows.class) + r.count(Tempo.Events.class), r.toString()); // no chunk: all back in the pools
            }
        } finally {
            pool.shutdown();
        }
    }

    /** A consumer of the test's own class, so that a walk of what a thread keeps finds it by name. */
    static final class Report implements java.util.function.Consumer<Trace> {
        final byte[] response = new byte[1 << 16]; // what a per-call consumer captures
        int runs;

        @Override public void accept(Trace t) { runs += t.toHeader().isEmpty() ? 0 : 1; }
    }

    /**
     * A per-call onClose (a lambda holding the response) is dropped as it runs: the thread's pooled context
     * and lanes keep no consumer of the trace and the nested Trace Blocks they served last.
     */
    @Test
    void anIdleThreadKeepsNoOnCloseConsumer() throws Exception {
        assertNull(onThread("request", () -> {
            Report root = new Report(), nested = new Report(), task = new Report();
            ExecutorService pool = TempoTest.worker("worker-1");
            try (Trace t = Tempo.trace(SEARCH, opts().onClose(root))) {
                try (Trace n = Tempo.trace(DECODE, new Options().onClose(nested))) {
                    n.span(LOAD).close();
                }
                pool.submit(Tempo.runnable(MATCH, () -> Tempo.trace(DECODE, new Options().onClose(task)).close())).get();
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            assertEquals(1, root.runs);
            assertEquals(1, nested.runs);
            assertEquals(1, task.runs);
            assertNull(Retained.of(Tempo.SLOT.get()).instances.get("Report"));
            try {
                assertNull(pool.submit(() -> Retained.of(Tempo.SLOT.get()).instances.get("Report")).get());
            } catch (Exception e) {
                throw new AssertionError(e);
            } finally {
                pool.shutdown();
            }
        }));
    }

    // ---- the chunk pool ------------------------------------------------------------------------------

    @Test
    void thePoolHandsEachChunkToOneHolderAtATime() throws Exception {
        for (int capacity : new int[] {64, 4}) {
            AtomicInteger fresh = new AtomicInteger();
            Tempo.Pool<Object> pool = new Tempo.Pool<>(capacity, () -> {
                fresh.incrementAndGet();
                return new Object();
            });
            Set<Object> held = ConcurrentHashMap.newKeySet();
            int threads = 8, rounds = 100_000;
            AtomicReference<Throwable> failed = new AtomicReference<>();
            CountDownLatch go = new CountDownLatch(1);
            List<Thread> ts = new ArrayList<>();
            for (int k = 0; k < threads; k++) {
                Thread t = new Thread(() -> {
                    Object[] mine = new Object[3];
                    try {
                        go.await();
                        for (int i = 0; i < rounds; i++) {
                            int n = 1 + ThreadLocalRandom.current().nextInt(3);
                            for (int j = 0; j < n; j++) {
                                mine[j] = pool.take();
                                if (!held.add(mine[j])) throw new AssertionError("a chunk handed out twice");
                            }
                            for (int j = 0; j < n; j++) {
                                held.remove(mine[j]);
                                pool.give(mine[j]);
                            }
                        }
                    } catch (Throwable e) {
                        failed.compareAndSet(null, e);
                    }
                });
                ts.add(t);
                t.start();
            }
            go.countDown();
            for (Thread t : ts) t.join();
            if (failed.get() != null) throw new AssertionError(failed.get());
            assertTrue(pool.size() <= capacity);
            if (capacity == 64) { // never full: every chunk made came back
                assertTrue(fresh.get() <= threads * 4, "made " + fresh.get());
                assertEquals(fresh.get(), pool.size());
            }
        }
    }

    // ---- concurrency -------------------------------------------------------------------------------

    /**
     * Requests hand tasks to a pool and release their trace while most tasks still run; stragglers keep
     * writing, and handoffs of released traces begin on threads that have served newer traces since. A
     * renderer reads the traces throughout. Every trace stamps all it writes, and no read ever finds
     * another trace's stamp, also in snapshots kept after their chunks went to newer traces.
     */
    @Test
    void stragglersNeverWriteIntoAnotherTrace() throws Exception {
        int traces = 300, tasks = 12, spans = 20;
        ExecutorService pool = Executors.newFixedThreadPool(4);
        AtomicReferenceArray<Trace> recent = new AtomicReferenceArray<>(4);
        AtomicReference<Throwable> failed = new AtomicReference<>();
        AtomicBoolean stop = new AtomicBoolean();
        Thread renderer = new Thread(() -> {
            try {
                while (!stop.get()) {
                    for (int i = 0; i < recent.length(); i++) {
                        Trace t = recent.get(i);
                        if (t == null) continue;
                        oneStamp(t.snapshot());
                        t.total(LOAD);
                        t.elapsedNanos();
                    }
                }
            } catch (Throwable e) {
                failed.compareAndSet(null, e);
            }
        }, "renderer");
        renderer.start();
        List<Snapshot> kept = new ArrayList<>();
        List<Integer> records = new ArrayList<>();
        List<Future<?>> all = new ArrayList<>();
        RunnableTask previous = null;
        try {
            for (int k = 0; k < traces && failed.get() == null; k++) {
                long stamp = k;
                Trace t = Tempo.trace(SEARCH, new Options().limit(64));
                Kept tKept = Kept.of(t);
                t.set(STAMP, stamp);
                recent.set(k % recent.length(), t);
                List<Future<?>> fs = new ArrayList<>();
                for (int i = 0; i < tasks; i++) {
                    Task h = Tempo.task(MATCH).set(STAMP, stamp);
                    fs.add(pool.submit(() -> {
                        Span w = h.tryBegin();
                        w.set(STAMP, stamp);
                        for (int j = 0; j < spans; j++) w.span(LOAD).set(STAMP, stamp).close();
                        w.close();
                        w.set(STAMP, stamp); // a late annotation of a task that may be released by now
                    }));
                }
                RunnableTask late = Tempo.runnable(MATCH, () -> {
                    if (Tempo.current() != NOOP) throw new AssertionError("a task began after release");
                    Tempo.current().span(LOAD).set(STAMP, -1).close();
                });
                fs.get(0).get(); // the rest straggle past the release
                t.close();
                Snapshot snap = tKept.snapshot();
                assertEquals(stamp, oneStamp(snap));
                kept.add(snap);
                records.add(count(snap));
                all.addAll(fs);
                RunnableTask old = previous; // released before this trace's tasks ran on the pool
                if (old != null) {
                    all.add(pool.submit(old));
                    all.add(old);
                }
                previous = late;
            }
            for (Future<?> f : all) f.get();
        } finally {
            stop.set(true);
            renderer.join();
            pool.shutdown();
        }
        if (failed.get() != null) throw new AssertionError(failed.get());
        assertEquals(traces, kept.size());
        for (int k = 0; k < kept.size(); k++) {
            assertEquals(k, oneStamp(kept.get(k)));
            assertEquals(records.get(k), count(kept.get(k)));
        }
    }

    /** The one stamp found in a snapshot, or -1 if it has none (released); fails on a second stamp. */
    static long oneStamp(Snapshot s) {
        long[] stamp = {-1};
        s.forEachSpan(v -> {
            for (int i = 0; i < v.attributes(); i++) {
                if (v.attributeKey(i) != STAMP) continue;
                long x = v.longAttribute(i);
                if (stamp[0] < 0) stamp[0] = x;
                else if (x != stamp[0]) throw new AssertionError("stamp " + x + " in trace " + stamp[0]);
            }
        });
        return stamp[0];
    }

    static int count(Snapshot s) {
        int[] n = {0};
        s.forEachSpan(v -> n[0]++);
        return n[0];
    }

    /**
     * The commit protocol: a writer runs tasks on its lane while a reader copies the lane over and over.
     * A copy that found the lane in the same idle state before and after is complete: no open row, and
     * each child carries the flag and attribute set before its close. Hand-rolled; the jcstress tests in
     * {@code src/jcstress} check the same orderings exhaustively.
     */
    @Test
    void aLaneFoundIdleWasCopiedComplete() throws Exception {
        for (int round = 0; round < 4; round++) {
            Trace t = Tempo.trace(SEARCH);
            Kept tKept = Kept.of(t);
            int n = 3_000;
            Task[] hs = new Task[n];
            for (int i = 0; i < n; i++) hs[i] = Tempo.task(MATCH);
            Task first = Tempo.task(DECODE);
            AtomicReference<Tempo.Lane> lane = new AtomicReference<>();
            AtomicBoolean done = new AtomicBoolean();
            AtomicReference<Throwable> failed = new AtomicReference<>();
            Thread writer = new Thread(() -> {
                first.tryBegin().close(); // registers the lane
                lane.set(t.ctx().lanesById()[1]);
                for (Task h : hs) {
                    Span w = h.tryBegin();
                    Span x = w.span(LOAD);
                    x.fail();
                    x.set(BYTES, 1);
                    x.close();
                    Task late = Tempo.task(DECODE); // its record at the submit is on this lane
                    w.close();
                    late.set(SCORE, 2); // late: an active period of its own
                }
                done.set(true);
            }, "writer");
            Thread reader = new Thread(() -> {
                try {
                    int complete = 0;
                    while (!done.get() || complete == 0) {
                        Tempo.Lane l = lane.get();
                        if (l == null) continue;
                        Tempo.Shape s = Tempo.Shape.of(l);
                        if (s == null || s.live) continue;
                        complete++;
                        for (int r = 0; r < s.rows; r++) {
                            assertNotEquals(Tempo.Lane.OPEN, s.dur[r], "open row in an idle copy");
                            if (s.name[r] != LOAD.id) continue;
                            assertNotEquals(0, s.flags[r] & Tempo.FAILED, "flag missing in an idle copy");
                            assertEquals(1, s.from[r + 1] - s.from[r], "attribute missing in an idle copy");
                        }
                    }
                } catch (Throwable e) {
                    failed.compareAndSet(null, e);
                }
            }, "reader");
            writer.start();
            reader.start();
            writer.join();
            reader.join();
            t.close();
            if (failed.get() != null) throw new AssertionError(failed.get());
            assertEquals(0, tKept.misuses() + tKept.dropped());
        }
    }

    /**
     * The reader's side of the commit protocol, step by step: the owner writes between the reader's two
     * reads of the state, once starting a task and once running a whole task (IDLE again, a new epoch).
     * Either way the copy is marked live; only a copy with no write in between is complete.
     */
    @Test
    void aCopyWithAWriteBetweenItsStateReadsIsLive() throws Exception {
        ExecutorService pool = TempoTest.worker("worker-1");
        try {
            Trace t = Tempo.trace(SEARCH, opts());
            Task a = Tempo.task(MATCH), b = Tempo.task(MATCH), c = Tempo.task(MATCH);
            pool.submit(() -> a.tryBegin().close()).get();
            Tempo.Lane l = t.ctx().lanesById()[1];

            int idle = l.state();
            assertFalse(Tempo.Shape.of(l, idle).live); // nothing written since
            Span open = pool.submit(b::begin).get();   // the next task starts: an open row
            Tempo.Shape s = Tempo.Shape.of(l, idle);
            assertTrue(s.live);
            assertEquals(Tempo.Lane.OPEN, s.dur[s.rows - 1]);
            pool.submit(open::close).get();

            idle = l.state();
            pool.submit(() -> c.tryBegin().close()).get(); // a whole task: IDLE before and after, a new epoch
            assertEquals(idle & Tempo.Lane.KIND, l.state() & Tempo.Lane.KIND);
            assertTrue(Tempo.Shape.of(l, idle).live);
            assertFalse(Tempo.Shape.of(l).live);
            t.close();
            assertNull(Tempo.Shape.of(l));
        } finally {
            pool.shutdown();
        }
    }

    /**
     * release() races the start of a task, thousands of times: whichever side wins the lane state, every
     * lane ends retired with its chunks returned, and the task records either completely or not at all.
     */
    @Test
    void releaseRacingATaskStartRetiresEveryLane() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        int begun = 0, refused = 0;
        try {
            for (int i = 0; i < 5_000; i++) {
                Trace t = Tempo.trace(SEARCH);
                Task h = Tempo.task(MATCH);
                t.close();
                AtomicBoolean go = new AtomicBoolean();
                Future<Boolean> task = pool.submit(() -> {
                    while (!go.get()) Thread.onSpinWait();
                    Span s = h.tryBegin();
                    s.span(LOAD).set(BYTES, 1).close();
                    s.close();
                    s.set(BYTES, 2);
                    return s != NOOP;
                });
                go.set(true);
                if (task.get()) begun++;
                else refused++;
                for (Tempo.Lane l : t.ctx().lanesById()) {
                    assertTrue(l.retired(), "lane " + l.id + " of trace " + i);
                    assertNull(l.rows[0]);
                }
            }
        } finally {
            pool.shutdown();
        }
        assertEquals(5_000, begun + refused);
    }
}
