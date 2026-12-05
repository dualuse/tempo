package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Printer;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static org.junit.jupiter.api.Assertions.*;

/** A trace's close: {@code Options.onClose}, {@link Printer}, {@code Options.fresh()}, and the pools a close fills. */
class CloseTest {
    static final Name SEARCH = TempoTest.SEARCH, DECODE = TempoTest.DECODE, LOAD = TempoTest.LOAD, RERANK = TempoTest.RERANK,
            JOIN = TempoTest.JOIN;

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts() {
        return new Options().clock(clock);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    /** The consumer runs once as the root closes, with the root's handle, which still reads the whole trace. */
    @Test
    void onCloseRunsAsTheTraceClosesWhileItStillReads() {
        List<String> seen = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts().onClose(x -> seen.add(TempoTest.tree(x) + x.total(LOAD).count())));
        try (Span s = t.span(LOAD)) {
            clock.add(3);
        }
        clock.add(2);
        assertEquals(List.of(), seen);
        t.close();
        assertEquals(List.of(TempoTest.lines("search 0+5", "  load 0+3") + "1"), seen);
        t.close(); // again: nothing
        assertEquals(1, seen.size());
    }

    /** A nested Trace Block's own onClose runs at its close; one nested in it does not inherit it. */
    @Test
    void aNestedTraceBlocksOnCloseIsItsOwnAndNotInherited() {
        List<String> seen = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts().onClose(x -> seen.add("root")));
        Trace in = Tempo.trace(RERANK, new Options().onClose(x -> seen.add("rerank " + x.total(LOAD).count())));
        try (Trace inner = Tempo.trace(DECODE)) {   // no onClose of its own
            Here.span(LOAD).close();
        }
        assertEquals(List.of(), seen);
        in.close();
        assertEquals(List.of("rerank 1"), seen);
        t.close();
        assertEquals(List.of("rerank 1", "root"), seen);
        assertEquals(0, t.misuses());
    }

    /** A consumer that throws is misuse, after the close completed; strict mode rethrows it then. */
    @Test
    void aThrowingOnCloseIsMisuseAndTheTraceStillCloses() {
        Trace t = Tempo.trace(SEARCH, opts().onClose(x -> {
            throw new IllegalStateException("broken log");
        }));
        Kept k = Kept.of(t);
        t.close();
        assertSame(NOOP, Here.current());
        assertEquals(1, k.misuses());

        Trace s = Tempo.trace(SEARCH, opts().strict(true).onClose(x -> {
            throw new IllegalStateException("broken log");
        }));
        AssertionError e = assertThrows(AssertionError.class, s::close);
        assertTrue(e.getMessage().startsWith("Tempo misuse: a printer threw"), e.getMessage());
        assertSame(NOOP, Here.current());
    }

    /** The four forms, the name as the prefix, the digits, and DEFAULT on System.err. */
    @Test
    void aPrinterWritesTheTraceInItsForm() {
        List<String> out = new ArrayList<>();
        Printer p = Printer.DEFAULT.to(out::add);
        Trace t = Tempo.trace(SEARCH, opts().wallClock(() -> 1794567890123L).onClose(x -> {
            p.accept(x);
            p.digits(3).accept(x);
            p.form(Printer.Form.SERVER_TIMING).accept(x);
            p.form(Printer.Form.HEADER).accept(x);
            p.form(Printer.Form.LINK).accept(x);
            out.add(x.toHeader());
        }));
        t.phase(DECODE);
        clock.add(1_500_000);
        t.close();
        assertEquals("search: 0.0015s = 0.0015s (decode)", out.get(0));
        assertEquals("search: 0.002s = 0.002s (decode)", out.get(1));
        assertEquals("search: decode;dur=1.500, total;dur=1.500", out.get(2));
        assertEquals("search: " + out.get(5), out.get(3));
        assertTrue(out.get(4).startsWith("search: " + Tempo.Link.base() + "#t=z."), out.get(4));
        assertNotSame(p, p.digits(3));
        assertSame(Printer.Form.RUNTIME, Printer.Form.valueOf("RUNTIME"));
    }

    /** RUNTIME ends its line with what was cut off past a limit. */
    @Test
    void aPrinterAddsWhatWasCutOff() {
        List<String> out = new ArrayList<>();
        try (Trace t = Tempo.trace(SEARCH, opts().limit(1).onClose(Printer.DEFAULT.to(out::add)))) {
            t.span(LOAD).close();
            t.span(LOAD).close(); // past the limit
            clock.add(1_000_000_000);
        }
        assertEquals(List.of("search: 1.0s; 1 span cut off at the limit of 1"), out);
    }

    /** fresh() closes what a request left open on the thread, counted on the new trace; strict throws once healed, opening nothing. */
    @Test
    void freshClosesWhatIsLeftOpenAndCountsItOnTheNewTrace() {
        List<String> closed = new ArrayList<>();
        Trace stale = Tempo.trace(SEARCH, opts().onClose(x -> closed.add("stale")));
        stale.span(LOAD); // left open, as a request that never closed its trace
        Trace t = Tempo.trace(RERANK, opts().fresh());
        assertEquals(List.of("stale"), closed); // its onClose ran as it was closed
        Kept k = Kept.of(t);
        assertEquals(1, t.misuses());
        assertSame(t, Here.current());
        t.close();
        assertEquals(TempoTest.lines("rerank 0+0"), TempoTest.tree(k)); // a root of its own, not nested in the stale one
        assertSame(NOOP, Here.current());

        Tempo.trace(SEARCH, opts());
        AssertionError e = assertThrows(AssertionError.class, () -> Tempo.trace(RERANK, opts().strict(true).fresh()));
        assertTrue(e.getMessage().contains("stale trace closed"), e.getMessage());
        assertSame(NOOP, Here.current()); // healed, and no new trace left open that the caller never got
    }

    /** A strict fresh() that throws leaves nothing for the thread's next trace to nest into or inherit strictness from. */
    @Test
    void aStrictFreshThatThrowsLeavesTheThreadClean() {
        Tempo.trace(SEARCH, opts()); // left open
        assertThrows(AssertionError.class, () -> Tempo.trace(RERANK, opts().strict(true).fresh()));
        Trace next = Tempo.trace(DECODE, opts()); // not fresh: a root of its own, not nested in a leaked strict one
        Kept k = Kept.of(next);
        next.span((String) null).close(); // lenient misuse: counted, never thrown
        assertEquals(1, next.misuses());
        next.close();
        assertEquals(1, k.misuses());
        assertSame(NOOP, Here.current()); // its close left nothing open: there was no root above it
    }

    /** Without anything open, fresh() is a plain start: nothing closed, no misuse. */
    @Test
    void freshOnACleanThreadIsAPlainStart() {
        Trace t = Tempo.trace(SEARCH, opts().fresh());
        assertEquals(0, t.misuses());
        t.close();
    }

    /** A close hands the context and the lane back to the thread, so the next trace takes them: nothing allocated. */
    @Test
    void aTraceTakesTheContextAndTheLaneTheLastOneGaveBack() {
        Trace t = Tempo.trace(SEARCH, opts());
        Tempo.Context ctx = t.ctx();
        Tempo.Lane lane = t.lane;
        t.close();
        assertTrue(lane.retired());
        Trace u = Tempo.trace(SEARCH, opts());
        assertSame(ctx, u.ctx());
        assertSame(lane, u.lane);
        assertSame(t, u); // the lane's own handle at depth 0: a handle kept past its trace is stale
        u.close();
    }

    /**
     * An onClose that opens a trace of its own (an instrumented logger) takes new records and handles at the
     * depth it opens at: the handle it was handed still reads its nested Trace Block, not the logger's.
     */
    @Test
    void anOnCloseThatOpensATraceStillReadsItsOwnNestedTraceBlock() {
        List<String> seen = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts());
        Trace in = Tempo.trace(DECODE, new Options().onClose(x -> {
            try (Trace log = Tempo.trace(RERANK)) { // nested at the depth just closed
                log.span(LOAD).close();
            }
            seen.add(TempoTest.tree(x) + x.total(TempoTest.MATCH).count() + "/" + x.total(LOAD).count());
        }));
        try (Span m = in.span(TempoTest.MATCH)) {
            clock.add(2);
        }
        in.close();
        assertEquals(List.of(TempoTest.lines("decode 0+2", "  match 0+2") + "1/0"), seen);
        assertEquals(TempoTest.lines("decode 0+2", "  match 0+2"), TempoTest.tree(in)); // readable again, until its depth opens
        assertEquals(0, t.misuses());
        Trace again = Tempo.trace(DECODE); // the depth's pooled handle and record, as before the consumer ran
        assertSame(in, again);
        again.close();
        t.close();
    }

    /**
     * A nested Trace Block on a task's lane that outlives its trace reads nothing once that trace has closed,
     * also after the trace's owner started the next trace on the same pooled context, with a lane of the same
     * id: its renders are empty, and the misuse is not counted in the next trace.
     */
    @Test
    void aNestedTraceBlockOutlivingItsTraceReadsNothing() throws Exception {
        ExecutorService one = TempoTest.worker("worker-1"), two = TempoTest.worker("worker-2");
        try {
            CountDownLatch opened = new CountDownLatch(1), reused = new CountDownLatch(1);
            List<String> read = new ArrayList<>();
            Trace a = Tempo.trace(SEARCH, opts());
            Future<?> f = one.submit(Tempo.runnable(LOAD, () -> {
                Trace n = Tempo.trace(DECODE); // nested on the task's lane, lane 1 of a
                n.span(TempoTest.MATCH).close();
                opened.countDown();
                await(reused);
                read.add(n.toHeader());
                read.add(TempoTest.tree(n));
                read.add(String.valueOf(n.total(TempoTest.MATCH).count()));
                n.close();
            }));
            opened.await();
            Tempo.Context ctx = a.ctx();
            a.close(); // its task still runs
            Trace b = Tempo.trace(RERANK, opts());
            assertSame(ctx, b.ctx());
            two.submit(Tempo.runnable(JOIN, () -> Here.current().span(TempoTest.MATCH).close())).get(); // b's lane 1
            reused.countDown();
            f.get();
            assertEquals(List.of("", "", "0"), read);
            assertEquals(0, b.misuses());
            b.close();
        } finally {
            one.shutdown();
            two.shutdown();
        }
    }

    /**
     * A task still running after its trace closed counts its misuse nowhere, and throws by its own trace's
     * strictness, also once the owner started a strict trace on the same pooled context.
     */
    @Test
    void aStragglersMisuseIsNotTheNextTraces() throws Exception {
        ExecutorService one = TempoTest.worker("worker-1");
        try {
            CountDownLatch begun = new CountDownLatch(1), reused = new CountDownLatch(1);
            List<Throwable> thrown = new ArrayList<>();
            Trace a = Tempo.trace(SEARCH, opts());
            Future<?> f = one.submit(Tempo.runnable(LOAD, () -> {
                Span task = Here.current(), x = task.span(TempoTest.MATCH);
                x.close();
                begun.countDown();
                await(reused);
                try {
                    x.close();                                 // again
                    task.set((Name) null, 1);                  // a null key
                    task.span((String) null).close();          // a null name
                    task.set("bytes", 1).fail();
                } catch (Throwable e) {
                    thrown.add(e);
                }
            }));
            begun.await();
            a.close();
            Trace b = Tempo.trace(RERANK, opts().strict(true));
            reused.countDown();
            f.get();
            assertEquals(List.of(), thrown);
            assertEquals(0, b.misuses());
            b.close();
        } finally {
            one.shutdown();
        }
    }

    private static void await(CountDownLatch l) {
        try {
            assertTrue(l.await(10, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Cost promise 6: once the thread is warm, a render allocates only its result String, also of a large
     * trace whose header goes down the ladder; forEachSpan allocates nothing; a total only its Total.
     */
    @Test
    void aRenderAllocatesOnlyItsResult() {
        for (int rows : new int[] {300, 10_000, 100_000}) {
            Trace t = Tempo.trace(SEARCH, opts().limit(Integer.MAX_VALUE));
            for (int i = 0; i < rows / 10; i++) {
                try (Span p = t.span(DECODE)) {
                    for (int j = 0; j < 9; j++) p.span(j % 2 == 0 ? LOAD : RERANK).set(LOAD, i * j).close();
                }
                clock.add(7);
            }
            t.phase(LOAD);
            Trace in = Tempo.trace(RERANK);
            Here.span(LOAD).close();
            in.close();
            for (int i = 0; i < 3; i++) { // warms the scratch and the code
                t.toHeader();
                t.toLink();
                t.toRuntime(3);
                t.toServerTiming();
                t.forEachSpan(v -> { });
                t.total(LOAD);
                in.total(LOAD);
            }
            String what = rows + " rows";
            StringBuilder same = new StringBuilder();
            for (java.util.function.Supplier<String> render : List.<java.util.function.Supplier<String>>of(
                    t::toHeader, t::toLink, () -> t.toRuntime(3), t::toServerTiming, () -> t.toHeader(500))) {
                String value = render.get();
                same.setLength(0);
                same.append(value);
                long string = TempoTest.steadyAllocatedBy(same::toString);
                assertEquals(string, TempoTest.steadyAllocatedBy(render::get), what + ": " + value.substring(0, Math.min(40, value.length())));
            }
            assertEquals(0, TempoTest.steadyAllocatedBy(() -> t.forEachSpan(v -> { })), what + ": forEachSpan");
            assertTrue(TempoTest.steadyAllocatedBy(() -> t.total(LOAD)) <= 64, what + ": total");
            assertTrue(TempoTest.steadyAllocatedBy(() -> in.total(LOAD)) <= 64, what + ": a nested Trace Block's total");
            t.close();
        }
    }
}
