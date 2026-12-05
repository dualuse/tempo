package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Snapshot;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;

import static io.github.dualuse.tempo.Tempo.NOOP;
import static io.github.dualuse.tempo.TempoTest.onOtherThread;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The renderers of the root's phases: {@code Runtime} text, generic {@code Server-Timing}, {@code
 * forEachTop}, {@code printOnClose}.
 */
class RenderTest {

    static final Name SEARCH = TempoTest.SEARCH, LOAD = TempoTest.LOAD, MATCH = TempoTest.MATCH,
            DECODE = Tempo.name("Decode Input"), RERANK = Tempo.name("Rerank & Filter=Top(10)"),
            ROUTING = Tempo.name("routing"), SCORE = Tempo.name("#Score: v2");

    final TempoTest.Clock clock = new TempoTest.Clock();

    Options opts() {
        return new Options().clock(clock);
    }

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    /** Three phases of the root, back to back from its start; 1,751,234,572 ns in all. */
    private Kept threePhases(Trace t) {
        Kept k = Kept.of(t);
        t.phase(DECODE);
        clock.add(1_234_567);
        t.phase(RERANK);
        clock.add(250_000_000);
        t.phase(MATCH);
        clock.add(1_500_000_000);
        t.done(MATCH);
        clock.add(5);
        t.close();
        return k;
    }

    @Test
    void runtimeIsByteExact() {
        Kept t = threePhases(Tempo.trace(SEARCH, opts()));
        assertEquals("1.751s = 0.001s (Decode Input) + 0.250s (Rerank & Filter=Top(10)) + 1.500s (match)", t.toRuntime(3));
        assertEquals("1.751234572s = 0.001234567s (Decode Input) + 0.25s (Rerank & Filter=Top(10)) + 1.5s (match)",
                t.toRuntime(-1));
        assertEquals("2s = 0s (Decode Input) + 0s (Rerank & Filter=Top(10)) + 2s (match)", t.toRuntime(0));
        assertEquals("1.7512345720000s = 0.0012345670000s (Decode Input) + 0.2500000000000s (Rerank & Filter=Top(10))"
                + " + 1.5000000000000s (match)", t.toRuntime(13));
        assertEquals("9.0s = 0.001234567s (Decode Input) + 0.25s (Rerank & Filter=Top(10)) + 1.5s (match)",
                t.toRuntime(-1, 9_000_000_000L));
        assertEquals("0.000s = 0.001s (Decode Input) + 0.250s (Rerank & Filter=Top(10)) + 1.500s (match)",
                t.toRuntime(3, 499_999));
        assertEquals(0, t.misuses());
    }

    @Test
    void serverTimingIsByteExact() {
        Kept t = threePhases(Tempo.trace(SEARCH, opts()));
        assertEquals("decode-input;dur=1.235, rerank-filter-top-10-;dur=250.000, match;dur=1500.000, total;dur=1751.235",
                t.toServerTiming());

        Trace u = Tempo.trace(SEARCH, opts());
        Kept uKept = Kept.of(u);
        u.phase(SCORE);
        clock.add(7);
        u.done();
        clock.add(493);
        u.close();
        assertEquals("-score-v2;dur=0.000, total;dur=0.001", uKept.toServerTiming());
    }

    @Test
    void forEachTopVisitsThePhasesInStartOrder() {
        Kept t = threePhases(Tempo.trace(SEARCH, opts()));
        List<String> got = new ArrayList<>();
        t.forEachTop((name, start, dur) -> got.add(name + "|" + start + "+" + dur));
        assertEquals(List.of("Decode Input|0+1234567",
                "Rerank & Filter=Top(10)|1234567+250000000",
                "match|251234567+1500000000"), got);
    }

    @Test
    void aPhaseEndedByAMismatchedDoneKeepsItsName() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.phase(MATCH);
        clock.add(250_000_000);
        t.done(LOAD); // ends match under its own name: misuse
        t.close();
        assertEquals("0.250s = 0.250s (match)", tKept.toRuntime(3));
        assertEquals("0.25s = 0.25s (match)", tKept.toRuntime(-1));
        assertEquals("match;dur=250.000, total;dur=250.000", tKept.toServerTiming());
        assertEquals(1, tKept.misuses());
    }

    @Test
    void aTraceWithoutPhasesPrintsTheTotalOnly() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        clock.add(250_000_000);
        t.close();
        assertEquals("0.250s", tKept.toRuntime(3));
        assertEquals("total;dur=250.000", tKept.toServerTiming());
        tKept.forEachTop((name, start, dur) -> fail("no phase"));
    }

    @Test
    void onlyThePhasesOfTheRootArePrinted() throws Exception {
        Kept plain = threePhases(Tempo.trace(SEARCH, opts()));

        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        s.phase(DECODE);
        try (Span x = s.span(LOAD)) {                       // a child of the root, which no phase adopts
            x.phase(SCORE);                                 // a phase, but not of the root
            clock.add(1_234_567);
        }
        s.phase(RERANK);
        try (Span d = s.span(SCORE)) {
            clock.add(100);
        }
        Tempo.task(LOAD).tryBegin().close();                // inline task
        clock.add(250_000_000 - 100);
        s.phase(MATCH);
        clock.add(1_500_000_000);
        s.done(MATCH);
        clock.add(5);
        t.close();

        for (int digits = -1; digits <= 9; digits++) {
            assertEquals(plain.toRuntime(digits), tKept.toRuntime(digits));
            assertEquals(plain.toRuntime(digits), tKept.snapshot().toRuntime(digits));
        }
        assertEquals(plain.toServerTiming(), tKept.toServerTiming());
        assertTrue(TempoTest.tree(tKept).contains("#Score: v2 0+1234567 phase"), TempoTest.tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    @Test
    void anOpenTraceRendersUpToNow() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        s.phase(DECODE);
        clock.add(100_000_000);
        s.phase(RERANK);   // open
        clock.add(20_000_000);
        assertEquals("0.120s = 0.100s (Decode Input) + 0.020s (Rerank & Filter=Top(10))", t.toRuntime(3));
        assertEquals("decode-input;dur=100.000, rerank-filter-top-10-;dur=20.000, total;dur=120.000", t.toServerTiming());
        clock.add(5_000_000);
        assertEquals("0.125s = 0.1s (Decode Input) + 0.025s (Rerank & Filter=Top(10))", t.toRuntime(-1));
        assertEquals("0.125s = 0.1s (Decode Input) + 0.025s (Rerank & Filter=Top(10))", t.snapshot().toRuntime(-1));
        String[] seen = new String[1];
        assertNull(onOtherThread(() -> seen[0] = t.toRuntime(3)));
        assertEquals("0.000s", seen[0]); // a render is the owner's: on another thread, empty and misuse
        assertEquals(1, tKept.misuses());
        t.close();
        clock.add(1_000_000);
        assertEquals("0.125s = 0.100s (Decode Input) + 0.025s (Rerank & Filter=Top(10))", tKept.toRuntime(3));
        assertEquals(1, tKept.misuses());
    }

    /** A trace's handle reads empty once the trace closed, each read misuse; a copy taken as it closed still renders. */
    @Test
    void aClosedTraceReadsEmptyAndItsCopyStillRenders() {
        Trace t = Tempo.trace(SEARCH, opts());
        Snapshot before = threePhases(t).snapshot();
        assertEquals("0.000s", t.toRuntime(3));
        assertEquals("0.0s", t.toRuntime(-1));
        assertEquals("total;dur=0.000", t.toServerTiming());
        t.forEachTop((name, start, dur) -> fail("closed"));
        assertEquals(4, t.misuses());
        assertEquals("1.751s = 0.001s (Decode Input) + 0.250s (Rerank & Filter=Top(10)) + 1.500s (match)", before.toRuntime(3));
        assertEquals("decode-input;dur=1.235, rerank-filter-top-10-;dur=250.000, match;dur=1500.000, total;dur=1751.235",
                before.toServerTiming());
        List<String> got = new ArrayList<>();
        before.forEachTop((name, start, dur) -> got.add(name + "|" + start + "+" + dur));
        assertEquals(3, got.size());
        assertEquals("0.000s", t.snapshot().toRuntime(3));
    }

    @Test
    void printOnCloseWritesOneLine() {
        List<String> out = new ArrayList<>();
        Trace t = Tempo.trace(SEARCH, opts()).printOnClose(out::add, "Batch #1: x=(a&b)");
        Kept tKept = Kept.of(t);
        t.phase(DECODE);
        clock.add(500_000_000);
        t.phase(RERANK);
        clock.add(1_000_000_000);
        assertEquals(List.of(), out);
        t.close();                                   // the root's close prints, not just Trace.close
        t.close();
        assertEquals(List.of("Batch #1: x=(a&b): 1.5s = 0.5s (Decode Input) + 1.0s (Rerank & Filter=Top(10))"), out);

        out.clear();
        try (Trace u = Tempo.trace(SEARCH, opts()).printOnClose(out::add, "Job")) {
            clock.add(250_000_000);
        }
        assertEquals(List.of("Job: 0.25s"), out);

        out.clear();
        try (Trace u = Tempo.trace(SEARCH, opts()).printOnClose(out::add, null)) {
            clock.add(1);
        }
        assertEquals(List.of("1.0E-9s"), out);

        out.clear();
        Trace closed = Tempo.trace(SEARCH, opts());
        Kept closedKept = Kept.of(closed);
        clock.add(2_000_000_000);
        closed.close();
        closed.printOnClose(out::add, "Late");              // closed: its handle is stale, misuse
        assertEquals(List.of(), out);
        assertEquals(1, closedKept.misuses());
    }

    @Test
    void printOnCloseMisuse() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.printOnClose(null, "x");
        assertNull(onOtherThread(() -> t.printOnClose(line -> fail("foreign"), "x")));
        t.printOnClose(line -> { throw new IllegalStateException("printer"); }, "x");
        t.close();                                          // the printer's throw is counted, not thrown
        assertEquals(3, tKept.misuses());

        Trace s = Tempo.trace(SEARCH, opts().strict(true));
        s.printOnClose(line -> { throw new IllegalStateException("printer"); }, "x");
        AssertionError e = assertThrows(AssertionError.class, s::close);
        assertEquals("printer", e.getCause().getMessage());
        assertSame(NOOP, Tempo.current());                  // the root closed before the rethrow
        assertThrows(AssertionError.class, () -> s.printOnClose(null, "x"));
    }

    @Test
    void runtimeReadsTheRootLaneInPlace() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        Span s = t;
        for (int i = 0; i < 5_000; i++) s.span(LOAD).set(SCORE, i).close();
        s.phase(DECODE);
        s.phase(MATCH);
        t.close();
        int calls = 1_000;
        Runnable reads = () -> {
            for (int i = 0; i < calls; i++) tKept.toRuntime(3);
        };
        for (int i = 0; i < 3; i++) reads.run();
        long bytes = TempoTest.allocatedBy(reads);
        // measured 648 B: the phase arrays and the text; a copy of the 5,002 rows would be over 200 KB
        assertTrue(bytes <= 1_024L * calls, bytes + " B for " + calls + " calls");
        assertEquals("0.000s = 0.000s (Decode Input) + 0.000s (match)", tKept.toRuntime(3));
    }

    // Property tests ---------------------------------------------------------------------------------

    /** Nanosecond values over every magnitude, with the edges that switch Double.toString's notation. */
    private static long[] samples(int n) {
        SplittableRandom r = new SplittableRandom(20261113);
        long[] v = new long[n];
        long[] edges = {0, 1, 5, 999, 999_999, 1_000_000, 1_000_001, 499_999, 500_000, 1_500_000_000,
                9_999_999_999_999_999L, 10_000_000_000_000_000L, 999_999_999_999_999L, 1_000_000_000_000_000L,
                Long.MAX_VALUE, Long.MAX_VALUE - 1};
        System.arraycopy(edges, 0, v, 0, edges.length);
        for (int i = edges.length; i < n; i++) {
            long bound = (long) Math.pow(10, r.nextInt(1, 19));
            v[i] = r.nextLong(bound);
        }
        return v;
    }

    @Test
    void runtimeWithoutDigitsIsDoubleToString() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.close();
        for (long nanos : samples(200_000)) assertEquals(Double.toString(nanos / 1e9) + "s", tKept.toRuntime(-1, nanos));
    }

    @Test
    void runtimeWithDigitsRoundsTheExactValueHalfUp() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        t.close();
        boolean formatter = Runtime.version().feature() >= 21; // since then %f rounds the shortest repr, as Double.toString
        SplittableRandom r = new SplittableRandom(7);
        for (long nanos : samples(200_000)) {
            long v = r.nextInt(8) == 0 ? -nanos : nanos;
            int digits = r.nextInt(13);
            String got = tKept.toRuntime(digits, v);
            if (Math.abs(v) < 1_000_000_000_000_000L) { // like %f, a negative value keeps its sign when it rounds to 0
                String exact = BigDecimal.valueOf(Math.abs(v), 9).setScale(digits, RoundingMode.HALF_UP).toPlainString();
                assertEquals((v < 0 ? "-" : "") + exact + "s", got, "nanos=" + v);
            }
            if (formatter) assertEquals(String.format(Locale.ROOT, "%." + digits + "f", v / 1e9) + "s", got, "nanos=" + v);
        }
    }

    @Test
    void serverTimingMillisecondsRoundHalfUp() {
        for (long nanos : samples(100_000)) {
            String expected = BigDecimal.valueOf(nanos, 6).setScale(3, RoundingMode.HALF_UP).toPlainString();
            assertEquals(expected, Tempo.Tops.fixed(new StringBuilder(), nanos, 6, 3).toString());
        }
    }
}
