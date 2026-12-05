package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static io.github.dualuse.tempo.TempoTest.lines;
import static io.github.dualuse.tempo.TempoTest.tree;
import static org.junit.jupiter.api.Assertions.*;

/** The public API is what the 0.2.0 cuts left (docs: "The resulting public API"), and the body form of a span. */
class ApiTest {

    static final Name SEARCH = TempoTest.SEARCH, LOAD = TempoTest.LOAD, MATCH = TempoTest.MATCH, DECODE = TempoTest.DECODE,
            JOIN = TempoTest.JOIN;

    final TempoTest.Clock clock = new TempoTest.Clock();

    @AfterEach
    void noTraceLeftOpen() { assertSame(Tempo.NOOP, Here.current()); }

    Options opts() { return new Options().clock(clock).strict(true); }

    /** The public methods a class declares itself, by name, bridges left out. */
    static Set<String> methods(Class<?> c) {
        return Arrays.stream(c.getDeclaredMethods()).filter(m -> Modifier.isPublic(m.getModifiers()) && !m.isBridge() && !m.isSynthetic())
                .map(Method::getName).collect(Collectors.toCollection(TreeSet::new));
    }

    static Set<String> fields(Class<?> c) {
        return Arrays.stream(c.getDeclaredFields()).filter(f -> Modifier.isPublic(f.getModifiers()))
                .map(Field::getName).collect(Collectors.toCollection(TreeSet::new));
    }

    static Set<String> set(String... names) { return new TreeSet<>(Arrays.asList(names)); }

    @Test
    void thePublicApiIsWhatTheCutsLeft() {
        assertEquals(set("executor", "name", "runnable", "supplier", "trace"), methods(Tempo.class));
        assertEquals(set(), fields(Tempo.class)); // NOOP is internal
        assertEquals(set("Name", "Options", "Printer", "RunnableTask", "Span", "SpanView", "SpanVisitor", "SupplierTask", "Task",
                "ThrowingRunnable", "ThrowingSupplier", "Total", "Trace"),
                Arrays.stream(Tempo.class.getClasses()).map(Class::getSimpleName).collect(Collectors.toCollection(TreeSet::new)));
        assertEquals(Object.class, Span.class.getSuperclass()); // no internal base class
        assertEquals(Object.class, Tempo.Task.class.getSuperclass());
        assertEquals(set("add", "close", "done", "elapsedNanos", "fail", "phase", "set", "span", "waiting"), methods(Span.class));
        assertEquals(set("forEachSpan", "toHeader", "toLink", "toRuntime", "toServerTiming", "total"), methods(Trace.class));
        assertEquals(set("cancel", "fail", "set"), methods(Tempo.Task.class));
        assertEquals(set("clock", "cpu", "fresh", "headerBytes", "lanes", "limit", "onClose", "strict"), methods(Options.class));
        assertEquals(set("accept", "digits", "form", "to"), methods(Tempo.Printer.class));
        assertEquals(set("DEFAULT"), fields(Tempo.Printer.class));
        assertEquals(set("DEFAULTS"), fields(Options.class));
        // Name and String overloads on every name-taking method of a span
        for (String m : new String[] {"span", "phase", "done", "set", "add"}) {
            List<Class<?>> firsts = new ArrayList<>();
            for (Method x : Span.class.getDeclaredMethods()) {
                if (x.getName().equals(m) && Modifier.isPublic(x.getModifiers()) && x.getParameterCount() > 0) firsts.add(x.getParameterTypes()[0]);
            }
            assertTrue(firsts.contains(Name.class) && firsts.contains(String.class), m + ": " + firsts);
            assertEquals(Collections.frequency(firsts, Name.class), Collections.frequency(firsts, String.class), m);
        }
    }

    /** A block without a value takes the runnable form, a value the supplier form; both by Name and by String. */
    @Test
    void aSpanAroundABodyTakesItsFormFromTheLambda() throws Exception {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        int[] ran = {0};
        t.span(LOAD, () -> { ran[0]++; });                  // a block: the runnable form
        t.span("load", () -> { ran[0]++; });
        int seven = t.span(MATCH, () -> 7);                  // a value: the supplier form
        String x = t.span("match", () -> "x");
        List<Integer> list = new ArrayList<>();
        t.span(DECODE, () -> list.add(1));                   // a value-returning statement: the supplier form, discarded
        t.span(DECODE, ApiTest::nothing);                    // a void method
        Span outer = t.span(JOIN);
        int inner = outer.span(LOAD, () -> {
            clock.add(3);
            return 3;
        });
        outer.close();
        t.close();
        assertEquals(2, ran[0]);
        assertEquals(7, seven);
        assertEquals("x", x);
        assertEquals(List.of(1), list);
        assertEquals(3, inner);
        assertEquals(lines(
                "search 0+3",
                "  load 0+0",
                "  load 0+0",
                "  match 0+0",
                "  match 0+0",
                "  decode 0+0",
                "  decode 0+0",
                "  join 0+3",
                "    load 0+3"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    /** A throw from the body flags its span failed, closes it, and comes out as it was thrown: checked ones too. */
    @Test
    void aSpanAroundABodyRethrowsUnwrappedAndFlagsItFailed() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        IOException io = new IOException("gone");
        assertSame(io, assertThrows(IOException.class, () -> t.span(LOAD, () -> {
            throw io;
        })));
        UncheckedIOException unchecked = new UncheckedIOException(io);
        assertSame(unchecked, assertThrows(UncheckedIOException.class, () -> t.span("match", () -> {
            if (unchecked != null) throw unchecked;
            return 1;
        })));
        Error error = new AssertionError("boom");
        assertSame(error, assertThrows(AssertionError.class, () -> t.span(DECODE, () -> { throw error; })));
        t.close();
        assertEquals(lines(
                "search 0+0",
                "  load 0+0 failed",
                "  match 0+0 failed",
                "  decode 0+0 failed"), tree(tKept));
        assertEquals(0, tKept.misuses());
    }

    /**
     * A body that throws with a nested Trace Block left open above its span, the code that leaks one on a throw,
     * still flags the span failed; the close heals the nested trace, the one misuse. Not a second one for the flag.
     */
    @Test
    void aThrowFlagsItsSpanFailedAlsoWithANestedTraceLeftOpen() {
        Trace t = Tempo.trace(SEARCH, new Options().clock(clock));
        Kept tKept = Kept.of(t);
        IOException io = new IOException("gone");
        assertSame(io, assertThrows(IOException.class, () -> t.span(DECODE, () -> {
            Tempo.trace(MATCH); // its close is never reached
            clock.add(2);
            throw io;
        })));
        t.close();
        assertEquals(lines(
                "search 0+2",
                "  decode 0+2 failed",
                "    match 0+2 healed"), tree(tKept));
        assertEquals(1, tKept.misuses());
    }

    /** The same in a strict trace: the leak throws its AssertionError, with the body's throw suppressed, not lost. */
    @Test
    void aStrictThrowWithANestedTraceLeftOpenKeepsTheBodysThrow() {
        Trace t = Tempo.trace(SEARCH, opts());
        Kept tKept = Kept.of(t);
        IOException io = new IOException("gone");
        AssertionError e = assertThrows(AssertionError.class, () -> t.span(DECODE, () -> {
            Tempo.trace(MATCH); // its close is never reached
            clock.add(2);
            throw io;
        }));
        assertArrayEquals(new Throwable[] {io}, e.getSuppressed());
        t.close();
        assertEquals(lines(
                "search 0+2",
                "  decode 0+2 failed",
                "    match 0+2 healed"), tree(tKept));
        assertEquals(1, tKept.misuses());
    }

    /** Where nothing records (a span opened under a nested Trace Block on an outer handle) the body still runs. */
    @Test
    void aBodyRunsWhereItsSpanRecordsNothing() {
        Trace t = Tempo.trace(SEARCH, new Options().clock(clock));
        Kept tKept = Kept.of(t);
        Trace in = Tempo.trace(MATCH);
        int[] ran = {0};
        t.span(LOAD, () -> { ran[0]++; });                  // t is under the open nested Trace Block: blocked
        assertEquals(5, (int) t.span(LOAD, () -> 5));
        in.close();
        t.close();
        assertEquals(1, ran[0]);
        assertEquals(lines("search 0+0", "  match 0+0"), tree(tKept));
        assertEquals(2, tKept.misuses());
    }

    static void nothing() {}
}
