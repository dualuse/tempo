package io.github.dualuse.tempo.demo.simple;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

/**
 * The first contact: one request, {@code GET /hello?name=Ada}, recorded as a trace. The handler parses
 * the query, looks the greeting up (which loads it), renders the body and stores the visit count, each
 * a span under the request.
 *
 * <p>It shows the two ways to open a span on the trace's handle (try-with-resources, and {@code t.span(name,
 * body)} around a lambda), and a helper deep in the code that receives no handle and opens a trace of its
 * own: inside the request that is a nested Trace Block of it, under the innermost open span. It also shows
 * a span nested in another, a number on a span, and the four headers a service sends with the response.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=FirstTrace               the story and the response
 * ./gradlew -q demo -Pdemo=FirstTrace | tools/tempo the trace drawn as lanes (--tree for the tree)
 * </pre>
 *
 * Look for: one lane, {@code main}, with {@code parse}, {@code lookup}, {@code render} and
 * {@code store} side by side under {@code GET /hello}, and {@code load} one row below {@code lookup}.
 * Or open the printed {@code Tempo-Link} in a browser.
 */
public final class FirstTrace {
    private FirstTrace() {
    }

    // The checks below compare names. Tempo.name("x") interns "x" once; the String overloads used in the
    // handler look "x" up in the same table, so both give the same Name.
    static final Tempo.Name HELLO = Tempo.name("GET /hello"), PARSE = Tempo.name("parse"),
            LOOKUP = Tempo.name("lookup"), LOAD = Tempo.name("load"),
            RENDER = Tempo.name("render"), STORE = Tempo.name("store"), BYTES = Tempo.name("bytes");

    /** The trace's root is strict: any misuse is an AssertionError. Its onClose consumer checks and responds. */
    static final Tempo.Options HELLO_OPTIONS = Tempo.Options.DEFAULTS.strict(true).onClose(FirstTrace::respond);

    public static void main(String[] args) throws Exception {
        handle("name=Ada");
        // Closed: its buffers went back to the thread's pools. The thread is in no trace now, so the next
        // Tempo.trace starts a request of its own rather than a nested Trace Block of this one.
        try (Tempo.Trace next = Tempo.trace("GET /next")) {
            Demo.check(Demo.count(next, v -> true) == 1 && Demo.count(next, HELLO) == 0,
                    "after the close a trace starts a new request, not a nested Trace Block of the closed one");
        }
    }

    /** Reads the finished trace back, as it closes, and sends the response. */
    static void respond(Tempo.Trace t) {
        String thread = Thread.currentThread().getName();
        int lookup = Demo.id(t, LOOKUP);
        for (Tempo.Name n : new Tempo.Name[] {HELLO, PARSE, LOOKUP, LOAD, RENDER, STORE})
            Demo.check(Demo.count(t, n) == 1, n + " is recorded once");
        Demo.check(Demo.count(t, v -> v.depth() == 1) == 4, "parse, lookup, render and store are children of the root");
        Demo.check(Demo.count(t, v -> v.name() == LOAD && v.depth() == 2 && v.parent() == lookup) == 1,
                "load is a child of lookup, one level deeper");
        Demo.check(Demo.attribute(t, LOAD, BYTES) == 5, "load carries bytes=5");
        Demo.check(Demo.count(t, v -> !thread.equals(v.thread())) == 0, "every span ran on " + thread);
        Demo.check(Demo.count(t, v -> v.failed() || v.open()) == 0, "no span failed or was left open");

        Demo.say("Runtime: the total in seconds, plus the root's phases (none here; see StopwatchSteps).");
        Demo.say("Server-Timing: the same in milliseconds, W3C format, shown by the browser's dev tools.");
        Demo.say("Tempo-Timing: the whole tree in one line (FORMAT.md); pipe this output into tools/tempo.");
        Demo.say("Tempo-Link: the same tree as a link that opens Tempo Timeline in the browser;");
        Demo.say("  the trace rides in the URL fragment, which the browser never sends: nothing is uploaded.");
        Demo.say("Closing the trace hands its buffers back to the thread's pools, so the next request allocates");
        Demo.say("  nothing: render the headers before it closes, or as here in its Options.onClose consumer.");
        Demo.respond(t);
    }

    /**
     * The request handler: it opens the trace, whose root span starts here on this thread, and its spans on
     * the trace's handle. The trace closes at the end of the block, and its onClose consumer runs.
     */
    static String handle(String query) {
        try (Tempo.Trace t = Tempo.trace("GET /hello", HELLO_OPTIONS)) {
            // t.span(name, body) wraps a lambda in a span: a value comes back, a throw flags the span failed.
            String name = t.span("parse", () -> {
                Demo.cpu(1500);
                return query.substring(query.indexOf('=') + 1);
            });

            // try-with-resources for a block. The handle belongs to this thread and to this span while it is
            // open, so use it inside the block.
            String greeting;
            try (Tempo.Span lookup = t.span("lookup")) {
                Demo.cpu(100);
                greeting = load();      // load opens its own trace inside lookup: a child of lookup
                lookup.set("hit", 1);
            }

            String body = t.span("render", () -> {
                Demo.cpu(300);
                return greeting + ", " + name + "!";
            });
            t.span("store", () -> { Demo.io(2); });   // a block without a value: store the visit count
            return body;
        }
    }

    /**
     * Code that receives no handle opens a trace of its own. Inside a request it is a nested Trace Block of
     * it, under whatever span its caller has open; called outside one, it would be a trace by itself.
     */
    static String load() {
        try (Tempo.Trace load = Tempo.trace("load")) {
            Demo.io(3);
            String value = "Hello";
            load.set("bytes", value.length());   // a number on the span (see AttributesAndFailures)
            return value;
        }
    }
}
