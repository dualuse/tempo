package io.github.dualuse.tempo.demo.simple;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * An upload that goes partly wrong: {@code PUT /upload} reads the body, decodes it, finds which chunks
 * are stored already, tries to render a preview (the format is not supported), writes to the primary
 * store (it times out, the replica takes the write) and renders thumbnails until its time is up.
 *
 * <p>It shows numbers on spans (long and double attributes), the two ways a span learns about a failure
 * ({@code t.span(name, body)} on a throw, and {@code fail()} in a catch block while the span is open, also
 * for work given up), shared code that opens a trace of its own without being handed a handle (a nested
 * Trace Block inside the request, a trace by itself outside one) and puts its numbers on it, and what
 * {@code Options.strict} does with a span left open.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=AttributesAndFailures                      the story and the response
 * ./gradlew -q demo -Pdemo=AttributesAndFailures | tools/tempo          the lanes: ✗ failed, ⊘ cancelled
 * ./gradlew -q demo -Pdemo=AttributesAndFailures | tools/tempo --tree   the tree with attributes and flags
 * </pre>
 *
 * Look for: {@code bytes=} on {@code read}, {@code hit-ratio=0.75} on {@code dedupe}, {@code parse}
 * one level below {@code decode}, flag {@code f} on {@code preview}, on the first {@code write} and with
 * {@code made=} on {@code thumbnails}; in the narration, flag {@code m} on the
 * {@code lookup} of {@code GET /status}. Or open the printed {@code Tempo-Link} in a browser.
 */
public final class AttributesAndFailures {
    private AttributesAndFailures() {
    }

    static final Tempo.Name UPLOAD = Tempo.name("PUT /upload"), READ = Tempo.name("read"),
            DECODE = Tempo.name("decode"), PARSE = Tempo.name("parse"), DEDUPE = Tempo.name("dedupe"),
            PREVIEW = Tempo.name("preview"), STORE = Tempo.name("store"), WRITE = Tempo.name("write"),
            THUMBNAILS = Tempo.name("thumbnails"), STATUS = Tempo.name("GET /status"),
            LOOKUP = Tempo.name("lookup"), RENDER = Tempo.name("render");
    // Attribute keys are names too.
    static final Tempo.Name BYTES = Tempo.name("bytes"), FIELDS = Tempo.name("fields"),
            CHUNKS = Tempo.name("chunks"), HIT_RATIO = Tempo.name("hit-ratio"),
            REPLICA = Tempo.name("replica"), MADE = Tempo.name("made");

    static final int[] THUMBNAIL_SIZES = {64, 256, 1024};

    public static void main(String[] args) throws Exception {
        // The parser is shared code: here it runs at startup, outside any trace, where the trace it opens
        // is one of its own; inside a request it is a nested Trace Block of the request.
        Demo.check(Parser.parse("format=png;width=640;height=480") == 3, "the parser works without a trace");

        // A mistake first, and what Tempo does with it with and without strict mode.
        strictAndHealed();

        upload();
    }

    /**
     * strict(true) is for tests: misuse (opening a child on a span that already closed, a call on a foreign
     * thread, closing a span while a child is still open) throws AssertionError where Tempo detects it,
     * instead of being healed and counted; so do set and fail after close (see thumbnails below). In
     * production leave it off. Its onClose reads the request back as the trace closes, while it still reads.
     */
    static final Tempo.Options UPLOAD_OPTIONS = Tempo.Options.DEFAULTS.strict(true).onClose(AttributesAndFailures::respond);

    /** The finished request, read back as its trace closes, and its response. */
    static void respond(Tempo.Trace t) {
        Demo.check(Demo.count(t, PARSE) == 1, "the trace holds exactly one parse, the one decode called");
        int decode = Demo.id(t, DECODE);
        Demo.check(Demo.count(t, v -> v.name() == PARSE && v.parent() == decode) == 1,
                "the helper's parse span nests under decode, the caller's span");
        Demo.check(Demo.attribute(t, READ, BYTES) == 48_213, "read carries bytes=48213, a long attribute");
        Demo.check(Demo.attribute(t, PARSE, FIELDS) == 3, "parse carries fields=3, set by the helper");
        Demo.check(Demo.attribute(t, DEDUPE, CHUNKS) == 4 && doubleAttribute(t, DEDUPE, HIT_RATIO) == 0.75,
                "dedupe carries chunks=4 and hit-ratio=0.75, a double attribute, set by the helper on its own trace");
        Demo.check(Demo.count(t, v -> v.name() == PREVIEW && v.failed()) == 1, "preview is flagged failed by its body's throw");
        Demo.check(Demo.count(t, v -> v.name() == WRITE) == 2, "store made two write attempts");
        Demo.check(Demo.count(t, v -> v.name() == WRITE && v.failed() && Demo.attribute(v, REPLICA) == 0) == 1,
                "the write to replica 0 (the primary) is flagged failed by fail() in the catch");
        Demo.check(Demo.count(t, v -> v.name() == WRITE && !v.failed() && Demo.attribute(v, REPLICA) == 1) == 1,
                "the write to replica 1 succeeded");
        Demo.check(Demo.count(t, v -> v.name() == STORE && !v.failed()) == 1, "store itself did not fail");
        Demo.check(Demo.count(t, v -> v.name() == THUMBNAILS && v.failed()) == 1,
                "thumbnails is flagged failed: fail() came in the catch block, before close");
        long made = Demo.attribute(t, THUMBNAILS, MADE);
        Demo.check(made >= 0 && made < THUMBNAIL_SIZES.length, "thumbnails carries made=, fewer than all sizes");
        Demo.check(Demo.count(t, v -> v.failed()) == 3, "exactly three spans failed: preview, one write and thumbnails");
        Demo.check(Demo.count(t, v -> v.healed() || v.misuse() || v.open()) == 0,
                "the strict trace has no healed, misused or open span");

        Demo.say("PUT /upload: preview failed and the upload went on; the primary write timed out, the replica took it;");
        Demo.say("thumbnails ran out of time after " + made + " of " + THUMBNAIL_SIZES.length + " sizes and were given up.");
        Demo.respond(t);
    }

    /** The request handler: it opens the trace. Every step is a child of the root, so the tree reads like the method. */
    static void upload() {
        try (Tempo.Trace t = Tempo.trace(UPLOAD, UPLOAD_OPTIONS)) {
            byte[] body;
            try (Tempo.Span s = t.span(READ)) {
                Demo.io(2);
                body = new byte[48_213];
                s.set(BYTES, body.length);                      // a long attribute: the size of what was read
            }

            // t.span(name, body) returns the body's value; the parser's trace opens inside decode.
            int fields = t.span(DECODE, () -> {
                Demo.cpu(500);
                return Parser.parse("format=tiff;width=" + body.length / 64 + ";height=48");
            });

            Chunks.dedupe(4);

            // A span around a body flags the span failed when the body throws, and rethrows the exception as
            // it was: no wrapper to unpack, so the handler catches its own type and carries on without a preview.
            try {
                t.span(PREVIEW, () -> renderPreview(fields));
            } catch (UnsupportedFormat e) {
                Demo.say("preview: " + e.getMessage() + " (caught as UnsupportedFormat, not wrapped)");
            }

            // A write that times out is caught inside the loop, so store itself does not fail. Each write
            // opens under store.
            try (Tempo.Span store = t.span(STORE)) {
                for (int replica = 0; replica < 2; replica++) {
                    Tempo.Span w = store.span(WRITE).set(REPLICA, replica);
                    try {
                        write(replica);
                        break;
                    } catch (TimeoutException e) {
                        w.fail();                              // only the flag is recorded, not the exception
                    } finally {
                        w.close();
                    }
                }
            }

            // Optional work under a deadline. try-with-resources closes the span before its own catch block
            // runs, and a call through a closed span is stale, so the catch goes inside, where the span is
            // still open: the work given up is flagged failed, with how far it got.
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(4);
            int made = 0;
            try (Tempo.Span thumbs = t.span(THUMBNAILS)) {
                try {
                    for (int size : THUMBNAIL_SIZES) {
                        if (System.nanoTime() > deadline) throw new TimeoutException("no time left for size " + size);
                        Demo.io(3);
                        made++;
                    }
                } catch (TimeoutException e) {
                    thumbs.set(MADE, made).fail();
                }
            }
        }
    }

    /**
     * Shared code that knows nothing about the request: it receives no handle and opens a trace of its own.
     * Inside a request that is a nested Trace Block under the innermost open span of its thread; outside
     * one it is a trace by itself, which nobody reads.
     */
    static final class Parser {
        static int parse(String header) {
            try (Tempo.Trace s = Tempo.trace(PARSE)) {
                Demo.cpu(100);
                int fields = header.split(";").length;
                s.set(FIELDS, fields);
                return fields;
            }
        }
    }

    /** Shared code too: its numbers go on the trace it opens, never on a span a caller would hand it. */
    static final class Chunks {
        static void dedupe(int chunks) {
            try (Tempo.Trace d = Tempo.trace(DEDUPE)) {
                Demo.io(1);
                int stored = 3;
                d.set(CHUNKS, chunks).set(HIT_RATIO, (double) stored / chunks);   // a double attribute
            }
        }
    }

    static void renderPreview(int fields) throws UnsupportedFormat {
        Demo.cpu(300);
        throw new UnsupportedFormat("no preview for a tiff with " + fields + " header fields");
    }

    /** Replica 0, the primary, does not answer in time; replica 1 does. */
    static void write(int replica) throws TimeoutException {
        Demo.io(replica == 0 ? 4 : 2);
        if (replica == 0) throw new TimeoutException("primary store did not answer");
    }

    /**
     * The same mistake in two traces: a cache lookup that returns early on a hit and forgets to close
     * its span. Closing the parent heals it; strict mode reports it instead. Neither is the response.
     */
    @SuppressWarnings("try") // the strict trace's block never names it; see src/demo/README.md
    static void strictAndHealed() {
        // Without strict, as in production: the request is unharmed. The open span is ended at its
        // parent's close, flagged healed and counted as misuse: flag m in Tempo-Timing.
        // Read as the trace closes: render has closed, healing the lookup, before the root does.
        Tempo.Options checked = Tempo.Options.DEFAULTS.onClose(x -> {
            Demo.check(Demo.count(x, v -> v.name() == LOOKUP && v.healed()) == 1,
                    "the lookup left open is healed when render closes");
            Demo.check(Demo.count(x, v -> v.name() == RENDER && !v.healed()) == 1, "render itself closed normally");
            Demo.check(x.toHeader().contains("^m"), "Tempo-Timing shows the healed span with flag m");
            Demo.say("GET /status Tempo-Timing: " + x.toHeader());
        });
        try (Tempo.Trace t = Tempo.trace(STATUS, checked); Tempo.Span render = t.span(RENDER)) {
            Tempo.Span lookup = render.span(LOOKUP);
            if (!cached("logo")) lookup.close();   // the bug: on a cache hit it never closes lookup
            Demo.cpu(200);
        }

        // With strict, as in a test: the same close throws, naming the mistake.
        String error = null;
        try (Tempo.Trace s = Tempo.trace(STATUS, Tempo.Options.DEFAULTS.strict(true)); Tempo.Span render = s.span(RENDER)) {
            Tempo.Span lookup = render.span(LOOKUP);
            if (!cached("logo")) lookup.close();
        } catch (AssertionError e) {
            error = e.getMessage();
        }
        Demo.check(error != null && error.startsWith("Tempo misuse"), "strict mode turns the misuse into an AssertionError");

        Demo.say("GET /status: lookup was left open; render's close ended it and flagged it healed (m in Tempo-Timing).");
        Demo.say("Under Options.strict(true) the same close threw: " + error);
    }

    /** A cache lookup; the logo is cached. */
    static boolean cached(String key) {
        Demo.io(1);
        return key.equals("logo");
    }

    static final class UnsupportedFormat extends Exception {
        private static final long serialVersionUID = 1L;

        UnsupportedFormat(String message) {
            super(message);
        }
    }

    // ------------------------------------------------------------------ reading the trace back

    /** The double attribute {@code key} of the (first) span called {@code name}, or NaN (Demo.attribute reads longs). */
    static double doubleAttribute(Tempo.Trace t, Tempo.Name name, Tempo.Name key) {
        double[] value = {Double.NaN};
        boolean[] seen = {false};
        t.forEachSpan(v -> {
            if (v.name() != name || seen[0]) return;
            seen[0] = true;
            for (int i = 0; i < v.attributes(); i++)
                if (v.attributeKey(i) == key && v.attributeIsDouble(i)) value[0] = v.doubleAttribute(i);
        });
        return value[0];
    }
}
