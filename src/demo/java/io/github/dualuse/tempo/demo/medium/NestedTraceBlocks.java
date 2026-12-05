package io.github.dualuse.tempo.demo.medium;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

/**
 * A thumbnail renderer that a gallery service uses in two places: a nightly job runs it on its own, and
 * the {@code GET /gallery} request runs it for the pictures it is missing. The renderer used to time
 * itself with a stopwatch of its own; now it starts its own trace, and does not care whether it runs
 * alone or inside a request.
 *
 * <p>It shows a nested Trace Block. Top-level, the renderer's {@code Tempo.trace} is a trace like any
 * other. Inside the request it joins the request's trace as a subtree, a nested Trace Block, and still
 * works for the renderer exactly as if it were top-level: its {@code total(name)} counts its own subtree
 * only, its tasks on the pool included; its {@code Options} (strict mode here) hold inside it and in its
 * tasks, all but the limit, which is the request's; and a {@code Tempo.Printer} in its {@code Options.onClose} logs its own runtime line.
 * The request's totals still count everything, and its header shows the renderer's spans where they
 * ran. The renderer's settings are one shared, immutable {@code Options} constant.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=NestedTraceBlocks                   the story, then the request's headers
 * ./gradlew -q demo -Pdemo=NestedTraceBlocks | tools/tempo     the request's trace as lanes
 * </pre>
 *
 * Look for: the two {@code render} lines report the same counts, one from the nightly job and one from
 * inside the request; the request's {@code decode} total counts the request's own decode of the gallery
 * index besides the renderer's; in the lanes, the {@code render} span under {@code GET /gallery} holds
 * its {@code decode} spans and its {@code scale} tasks on the {@code scale-*} threads, followed by the
 * request's own {@code check} spans. Or open the printed {@code Tempo-Link} in a browser.
 */
public final class NestedTraceBlocks {
    private NestedTraceBlocks() {
    }

    static final Tempo.Name GALLERY = Tempo.name("GET /gallery"), NIGHTLY = Tempo.name("nightly"),
            RENDER = Tempo.name("render"), DECODE = Tempo.name("decode"), SCALE = Tempo.name("scale"),
            STORE = Tempo.name("store"), INDEX = Tempo.name("index"), CHECK = Tempo.name("check"),
            // The renderer's phases: sections of its own span, the parts of its runtime line.
            READ = Tempo.name("read"), RESIZE = Tempo.name("resize"), WRITE = Tempo.name("write");

    /**
     * The renderer's own settings, configured once and shared by every run: Options are immutable, so no
     * caller can change them for the others. Strict in tests.
     */
    static final Tempo.Options RENDERER = Tempo.Options.DEFAULTS.strict(true);

    static final int PICTURES = 3;

    public static void main(String[] args) throws Exception {
        ExecutorService scalePool = Demo.pool("scale", 2);
        ExecutorService scale = Tempo.executor(scalePool, SCALE);
        List<String> log = new ArrayList<>();

        // 1. The nightly job: the renderer alone, a top-level trace.
        Rendered alone = Renderer.render(scale, PICTURES, log);
        Demo.check(alone.decodes == PICTURES && alone.scales == PICTURES, "top-level, the renderer counts its own work");

        // 2. The request: it decodes the gallery index itself, then runs the renderer for what is missing.
        // Its onClose reads the request back as it closes.
        Rendered[] inside = new Rendered[1];
        Tempo.Trace t = Tempo.trace(GALLERY, Tempo.Options.DEFAULTS.onClose(x -> report(x, alone, inside[0], log)));
        try (t) {
            try (Tempo.Span s = Tempo.span(INDEX)) {
                try (Tempo.Span d = Tempo.span(DECODE)) { // the request's own decode, not the renderer's
                    d.set("entries", 120);
                    Demo.cpu(200);
                }
                s.set("missing", PICTURES);
            }
            inside[0] = Renderer.render(scale, PICTURES, log);
            for (int i = 0; i < PICTURES; i++) {
                try (Tempo.Span c = Tempo.span(CHECK)) {
                    c.set("picture", i);
                    Demo.cpu(50);
                }
            }
        }
        Demo.shutdown(scalePool);
    }

    /** The request's trace {@code t}, read back as it closes, against what the renderer reported. */
    static void report(Tempo.Trace t, Rendered alone, Rendered inside, List<String> log) {
        Demo.check(inside.decodes == alone.decodes && inside.scales == alone.scales,
                "inside the request the renderer reports what it reports alone: its own totals");
        Demo.check(t.total(DECODE).count() == PICTURES + 1, "the request's totals count its own decode and the renderer's");
        Demo.check(t.total(SCALE).count() == PICTURES && t.total(CHECK).count() == PICTURES,
                "the request counts the renderer's tasks and its own checks");
        int render = Demo.id(t, RENDER);
        Demo.check(Demo.count(t, v -> v.name() == DECODE && v.parent() == render) == PICTURES && Demo.count(t, DECODE) == PICTURES + 1,
                "the request's tree draws the renderer's decodes under render, and its own outside it");
        Demo.check(Demo.count(t, SCALE) == PICTURES && Demo.count(t, CHECK) == PICTURES,
                "the renderer's tasks are drawn where they ran, and the request's checks after it");
        String caller = Thread.currentThread().getName();
        Demo.check(Demo.count(t, v -> v.name() == SCALE && !caller.equals(v.thread())) == PICTURES,
                "the scale tasks ran on the pool");
        Demo.check(log.size() == 2 && log.get(0).startsWith("render: ") && log.get(1).startsWith("render: "),
                "the printer logged one runtime line per render, top-level and nested alike");

        Demo.say("The renderer, alone (nightly) and inside GET /gallery, logged:");
        for (String line : log) Demo.say("  " + line);
        Demo.say("alone:  " + alone);
        Demo.say("inside: " + inside);
        Demo.say("GET /gallery counted " + t.total(DECODE).count() + " decodes, " + PICTURES + " of them the renderer's, and "
                + t.total(CHECK).count() + " checks.");
        Demo.respond(t);
    }

    /** What one run of the renderer reports about itself, read from its own trace. */
    static final class Rendered {
        final long decodes, scales;

        Rendered(long decodes, long scales) {
            this.decodes = decodes;
            this.scales = scales;
        }

        @Override
        public String toString() {
            return decodes + " decodes, " + scales + " scale tasks";
        }
    }

    /**
     * The component. It knows nothing about requests: it starts its own trace, which is a trace of its
     * own when nothing else runs, or a nested Trace Block of the caller's trace when there is one, and
     * reads its own totals either way. No trace or span is passed in.
     */
    static final class Renderer {
        static Rendered render(ExecutorService scale, int pictures, List<String> log) throws Exception {
            // A printer writes one line as it closes, top-level or nested: in Options built per call, for this log
            Tempo.Trace in = Tempo.trace(RENDER, RENDERER.onClose(Tempo.Printer.DEFAULT.to(log::add)));
            List<Future<?>> scaled = new ArrayList<>();
            Rendered r;
            try (in) {
                in.phase(READ);
                for (int i = 0; i < pictures; i++) {
                    try (Tempo.Span d = Tempo.span(DECODE)) {
                        d.set("picture", i);
                        Demo.cpu(100);
                    }
                }
                in.phase(RESIZE);
                for (int i = 0; i < pictures; i++) scaled.add(scale.submit(() -> Demo.cpu(150)));
                for (Future<?> f : scaled) f.get();
                in.phase(WRITE);
                Tempo.run(STORE, () -> Demo.io(1));
                r = new Rendered(in.total(DECODE).count(), in.total(SCALE).count()); // its own totals, read before it closes
            }
            return r;
        }
    }
}
