package io.github.dualuse.tempo.demo.simple;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A nightly import job that used to time itself with a stopwatch and log one line when it finished:
 * fetch the file, parse it, validate the rows, verify a checksum, store the rows, archive the file.
 * There is no request here, just a job with consecutive steps, and Tempo takes the stopwatch's place.
 *
 * <p>Each step is a phase of the job's span, a section of its timeline: {@code phase(name)} names it
 * before it runs, {@code done(name)} names the time since the last boundary after it ran. The job's
 * phases are the parts of the {@code Runtime} and {@code Server-Timing} headers, under their names.
 * Spans opened during a step stay children of the job. A checksum library that times itself
 * hands over its {@code System.nanoTime()} readings, and {@code add} puts what they measured into the
 * job's totals. The archive step is an unnamed span ({@code t.span("")}), labelled only by its phases. A
 * {@code Tempo.Printer} in {@code Options.onClose} writes the old log line, and {@code forEachSpan} reads
 * the steps back.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=StopwatchSteps                    the log line, a table of the steps, the headers
 * ./gradlew -q demo -Pdemo=StopwatchSteps | tools/tempo      the job's bar with its phases drawn inside
 * ./gradlew -q demo -Pdemo=StopwatchSteps | tools/tempo --tree    the phases as :name under their span
 * </pre>
 *
 * Look for: the log line {@code import: <total>s = ...s (fetch) + ...s (parse) + ...s (validate) + ...s
 * (store)}; {@code download}, {@code unpack} and the {@code write} spans as children of the job, under
 * its phases; {@code checksum}, whose {@code read} and {@code hash} times from the library's readings are
 * in the totals only; an unnamed bar with the phases {@code compress} and {@code copy}; and {@code rows=1200} on
 * the job. Or open the printed {@code Tempo-Link} in a browser.
 */
public final class StopwatchSteps {
    private StopwatchSteps() {
    }

    static final Tempo.Name IMPORT = Tempo.name("import"), FETCH = Tempo.name("fetch"),
            DOWNLOAD = Tempo.name("download"), UNPACK = Tempo.name("unpack"), PARSE = Tempo.name("parse"),
            VALIDATE = Tempo.name("validate"), CHECKSUM = Tempo.name("checksum"), READ = Tempo.name("read"),
            HASH = Tempo.name("hash"), STORE = Tempo.name("store"), WRITE = Tempo.name("write"),
            COMPRESS = Tempo.name("compress"), COPY = Tempo.name("copy"), UNNAMED = Tempo.name(""),
            ROWS = Tempo.name("rows"), BYTES = Tempo.name("bytes");

    public static void main(String[] args) throws Exception {
        List<String> log = new ArrayList<>(); // stands in for the job's logger
        Checksum checksum = new Checksum();
        // The old stopwatch logged one line at the end of the job; a Printer does the same when the trace
        // closes, and the report reads the finished trace there too, while it is still readable.
        Tempo.Printer printer = Tempo.Printer.DEFAULT.to(line -> {
            log.add(line);
            Demo.say(line);
        });
        Tempo.Trace t = Tempo.trace(IMPORT, Tempo.Options.DEFAULTS.strict(true).onClose(trace -> {
            printer.accept(trace);
            report(trace, log, checksum);
        }));

        try (t) {
            // Fetch runs from here to done(FETCH). The trace is the job's span, so its phases are the job's
            // steps, and the parts of the headers.
            t.phase(FETCH);
            download();                                   // a child of the job, during the fetch phase
            t.span(UNPACK, () -> Demo.cpu(2_000));
            t.done(FETCH);

            t.phase(PARSE);
            Demo.cpu(4_000);
            t.done();

            // Named after it ran: on the job's bar, and in the headers, in its place.
            Demo.cpu(1_000);
            t.done(VALIDATE);

            // The checksum library times itself and reports System.nanoTime() readings. Its span is timed as
            // any other; what the library measured goes into the job's totals with add, drawn nowhere.
            try (Tempo.Span c = t.span(CHECKSUM)) {
                checksum.verify();
                c.add(READ, checksum.read - checksum.started).add(HASH, checksum.hashed - checksum.read);
            }

            t.phase(STORE);
            long stored = 0;
            for (int batch = 0; batch < 3; batch++) {
                try (Tempo.Span w = t.span(WRITE)) {       // children of the job, during the store phase
                    Demo.io(4);
                    w.set(ROWS, 400);
                    stored += 400;
                }
            }
            t.set(ROWS, stored);
            t.done();

            // A span without a name: its phases are its label in the viewers ("compress · copy").
            try (Tempo.Span archive = t.span("")) {
                archive.phase(COMPRESS);
                Demo.cpu(1_500);
                archive.phase(COPY);
                Demo.io(3);
            }
        } // the root closes here, and the log line is written
    }

    /** Reads the finished job back as its trace closes: the steps, the headers, and what the checks claim. */
    static void report(Tempo.Trace t, List<String> log, Checksum checksum) {

        // The steps are the phases of the job's span, the root: the same numbers the Runtime header prints.
        List<String> steps = new ArrayList<>();
        long[] lastStart = {-1};
        boolean[] ordered = {true};
        Demo.say(String.format(Locale.ROOT, "%-8s %9s %9s", "step", "start ms", "ms"));
        t.forEachSpan(v -> {
            if (!v.phase() || v.parent() != 0) return;
            Demo.say(String.format(Locale.ROOT, "%-8s %9.3f %9.3f", v.name(), v.startNanos() / 1e6, v.durationNanos() / 1e6));
            steps.add(v.name().toString());
            ordered[0] &= v.startNanos() > lastStart[0];
            lastStart[0] = v.startNanos();
        });
        Demo.say(String.format(Locale.ROOT, "checksum, as the library measured it (t.total): read %.3f ms, hash %.3f ms",
                t.total(READ).sum() / 1e6, t.total(HASH).sum() / 1e6));

        Demo.respond(t);

        String runtime = t.toRuntime(3), serverTiming = t.toServerTiming();
        Demo.check(steps.equals(List.of("fetch", "parse", "validate", "store")),
                "the job's phases are the steps fetch, parse, validate, store: " + steps);
        Demo.check(ordered[0], "forEachSpan visits the steps in start order");
        Demo.check(runtime.contains("s (fetch)") && runtime.contains("s (parse)") && runtime.contains("s (validate)")
                        && runtime.contains("s (store)"),
                "Runtime prints each step under its name: " + runtime);
        Demo.check(serverTiming.startsWith("fetch;dur=") && serverTiming.contains(", parse;dur=")
                        && serverTiming.contains(", validate;dur=") && serverTiming.contains(", store;dur=")
                        && serverTiming.contains(", total;dur="),
                "Server-Timing lists the same steps by name, then the total: " + serverTiming);
        Demo.check(log.size() == 1 && log.get(0).startsWith("import: ") && log.get(0).contains("s (parse)"),
                "the printer logged one line, prefixed import: " + log);

        Demo.check(Demo.count(t, v -> (v.name() == DOWNLOAD || v.name() == UNPACK) && v.parent() == 0) == 2,
                "download and unpack, opened during the fetch phase, are children of the job");
        Demo.check(Demo.count(t, v -> v.name() == WRITE && v.parent() == 0) == 3,
                "the three write spans, opened during the store phase, are children of the job");
        Demo.check(Demo.count(t, v -> v.name() == VALIDATE && v.phase()) == 1, "validate is recorded as a phase");
        Demo.check(Demo.count(t, v -> v.id() == 0 && v.attributes() == 1
                        && v.attributeKey(0) == ROWS && v.longAttribute(0) == 1_200) == 1,
                "set put rows=1200 on the job");

        int check = Demo.id(t, CHECKSUM);
        Demo.check(Demo.count(t, v -> v.id() == check && v.parent() == 0
                        && v.durationNanos() >= checksum.hashed - checksum.started) == 1,
                "checksum is a child of the job and lasts at least as long as the library measured");
        Demo.check(Demo.count(t, v -> v.name() == READ || v.name() == HASH) == 0
                        && t.total(READ).count() == 1 && t.total(READ).sum() == checksum.read - checksum.started
                        && t.total(HASH).count() == 1 && t.total(HASH).sum() == checksum.hashed - checksum.read,
                "the library's read and hash times are in the totals, as it measured them, and drawn nowhere");

        int archive = Demo.id(t, UNNAMED);
        Demo.check(archive > 0 && Demo.count(t, v -> v.parent() == archive && v.phase()) == 2
                        && Demo.count(t, v -> v.parent() == archive && (v.name() == COMPRESS || v.name() == COPY)) == 2,
                "the unnamed span has the empty name and two phases, compress and copy, to label it");
        Demo.check(t.total(COMPRESS).count() == 1 && t.total(STORE).count() == 1,
                "phases count towards the totals of their names");
    }

    /** Download the file: it opens a trace of its own, a nested Trace Block under whatever span its caller has open. */
    static void download() {
        try (Tempo.Trace d = Tempo.trace(DOWNLOAD)) {
            Demo.io(15);
            d.set(BYTES, 48_213);
        }
    }

    /** Stands in for a library that times itself with {@code System.nanoTime()} and keeps the readings. */
    static final class Checksum {
        long started, read, hashed;

        void verify() {
            started = System.nanoTime();
            Demo.io(2);         // read the file
            read = System.nanoTime();
            Demo.cpu(1_000);    // hash it
            hashed = System.nanoTime();
        }
    }
}
