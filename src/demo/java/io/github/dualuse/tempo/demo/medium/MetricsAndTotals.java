package io.github.dualuse.tempo.demo.medium;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.function.LongConsumer;

/**
 * A small record service whose spans also feed its metrics, the duty a hand-rolled timer class
 * often carries besides timing. Each {@code POST /records} request parses a record, dedupes it with
 * restarts, indexes it on a shard pool and persists it; a background job compacts the store in a
 * trace of its own.
 *
 * <p>It shows the ways to get durations out of a finished trace: its spans ({@code t.forEachSpan}:
 * each {@code persist} span is one sample of a histogram), totals per name ({@code t.total(name)}: the
 * {@code dedupe} tries and the {@code shard} tasks, with the tasks' queue wait, counted alike whether
 * drawn or cut off past the limit), a measurement taken elsewhere ({@code s.add} from a client library's
 * callback), rendered as an extra {@code Server-Timing} entry, and the wall time of a background job's
 * own trace ({@code t.elapsedNanos()}).
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=MetricsAndTotals                 the story, the headers, the body
 * ./gradlew -q demo -Pdemo=MetricsAndTotals | tools/tempo   the last request's trace as lanes
 * </pre>
 *
 * Look for: the trace has rows for {@code parse}, each dedupe try with its window, {@code index} (flag
 * {@code ^w}) with a {@code shard} task under it per shard, each on a {@code shard-*} thread, and the
 * two {@code persist} spans. The totals of the dedupe tries and the shard tasks are the {@code dedupe}
 * and {@code shards} fields of the body. The cache calls are not in the trace at all, only in {@code
 * t.total(..)}: the service adds them to {@code Server-Timing} itself. The histograms count every persist
 * of all three requests and the one compaction. Or open the printed {@code Tempo-Link} in a browser.
 */
public final class MetricsAndTotals {
    private MetricsAndTotals() {
    }

    // The service's metrics.
    private static final Histogram PERSIST_SECONDS = new Histogram(), COMPACT_SECONDS = new Histogram();

    static final Tempo.Name POST = Tempo.name("POST /records"), PARSE = Tempo.name("parse"),
            INDEX = Tempo.name("index"), SHARD = Tempo.name("shard"), CACHE = Tempo.name("cache"),
            BYTES = Tempo.name("bytes"), WINDOW = Tempo.name("window"),
            // Each try is timed into t.total(DEDUPE), drawn or cut off.
            DEDUPE = Tempo.name("dedupe"),
            PERSIST = Tempo.name("persist"), COMPACT = Tempo.name("compact");

    static final int RECORDS = 3, SHARDS = 4;

    public static void main(String[] args) throws Exception {
        // The shard pool, wrapped once: every submit is a shard task, counted with its queue wait.
        ExecutorService shardPool = Demo.pool("shard", 2), background = Demo.pool("compact", 1);
        ExecutorService shards = Tempo.executor(shardPool, SHARD);
        CacheClient cache = new CacheClient();
        // The histograms live as long as the process; count what this run adds.
        long persisted = PERSIST_SECONDS.count(), compacted = COMPACT_SECONDS.count();
        int persistSpans = 0;
        Handled last = null;
        for (int record = 1; record <= RECORDS; record++) {
            last = handle(record, shards, cache);
            persistSpans += last.persists.size();
        }

        // A background job has no request: it starts a trace of its own, whose wall time is one sample.
        // Its onClose reads the wall time as the trace closes.
        background.submit(() -> {
            Tempo.Trace c = Tempo.trace(COMPACT, Tempo.Options.DEFAULTS.onClose(x -> COMPACT_SECONDS.record(x.elapsedNanos() / 1e9)));
            try (c) {
                Demo.io(2);
            }
        }).get();
        Demo.shutdown(shardPool, background);

        Demo.check(PERSIST_SECONDS.count() - persisted == persistSpans,
                "the histogram took one sample per persist span, over all " + RECORDS + " traces");
        Demo.check(COMPACT_SECONDS.count() - compacted == 1, "the compaction's own trace fed the compact histogram");

        Demo.say(RECORDS + " requests handled; below is the last one, record " + last.record + ".");
        Demo.say("persist seconds (each persist span, all requests): " + PERSIST_SECONDS);
        Demo.say("compact seconds (the job's own trace):             " + COMPACT_SECONDS);
        Demo.say("this trace's persists: " + last.persists.size() + " samples");
        Demo.respond(last.runtime, last.serverTiming, last.header, last.link);
        Demo.body(last.body);
    }

    /** What one request leaves behind: the durations of its persist spans, and its response, rendered before its trace closed. */
    private static final class Handled {
        final int record;
        final List<Long> persists;
        final String runtime, serverTiming, header, link, body;

        Handled(int record, Tempo.Trace t, List<Long> persists) {
            this.record = record;
            this.persists = persists;
            runtime = t.toRuntime(3);
            serverTiming = serverTiming(t);
            header = t.toHeader();
            link = t.toLink();
            body = body(record, t);
        }
    }

    private static Handled handle(int record, ExecutorService shards, CacheClient cache) throws Exception {
        int tries = 0;
        Tempo.Trace t = Tempo.trace(POST, Tempo.Options.DEFAULTS.strict(true));
        try (t) {
            Tempo.run(PARSE, () -> Demo.cpu(200));

            // Dedupe restarts with a wider window until it can decide: each try is a row with its window
            // within the limit, and timed into t.total(DEDUPE) either way.
            for (int window = 8; ; window *= 2) {
                tries++;
                try (Tempo.Span d = Tempo.span(DEDUPE)) {
                    d.set(WINDOW, window);
                    if (decided(record, window)) break;
                }
            }

            // Shard tasks, like spans, are counted whatever the trace draws: t.total(SHARD) has their run
            // time and their queue wait.
            try (Tempo.Span index = Tempo.span(INDEX).waiting()) {
                List<Future<?>> tasks = new ArrayList<>();
                for (int shard = 0; shard < SHARDS; shard++) {
                    String key = record + "/" + shard;
                    tasks.add(shards.submit(() -> {
                        // The client times its own calls and reports them through a callback, here on the
                        // shard thread; index.add takes such a measurement on any thread.
                        cache.get(key, nanos -> index.add(CACHE, nanos));
                        Demo.cpu(300);
                    }));
                }
                for (Future<?> task : tasks) task.get();
            }

            try (Tempo.Span p = Tempo.span(PERSIST)) {      // the record
                p.set(BYTES, 400 + 100 * record);
                Demo.io(1);
            }
            try (Tempo.Span p = Tempo.span(PERSIST)) {      // its index entry
                p.set(BYTES, 64);
                Demo.io(1);
            }

            // The trace, its work done, feeds the histogram before it closes: each persist span is one sample.
            List<Long> persists = new ArrayList<>();
            t.forEachSpan(v -> {
                if (v.name() == PERSIST) persists.add(v.durationNanos());
            });
            for (long nanos : persists) PERSIST_SECONDS.record(nanos / 1e9);

            Tempo.Total dedupe = t.total(DEDUPE);
            Demo.check(Demo.count(t, v -> v.name() == DEDUPE && Demo.attribute(v, WINDOW) > 0) == tries, "each dedupe try is a row with its window");
            Demo.check(dedupe.count() == tries && tries == record + 1, "t.total(dedupe) counts every try: " + tries);
            Demo.check(Demo.count(t, PERSIST) == 2 && t.total(PERSIST).count() == 2, "two persist spans");
            Demo.check(persists.size() == 2 && persists.stream().mapToLong(Long::longValue).sum() == t.total(PERSIST).sum(),
                    "the walk saw each persist span of this trace, as its total counts them");
            Tempo.Total shard = t.total(SHARD);
            Demo.check(shard.count() == SHARDS && shard.sum() > 0 && shard.waitMax() <= shard.waitSum(),
                    "t.total(shard) counts every shard task with its run time and queue wait");
            int indexId = Demo.id(t, INDEX);
            Demo.check(Demo.count(t, v -> v.name() == SHARD && v.parent() == indexId && v.thread().startsWith("shard-")) == SHARDS,
                    "each shard task is drawn under index, on a thread of the shard pool");
            Demo.check(t.total(CACHE).count() == SHARDS, "index.add took each cache call the client measured");
            Demo.check(Demo.count(t, v -> v.name() == INDEX && v.waiting()) == 1, "index is a blocking wait");
            String header = t.toHeader();
            Demo.check(header.contains("shard") && !header.contains("cache"),
                    "a measurement taken elsewhere is not in Tempo-Timing; t.total(cache) reads it");
            return new Handled(record, t, persists);
        }
    }

    /** Stand-in for the near-duplicate search: a window of 8 << record entries is wide enough to decide. */
    private static boolean decided(int record, int window) {
        Demo.cpu(150);
        return window >= 8 << record;
    }

    /**
     * The body reports two totals: the dedupe tries (how many, their total, mean and longest time) and
     * the shard tasks (how many, their mean run time, and their queue wait in all and at most).
     */
    private static String body(int record, Tempo.Trace t) {
        Tempo.Total d = t.total(DEDUPE), s = t.total(SHARD);
        return String.format(Locale.ROOT, "{\"record\":%d,\"dedupe\":{\"tries\":%d,\"ms\":%.3f,\"meanMs\":%.3f,\"maxMs\":%.3f},"
                        + "\"shards\":{\"tasks\":%d,\"meanMs\":%.3f,\"waitMs\":%.3f,\"maxWaitMs\":%.3f}}",
                record, d.count(), ms(d.sum()), ms(d.mean()), ms(d.max()),
                s.count(), ms(s.mean()), ms(s.waitSum()), ms(s.waitMax()));
    }

    /**
     * toServerTiming() prints the labelled phases and the total. The cache calls are this service's own
     * entry, rendered from their total. Its dur is a sum over calls that ran at the same time on two
     * threads, so it can come close to the total or exceed it.
     */
    private static String serverTiming(Tempo.Trace t) {
        Tempo.Total c = t.total(CACHE);
        return t.toServerTiming()
                + String.format(Locale.ROOT, ", cache;dur=%.3f;desc=\"%d calls summed\"", ms(c.sum()), c.count());
    }

    private static double ms(long nanos) {
        return nanos / 1e6;
    }

    /** Stands in for a client library that times its own calls and reports them through a callback. */
    private static final class CacheClient {
        byte[] get(String key, LongConsumer callNanos) {
            long start = System.nanoTime();
            Demo.io(1);
            callNanos.accept(System.nanoTime() - start);
            return new byte[key.length()];
        }
    }

    /** A tiny thread-safe latency histogram, what a metrics library would provide: counts per bucket. */
    private static final class Histogram {
        private static final double[] UPPER = {0.0005, 0.001, 0.002, 0.005}; // seconds; one more bucket above
        private final AtomicLongArray counts = new AtomicLongArray(UPPER.length + 1);

        void record(double seconds) {
            int i = 0;
            while (i < UPPER.length && seconds > UPPER[i]) i++;
            counts.incrementAndGet(i);
        }

        long count() {
            long n = 0;
            for (int i = 0; i < counts.length(); i++) n += counts.get(i);
            return n;
        }

        @Override
        public String toString() {
            StringBuilder b = new StringBuilder();
            for (int i = 0; i < UPPER.length; i++) {
                b.append(String.format(Locale.ROOT, "<=%sms:%d ", UPPER[i] * 1000, counts.get(i)));
            }
            return b.append(">5.0ms:").append(counts.get(UPPER.length)).toString();
        }
    }
}
