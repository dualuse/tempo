package io.github.dualuse.tempo.demo.complex;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * {@code PUT /upload} of a video-like stream of 120 frames, processed by a staged pipeline: the request
 * thread reads the body chunk by chunk and feeds two decode threads, which feed one describe thread, which
 * feeds one store thread that writes in batches of 16. Bounded queues connect the stages; when one is
 * full, its producer blocks, and that blocked put is what the trace calls backpressure.
 *
 * <p>It shows hand-written stage workers, threads of the service that take jobs from a queue of their
 * own: the request queues a task ({@code Tempo.runnable}) on each worker's queue, and the worker runs
 * it, which ends the queue wait and joins the request's trace, so each worker records one lane. The task's
 * body opens the stage's loop as a nested Trace Block of its own, which carries its frame count. It also
 * shows per-frame spans that run past the trace's limit and are cut off, counted in the totals only, end
 * of stream with poison pills, a summary for the response body built from {@code t.total(name)} (count,
 * sum, mean and slowest), a header kept to its byte limit by
 * folding at output, and backpressure as {@code waiting()} spans that show where the pipeline is
 * throttled. The header's aggregates carry count, sum, min and max. It builds on {@code WorkerPool} and
 * {@code MetricsAndTotals}.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=IngestPipeline                      the story, the response and its body
 * ./gradlew -q demo -Pdemo=IngestPipeline | tools/tempo        lanes: main, decode-1/2, describe-1, store-1
 * ./gradlew -q demo -Pdemo=IngestPipeline | tools/tempo --agg  count, sum and max per stage
 * </pre>
 *
 * Look for: {@code describe-1} busy from start to end (the slowest stage); {@code backpressure} with
 * flag {@code w} on {@code main} and on the decode threads, because the queues in front of
 * {@code describe} stay full; {@code decode}, {@code describe} and {@code store} as rows until the
 * limit is spent, the rest cut off; 8 {@code flush}es, the last one at end of
 * stream; {@code drain} on {@code main} (cut off past the limit, so in the totals only) waiting until
 * every stage has finished, so no lane is still live
 * ({@code l=}) when the response is rendered. Or open the printed Tempo-Link.
 */
@SuppressWarnings("try") // many spans here only time their block, so the block never names the span; see src/demo/README.md
public final class IngestPipeline {
    private IngestPipeline() {
    }

    static final Tempo.Name UPLOAD = Tempo.name("PUT /upload"), RECEIVE = Tempo.name("receive"),
            READ = Tempo.name("read"), DRAIN = Tempo.name("drain"),
            // one task per stage worker and upload: the span its lane hangs from
            DECODER = Tempo.name("decoder"), DESCRIBER = Tempo.name("describer"), WRITER = Tempo.name("writer"),
            // the stage's loop inside its task, a nested Trace Block that carries the frames it handled
            LOOP = Tempo.name("loop"),
            FRAMES = Tempo.name("frames"), BYTES = Tempo.name("bytes");

    // Per-frame work and the blocked puts: t.total(name) counts them whatever the trace draws, so the
    // summary in the body stays complete past the limit, where these write no rows.
    static final Tempo.Name DECODE = Tempo.name("decode"), DESCRIBE = Tempo.name("describe"),
            STORE = Tempo.name("store"), FLUSH = Tempo.name("flush"),
            BACKPRESSURE = Tempo.name("backpressure");

    static final int FRAME_COUNT = 120, QUEUE = 8, DECODERS = 2, BATCH = 16;
    // describe is the slowest stage by far (4 ms a frame against 1 ms a chunk read), so queues fill up.
    static final int READ_MS = 1, DECODE_US = 1_500, DESCRIBE_US = 4_000, STORE_US = 100, FLUSH_MS = 3;

    /**
     * Rows a trace records at most; past them spans are cut off. 120 frames make over 480 spans, so the
     * limit keeps the trace bounded however long the stream is. It still records more than a header of
     * {@link #HEADER_BYTES} can hold, so the ladder folds the header at output. Lenient: in strict mode a
     * span past the limit throws.
     */
    static final int LIMIT = 320, HEADER_BYTES = 3_000;

    /** One frame on its way through the pipeline. */
    static final class Frame {
        final int bytes;

        Frame(int bytes) {
            this.bytes = bytes;
        }
    }

    /** End of stream: a stage that takes it finishes its work, passes it on and returns. */
    static final Frame END = new Frame(0);

    /** A stage's loop for one upload, run on its worker, its spans opened on {@code loop}; returns the frames it handled. */
    interface Stage {
        int run(Tempo.Span loop) throws InterruptedException;
    }

    /** Tells a worker to stop: the service is shutting down. Made outside any trace, it records nothing. */
    static final Tempo.RunnableTask STOP = Tempo.runnable("stop", () -> { });

    /**
     * A stage worker of the service: a thread that runs the tasks queued for it, one upload's loop at a
     * time. A second upload's task would wait in the queue (its queue wait would show it).
     */
    static final class Worker {
        final BlockingQueue<Tempo.RunnableTask> jobs = new LinkedBlockingQueue<>();
        final Thread thread;

        Worker(String name) {
            thread = new Thread(this::work, name);
            thread.setDaemon(true);
            thread.start();
        }

        /**
         * Queues this upload's loop as a task. The task is made here, on the request thread, under its
         * innermost open span: that is the task's parent, and its queue wait starts now. It is also the
         * future the request waits for.
         */
        Tempo.RunnableTask submit(Tempo.Name name, Stage stage) {
            Tempo.RunnableTask job = Tempo.runnable(name, () -> loop(stage));
            jobs.add(job);
            return job;
        }

        void stop() throws InterruptedException {
            jobs.add(STOP);
            thread.join(10_000);
        }

        /**
         * Runs each task: its run ends the queue wait and opens its span on this thread, the root of this
         * worker's lane in the request's trace. A task cancelled first is skipped. The task's future
         * completes only after its span closed, so the request's trace closes with no task open.
         */
        private void work() {
            try {
                for (Tempo.RunnableTask job; (job = jobs.take()) != STOP; ) {
                    try {
                        job.run();
                    } catch (RuntimeException failed) {
                        // the body threw: its span is flagged failed, and the task's future holds the throwable
                    }
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * The body of a stage's task, on its worker: the stage's loop in a nested Trace Block of its own (the
     * body has no handle of the task's span), which carries the frames handled and, if the loop failed,
     * the failure, set while it is open.
     */
    static void loop(Stage stage) {
        try (Tempo.Trace loop = Tempo.trace(LOOP)) {
            try {
                loop.set(FRAMES, stage.run(loop));
            } catch (InterruptedException e) {
                loop.fail(); // while the span is open: after its close a call through it is stale
                Thread.currentThread().interrupt();
            }
        }
    }

    public static void main(String[] args) throws Exception {
        // Dedicated stage workers, started with the service.
        List<Worker> decoders = new ArrayList<>();
        for (int i = 1; i <= DECODERS; i++) decoders.add(new Worker("decode-" + i));
        Worker describer = new Worker("describe-1"), writer = new Worker("store-1");
        try {
            upload(decoders, describer, writer);
        } finally {
            for (Worker w : decoders) w.stop();
            describer.stop();
            writer.stop();
        }
    }

    static void upload(List<Worker> decoders, Worker describer, Worker writer) throws Exception {
        Tempo.Trace t = Tempo.trace(UPLOAD, Tempo.Options.DEFAULTS.limit(LIMIT).headerBytes(HEADER_BYTES).onClose(IngestPipeline::report));
        try (t) {
            t.set(FRAMES, FRAME_COUNT);
            BlockingQueue<Frame> toDecode = new ArrayBlockingQueue<>(QUEUE), toDescribe = new ArrayBlockingQueue<>(QUEUE),
                    toStore = new ArrayBlockingQueue<>(QUEUE);

            // Each stage worker joins the trace for this upload: one job, and so one task, per worker.
            List<Tempo.RunnableTask> stages = new ArrayList<>();
            for (Worker w : decoders) stages.add(w.submit(DECODER, loop -> decode(loop, toDecode, toDescribe)));
            stages.add(describer.submit(DESCRIBER, loop -> describe(loop, toDescribe, toStore)));
            stages.add(writer.submit(WRITER, loop -> store(loop, toStore)));

            try (Tempo.Span r = t.span(RECEIVE)) {
                long bytes = 0;
                for (int i = 0; i < FRAME_COUNT; i++) {
                    Frame f = new Frame(40_000 + i % 7 * 1_000);
                    try (Tempo.Span c = r.span(READ)) {
                        Demo.io(READ_MS); // the next chunk of the request body
                        c.set(BYTES, f.bytes);
                    }
                    bytes += f.bytes;
                    put(r, toDecode, f);
                }
                for (int i = 0; i < DECODERS; i++) put(r, toDecode, END); // one pill per decoder
                r.set(BYTES, bytes);
            }

            // The response waits for the last stage: no worker still records into this trace when it renders.
            try (Tempo.Span d = t.span(DRAIN).waiting()) {
                for (Tempo.RunnableTask j : stages) j.get();
            }
        }
    }

    /** Reads the finished trace back as it closes, while it still reads: the response and what the checks claim. */
    static void report(Tempo.Trace t) {

        // The numbers a client logs, from the totals: every frame counts, drawn as a row or cut off.
        StringBuilder body = new StringBuilder("{\"frames\":").append(FRAME_COUNT).append(",\"summary\":{");
        for (Tempo.Name n : new Tempo.Name[] {DECODE, DESCRIBE, STORE}) {
            Tempo.Total a = t.total(n);
            body.append('"').append(n).append("\":").append(stats(a)).append(',');
            Demo.say(String.format(Locale.ROOT, "%-9s %d frames, %s ms in all, %s ms mean, slowest %s ms", n, a.count(),
                    ms(a.sum()), ms(a.mean()), ms(a.max())));
        }
        Tempo.Total flushes = t.total(FLUSH), pressure = t.total(BACKPRESSURE);
        body.append("\"flush\":").append(stats(flushes)).append(",\"backpressure\":").append(stats(pressure)).append("},");
        Demo.say(String.format(Locale.ROOT, "flush     %d batches, %s ms; backpressure: %d blocked puts, %s ms",
                flushes.count(), ms(flushes.sum()), pressure.count(), ms(pressure.sum())));

        body.setLength(body.length() - 1); // the last comma
        body.append('}');

        // The response's headers are rendered from the trace itself as it closes (this runs in its onClose):
        // strings, kept after the trace is gone. The header keeps to its byte limit.
        String header = t.toHeader();

        int headerBytes = Demo.bytes(header);
        int headerSpans = Integer.parseInt(Demo.field(header, "e"), 36), recorded = Demo.count(t, v -> true);
        Demo.say("describe is the slowest stage: the queues in front of it stay full, and every full put waits");
        Demo.say("  (backpressure, flag w) on the decode threads and on main, the request thread.");
        Demo.say(String.format(Locale.ROOT, "Tempo-Timing: %d of the %d spans recorded in %d bytes, folded per stage.",
                headerSpans, recorded, headerBytes));
        Demo.respond(t.toRuntime(3), t.toServerTiming(), header, t.toLink());
        Demo.body(body);

        check(t, header, headerBytes, headerSpans, recorded);
    }

    /**
     * Hands a frame to the next stage; a put that has to wait for room is backpressure, a span under {@code
     * in}, the span the caller has open (receive on the request thread, the stage's loop on a worker).
     */
    static void put(Tempo.Span in, BlockingQueue<Frame> next, Frame f) throws InterruptedException {
        if (next.offer(f)) return;
        try (Tempo.Span b = in.span(BACKPRESSURE).waiting()) {
            next.put(f);
        }
    }

    static int decode(Tempo.Span loop, BlockingQueue<Frame> in, BlockingQueue<Frame> out) throws InterruptedException {
        int n = 0;
        for (Frame f; (f = in.take()) != END; n++) {
            try (Tempo.Span d = loop.span(DECODE)) {
                Demo.cpu(DECODE_US);
            }
            put(loop, out, f);
        }
        put(loop, out, END);
        return n;
    }

    static int describe(Tempo.Span loop, BlockingQueue<Frame> in, BlockingQueue<Frame> out) throws InterruptedException {
        int n = 0;
        for (int ends = 0; ends < DECODERS; ) { // done once every decoder has passed its pill on
            Frame f = in.take();
            if (f == END) {
                ends++;
                continue;
            }
            try (Tempo.Span d = loop.span(DESCRIBE)) {
                Demo.cpu(DESCRIBE_US);
            }
            put(loop, out, f);
            n++;
        }
        put(loop, out, END);
        return n;
    }

    static int store(Tempo.Span loop, BlockingQueue<Frame> in) throws InterruptedException {
        List<Frame> batch = new ArrayList<>(BATCH);
        int n = 0;
        for (Frame f; (f = in.take()) != END; n++) {
            try (Tempo.Span s = loop.span(STORE)) {
                Demo.cpu(STORE_US); // serialize the frame into the batch
            }
            batch.add(f);
            if (batch.size() == BATCH) flush(loop, batch);
        }
        if (!batch.isEmpty()) flush(loop, batch); // end of stream: the last, partial batch
        return n;
    }

    static void flush(Tempo.Span loop, List<Frame> batch) {
        try (Tempo.Span w = loop.span(FLUSH)) {
            Demo.io(FLUSH_MS); // one write for the whole batch
            w.set(FRAMES, batch.size());
        }
        batch.clear();
    }

    // ------------------------------------------------------------------ the claims

    static void check(Tempo.Trace t, String header, int headerBytes, int headerSpans, int recorded) {
        for (Tempo.Name n : new Tempo.Name[] {DECODE, DESCRIBE, STORE}) {
            Tempo.Total a = t.total(n);
            Demo.check(a.count() == FRAME_COUNT, n + ": total(" + n + ") counts every frame");
            Demo.check(Demo.count(t, n) <= FRAME_COUNT, n + ": at most one row per frame");
        }
        Demo.check(Demo.count(t, DECODE) + Demo.count(t, DESCRIBE) + Demo.count(t, STORE) < 3 * FRAME_COUNT,
                "past the limit, per-frame spans are cut off: fewer rows than frames, every frame in the totals");
        Demo.check(t.total(FLUSH).count() == (FRAME_COUNT + BATCH - 1) / BATCH,
                "the store writes in batches of " + BATCH + ", the last one at end of stream");

        Demo.check(Demo.count(t, v -> v.name() == DECODER && v.handoff() && v.thread().startsWith("decode-")) == DECODERS
                && Demo.count(t, v -> v.name() == DECODER && "decode-1".equals(v.thread())) == 1, "one lane per decode worker");
        Demo.check(Demo.count(t, v -> (v.name() == DECODER || v.name() == DESCRIBER || v.name() == WRITER)
                        && v.handoff() && v.parent() == 0 && v.waitNanos() >= 0) == DECODERS + 2,
                "each stage task hangs from the request's root, where it was submitted, with its queue wait");
        Demo.check(Demo.count(t, v -> v.name() == DESCRIBER && v.handoff() && "describe-1".equals(v.thread())) == 1,
                "describe runs in a lane of its own");
        Demo.check(Demo.count(t, v -> v.name() == WRITER && v.handoff() && "store-1".equals(v.thread())) == 1,
                "store runs in a lane of its own");
        Demo.check(Demo.count(t, LOOP) == DECODERS + 2 && sum(t, LOOP, FRAMES) == 3 * FRAME_COUNT,
                "each stage's loop is a nested Trace Block in its task, and their frames= add up to all frames, three stages");
        Demo.check(Demo.count(t, v -> v.name() == DECODE && (v.thread() == null || !v.thread().startsWith("decode-"))) == 0
                && Demo.count(t, v -> v.name() == DESCRIBE && !"describe-1".equals(v.thread())) == 0
                && Demo.count(t, v -> (v.name() == STORE || v.name() == FLUSH) && !"store-1".equals(v.thread())) == 0,
                "per-frame spans run on their stage's thread");

        String main = Thread.currentThread().getName();
        Demo.check(Demo.count(t, v -> v.name() == BACKPRESSURE && v.waiting() && main.equals(v.thread())) >= 1,
                "the request thread waited for room in the decode queue (backpressure)");
        Demo.check(t.total(DRAIN).count() == 1, "the response waited for the stages (drain, past the limit: in the totals only)");
        Demo.check(Demo.count(t, v -> v.open() || v.neverStarted() || v.failed()) == 0 && !header.contains(";l="),
                "every stage finished before the response was rendered: nothing open, no live lane");

        Demo.check(headerBytes <= HEADER_BYTES, "the header keeps to its byte limit");
        Demo.check(header.matches(".*;S=.*\\+.*"), "the header carries aggregates");
        Demo.check(headerSpans < recorded, "the trace records more spans than the header holds: the header folds further");
        String x = Demo.field(header, "x");
        Demo.check(x != null && Long.parseLong(x.substring(0, x.indexOf('.')), 36) > 0, "the header counts the spans it folded (x=)");
        Demo.check(Demo.dropped(header) > 0, "and, as dropped, the spans cut off past the limit");
    }

    // ------------------------------------------------------------------ small helpers

    static String stats(Tempo.Total a) {
        return String.format(Locale.ROOT, "{\"count\":%d,\"ms\":%s,\"meanMs\":%s,\"maxMs\":%s}",
                a.count(), ms(a.sum()), ms(a.mean()), ms(a.max()));
    }

    static String ms(long nanos) {
        return String.format(Locale.ROOT, "%.1f", nanos / 1e6);
    }

    /** The sum of attribute {@code key} over the spans named {@code name}. */
    static long sum(Tempo.Trace t, Tempo.Name name, Tempo.Name key) {
        long[] n = {0};
        t.forEachSpan(v -> {
            if (v.name() == name) n[0] += Math.max(0, Demo.attribute(v, key));
        });
        return n[0];
    }
}
