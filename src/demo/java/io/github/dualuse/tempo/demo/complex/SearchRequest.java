package io.github.dualuse.tempo.demo.complex;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * One search request through a service with two thread pools, {@code io} for blocking reads and
 * {@code cpu} for computation. The request decodes the query, fingerprints it on {@code cpu}, asks the
 * index on {@code io} for 48 candidates, then reranks them: each candidate is loaded on {@code io}, and
 * the load hands its data to a {@code match} on {@code cpu}. The request stops as soon as it has four
 * good hits and takes back the work that has not started; one load, from cold storage, is still
 * running when the response goes out.
 *
 * <p>It shows the whole lifecycle in a service: a filter that starts every trace, with CPU time per task
 * on an opt-in ({@code tempo=1}), and times the routing before the handler; a handler handed the
 * trace's handle, which marks its phases on it; tasks from the request thread and from a pool thread (the
 * chain request → {@code io-N} → {@code cpu-N}, with a queue wait on each hop), numbers set on a task where
 * it is submitted, through {@code Tempo.executor} and as {@code Tempo.runnable}
 * task objects; blocking waits; a hot loop of spans, all of them rows within the limit; an early exit that takes
 * back every task that has not begun ({@code Task.cancel()} either wins, and the task never runs, or
 * loses to a task already running); a straggler; and the four response headers. It puts together what
 * {@code WorkerPool}, {@code LimitAndCutOff} and {@code ResponseHeaders} show one at a time.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=SearchRequest                   the story and the response
 * ./gradlew -q demo -Pdemo=SearchRequest | tools/tempo     the lanes: main, io-1..4, cpu-1..3
 * ./gradlew -q demo -Pdemo=SearchRequest | tools/tempo --tree    or --agg, --pools, --findings
 * </pre>
 *
 * Look for: {@code load} on {@code io-*} and {@code match} on {@code cpu-*}, each after its
 * queue wait ({@code ░} in the lanes, {@code ~} in the header), the matches waiting longer and longer
 * because three threads cannot keep up with the loads; {@code score} rows inside the matches, all
 * recorded, which the header's ladder folds or leaves out to fit, counted in {@code x=};
 * the tasks cancelled by the early exit ({@code ⊘}, flag {@code c}); the cold load still open
 * ({@code ▶}, flag {@code o}) on a live lane ({@code ●}). In {@code --tree}, CPU against wall time:
 * {@code match} is on CPU nearly all of its time, {@code load} hardly at all. {@code Runtime} and
 * {@code Server-Timing} list the root's phases, {@code routing} to {@code rerank}, which the lanes
 * draw on the bar of {@code GET /search}. Or open the printed {@code Tempo-Link} in a browser.
 */
@SuppressWarnings("try") // a span opened only to time its block is never named inside it; see src/demo/README.md
public final class SearchRequest {
    static final Tempo.Name SEARCH = Tempo.name("GET /search"), ROUTING = Tempo.name("routing"),
            DECODE = Tempo.name("decode"), DESCRIBE = Tempo.name("describe"), FINGERPRINT = Tempo.name("fingerprint"),
            LOOKUP = Tempo.name("lookup"), QUERY = Tempo.name("query"), RERANK = Tempo.name("rerank"),
            LOAD = Tempo.name("load"), MATCH = Tempo.name("match"), SCORE = Tempo.name("score"),
            AWAIT = Tempo.name("await");
    static final Tempo.Name CANDIDATES = Tempo.name("candidates"), QUEUED = Tempo.name("queued"),
            BYTES = Tempo.name("bytes"), COLD = Tempo.name("cold"), SIMILARITY = Tempo.name("similarity"),
            HITS = Tempo.name("hits"), CANCELLED = Tempo.name("cancelled");

    static final int CANDIDATES_FOUND = 48, WANTED = 4, FEATURES = 128;
    static final long LOAD_MS = 2, SCORE_MICROS = 50; // a match: 128 features of 50 us, over 6 ms of CPU
    static final double GOOD = 0.5;

    // One limit for the four timing headers together: proxies limit the whole header block, often to 4 or
    // 8 KB. Within it, each Tempo header keeps to a value of at most 3,500 bytes, the link compressed.
    static final int HEADER_LIMIT = 6_000, TEMPO_BYTES = 3_500;

    // The service: two pools, and the slow tier of the storage. A latch stands in for the slow read, so
    // the demo decides when it answers: after the response, every time. Two executors, made once, turn
    // every submit into a task of their name; the loads and matches are task objects made by hand, so
    // that each carries the pool's queue length at its submit.
    final ThreadPoolExecutor io = Demo.pool("io", 4), cpu = Demo.pool("cpu", 3);
    final ExecutorService fingerprints = Tempo.executor(cpu, FINGERPRINT), index = Tempo.executor(io, QUERY);
    final CountDownLatch coldStorage = new CountDownLatch(1);

    public static void main(String[] args) throws Exception {
        SearchRequest service = new SearchRequest();
        service.start();
        try {
            Response r = service.filter("q=red+lamp&tempo=1");
            check(r, Thread.currentThread().getName());
            Demo.respond(r.runtime, r.serverTiming, r.tempoTiming, r.tempoLink);

            // The cold read answers now. Its load sets bytes and closes its span in a trace that has closed:
            // a straggler, it records nothing. (It submits no match: the request stopped the fan-out.) A
            // misuse would have thrown in the task under strict, and join() would rethrow it.
            service.coldStorage.countDown();
            r.leftBehind.join();
        } finally {
            service.coldStorage.countDown();
            Demo.shutdown(service.io, service.cpu);
        }
    }

    /** What a service does before it takes traffic: start its threads. */
    void start() {
        io.prestartAllCoreThreads();
        cpu.prestartAllCoreThreads();
    }

    // ------------------------------------------------------------------ the filter and the handler

    /**
     * In front of every handler: reads the opt-in, starts the trace, times the routing, renders the
     * headers at the end.
     */
    Response filter(String query) throws Exception {
        // The options hold for the whole trace, so the opt-in is read first. With CPU time on, every task
        // begun on a pool thread measures its CPU time; the first CPU read in a JVM sets that clock up (it
        // takes milliseconds), and the trace does it as it starts, on the request thread: in the first such
        // request of a JVM it shows in the root's own time, never as a task's queue wait.
        boolean detail = query.contains("tempo=1");
        // The headers are rendered as the trace closes, in its onClose, from the trace whole at that instant.
        Response[] out = new Response[1];
        Tempo.Trace t = Tempo.trace(SEARCH, Tempo.Options.DEFAULTS.strict(true).headerBytes(TEMPO_BYTES).cpu(detail)
                .onClose(x -> render(out[0], x)));
        try (t) {
            t.phase(ROUTING); // the time before the handler
            Demo.cpu(1_000); // authenticate, match the route
            out[0] = handle(t, query);
        }
        // The cold load still runs: what it records after the close is lost, its trace's lanes retired.
        return out[0];
    }

    /** Renders the four headers of {@code r} from its trace {@code s} as it closes, and keeps what the demo checks. */
    static void render(Response r, Tempo.Trace s) {
        r.scores = s.total(SCORE).count(); // first: tasks still running add to the totals and the rows while it reads
        r.rows = Row.all(s);
        s.forEachSpan(v -> {
            if (v.phase() && v.parent() == 0) r.tops.add(v.name()); // the root's phases, in start order
        });
        r.runtime = s.toRuntime(3);
        r.serverTiming = s.toServerTiming();
        // Runtime and Server-Timing first, then the Tempo headers from what is left. The two should carry the same
        // value (FORMAT.md 9.5): toHeader() and toLink() both keep to headerBytes, so they do. If they do not
        // fit together, the response sends Tempo-Timing alone, within what is left.
        int left = HEADER_LIMIT - Demo.bytes(r.runtime) - Demo.bytes(r.serverTiming);
        String timing = s.toHeader(), link = s.toLink();
        boolean both = Demo.bytes(timing) + Demo.bytes(link) <= left;
        r.timingBytes = both ? TEMPO_BYTES : left;
        r.tempoTiming = both ? timing : s.toHeader(left);
        r.tempoLink = both ? link : null;
    }

    /**
     * The handler. Each of its steps is a phase of the request's span, a part of the {@code Runtime}
     * header. The filter opened that span and hands the handler its handle.
     */
    Response handle(Tempo.Trace request, String query) throws Exception {
        request.phase(DECODE);
        Demo.cpu(1_000);

        request.phase(DESCRIBE);

        // The task is made where it is submitted, and begins where the pool calls it. The request thread
        // blocks meanwhile, and says so: waiting() sets the join apart from run time.
        Future<Long> signature = fingerprints.submit(() -> Demo.cpu(1_500));
        try (Tempo.Span w = request.span(AWAIT).waiting()) {
            signature.get();
        }

        request.phase(LOOKUP);
        Future<int[]> found = index.submit(() -> {
            Demo.io(3);
            return candidates();
        });
        int[] ids;
        try (Tempo.Span w = request.span(AWAIT).waiting()) {
            ids = found.get();
        }
        request.set(CANDIDATES, ids.length); // a number on the request

        request.phase(RERANK);
        Rerank rerank = new Rerank();
        for (int id : ids) {
            Tempo.RunnableTask load = rerank.submit(LOAD, io, () -> load(rerank, id));
            if (load == null) continue;
            load.set(BYTES, 4_096 + id % 512); // numbers on the task, set where it is submitted
            if (id == COLD_ID) load.set(COLD, 1);
        }

        List<Integer> hits = new ArrayList<>();
        try (Tempo.Span w = request.span(AWAIT).waiting()) {
            while (hits.size() < WANTED) {
                Match m = rerank.results.poll(10, TimeUnit.SECONDS);
                if (m == null) break;
                if (m.similarity >= GOOD) hits.add(m.id);
            }
            w.set(HITS, hits.size());
        }
        int cancelled = rerank.stop(); // enough hits: take back whatever has not begun
        request.set(HITS, hits.size()).set(CANCELLED, cancelled);
        request.done();
        Demo.say("early exit at " + hits.size() + " good hits: " + cancelled + " loads and matches cancelled before they began");

        Response r = new Response();
        r.hits = hits;
        r.cancelled = cancelled;
        r.leftBehind = rerank;
        return r;
    }

    // ------------------------------------------------------------------ the tasks

    /**
     * On {@code io-N}: reads one candidate, then submits a match of its data to {@code cpu}. It runs only
     * if the early exit did not take its task back first. Its span, the root of io-N's lane, is the task's.
     */
    void load(Rerank rerank, int id) {
        if (id == COLD_ID) awaitColdStorage();
        else Demo.io(LOAD_MS);
        // Submitted inside the load: the match's parent is this load, on another thread. Its similarity is
        // known from the candidate's data, so it goes on the match's task here, at its submit.
        double similarity = (id % 10) / 10.0;
        Tempo.RunnableTask match = rerank.submit(MATCH, cpu, () -> match(rerank, id, similarity));
        if (match != null) match.set(SIMILARITY, similarity);
    }

    /**
     * On {@code cpu-N}: a hot loop of one score per feature, each a row within the limit. The task's body is
     * handed no handle, so each score is a trace of its own: a nested Trace Block of the match.
     */
    void match(Rerank rerank, int id, double similarity) {
        for (int f = 0; f < FEATURES; f++) {
            try (Tempo.Trace s = Tempo.trace(SCORE)) {
                Demo.cpu(SCORE_MICROS);
            }
        }
        rerank.results.add(new Match(id, similarity));
    }

    // ------------------------------------------------------------------ the fan-out and the early exit

    /**
     * One request's tasks on both pools, and the results it collects. Submitting and stopping share a
     * lock, so no load submits a match once the request has stopped.
     */
    static final class Rerank {
        final BlockingQueue<Match> results = new LinkedBlockingQueue<>();
        private final List<Tempo.RunnableTask> tasks = new ArrayList<>(); // guarded by this
        private boolean stopped;                                          // guarded by this

        /** Submits a task to {@code pool} under the calling thread's innermost span and returns it; null once the request has stopped. */
        synchronized Tempo.RunnableTask submit(Tempo.Name name, ThreadPoolExecutor pool, Runnable body) {
            if (stopped) return null;
            Tempo.RunnableTask task = Tempo.runnable(name, body);
            // The pool's queue length at submit: tools/tempo --pools draws it as the pool-wide signal.
            task.set(QUEUED, pool.getQueue().size());
            pool.execute(task);
            tasks.add(task); // the task is its own future
            return task;
        }

        /**
         * Stops the fan-out and cancels every task that has not begun; returns how many. The task decides
         * the race with a worker: cancel() wins only if the task has not begun, and then its body never
         * runs, even if a worker takes it right now, so the trace shows it cancelled before it began, and its
         * future is cancelled for anyone who waits on it. A lost cancel means the task is running: it is
         * left to finish. The cancelled tasks stay in the queues, where they cost a worker nothing;
         * ThreadPoolExecutor.remove would only free the slots of a bounded queue sooner, and these queues
         * are unbounded. The race is the same in an untraced request.
         */
        synchronized int stop() {
            stopped = true;
            int n = 0;
            for (Tempo.RunnableTask t : tasks) if (t.cancel()) n++;
            return n;
        }

        /** Waits for every task that was not cancelled; a misuse thrown in one (strict) surfaces here. */
        void join() throws Exception {
            List<Tempo.RunnableTask> all;
            synchronized (this) {
                all = new ArrayList<>(tasks);
            }
            for (Tempo.RunnableTask t : all) if (!t.isCancelled()) t.get(10, TimeUnit.SECONDS);
        }
    }

    static final class Match {
        final int id;
        final double similarity;

        Match(int id, double similarity) {
            this.id = id;
            this.similarity = similarity;
        }
    }

    /** The response headers, and what the demo keeps to check them. */
    static final class Response {
        List<Integer> hits;
        int cancelled;
        Rerank leftBehind;
        List<Row> rows;                                  // the trace as it closed, read as SpanViews
        long scores;                                     // its total of score
        final List<Tempo.Name> tops = new ArrayList<>(); // the root's phases
        String runtime, serverTiming, tempoTiming, tempoLink;
        int timingBytes; // what the shared limit left for Tempo-Timing
    }

    // ------------------------------------------------------------------ the stand-ins

    // The index answers with ids 100, 103, 106, ...; a match scores id % 10 / 10, so ids ending in 5 to 9
    // are good: the 3rd, 4th, 6th and 7th candidate are the first four. The first one lives in cold storage.
    static final int FIRST_ID = 100, COLD_ID = FIRST_ID;

    static int[] candidates() {
        int[] ids = new int[CANDIDATES_FOUND];
        for (int i = 0; i < ids.length; i++) ids[i] = FIRST_ID + 3 * i;
        return ids;
    }

    void awaitColdStorage() {
        try {
            coldStorage.await(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    // ------------------------------------------------------------------ what the demo claims

    static void check(Response r, String requestThread) {
        List<Row> rows = r.rows;
        Demo.check(r.hits.size() == WANTED, "the request found " + WANTED + " good hits and stopped");

        Demo.check(count(rows, v -> v.depth == 0 && requestThread.equals(v.thread)) == 1, "the root runs on " + requestThread);
        Demo.check(count(rows, v -> v.name == FINGERPRINT && v.task && v.thread.startsWith("cpu-")) == 1
                && count(rows, v -> v.name == QUERY && v.task && v.thread.startsWith("io-")) == 1,
                "fingerprint ran on cpu-*, query on io-*, each one task");
        Demo.check(count(rows, v -> v.name == AWAIT && v.waiting && requestThread.equals(v.thread)) == 3,
                "the request thread blocked three times, each wait flagged w");

        // The chain. Every task is a row of its own, the request being far within the limit.
        Demo.check(count(rows, v -> v.name == MATCH && v.task && v.ran()
                        && v.thread.startsWith("cpu-") && v.parent.name == LOAD && v.parent.thread.startsWith("io-")
                        && v.parent.parent.depth == 0 && requestThread.equals(v.parent.parent.thread)) > 0,
                "a match on cpu-* was submitted inside a load on io-*, which the request submitted");
        Demo.check(count(rows, v -> v.name == MATCH && v.task && v.wait >= 1_000_000) > 0,
                "some match waited 1 ms or more in the cpu queue: three io threads outpace three cpu threads");

        // The early exit. Cancelled before it began: a task with flag c and no run time.
        long cancelled = count(rows, v -> (v.name == LOAD || v.name == MATCH) && v.task && v.cancelled);
        Demo.check(r.cancelled > 0, "the early exit took back at least one queued task");
        // After stop() every task has begun or was taken back, so a drawn one that never began would be a
        // task taken back without its c.
        Demo.check(cancelled <= r.cancelled
                        && count(rows, v -> (v.name == LOAD || v.name == MATCH) && v.task && v.neverStarted) == 0,
                "each task taken back that is drawn shows cancelled (^c): " + cancelled + " of " + r.cancelled);
        Demo.check(count(rows, v -> v.misuse || v.healed) == 0, "no misuse, nothing healed");

        // The limit, 100,000 rows by default, is a safety net far above this request: nothing is cut off, and
        // every score span that ended is a row (those still open in a straggler are rows the totals skip).
        Demo.check(count(rows, v -> v.name == SCORE) >= r.scores,
                "within the limit nothing is cut off: every score span is a row");
        Demo.check(Demo.field(r.tempoTiming, "x") != null, "the header's ladder decides what fits and counts the rest in x=");
        int total = Demo.bytes(r.runtime) + Demo.bytes(r.serverTiming) + Demo.bytes(r.tempoTiming)
                + (r.tempoLink == null ? 0 : Demo.bytes(r.tempoLink));
        Demo.check(total <= HEADER_LIMIT, "the timing headers keep to " + HEADER_LIMIT + " bytes together: " + total);
        Demo.check(r.tempoLink != null, "Tempo-Timing and Tempo-Link fit together, carrying the same value");
        // How far down the ladder the value goes depends on how many spans the timing let in, so the loads
        // and matches may or may not survive the limit; what the ladder leaves out is always counted.
        List<String> kept = Arrays.asList(names(r.tempoTiming));
        String x = Demo.field(r.tempoTiming, "x");
        long dropped = x == null ? 0 : Long.parseLong(x.substring(x.indexOf('.') + 1), 36);
        Demo.check(kept.containsAll(List.of("describe", "lookup", "rerank")),
                "within " + TEMPO_BYTES + " bytes, the value keeps the request's own phases");
        Demo.check(kept.containsAll(List.of("load", "match")) || dropped > 0,
                "spans the ladder left out are counted as dropped in x=");

        Demo.check(count(rows, v -> v.name == LOAD && v.open && v.attr(COLD) == 1 && v.thread.startsWith("io-")) == 1,
                "the cold load was still open on io-* when the headers were rendered (^o)");
        Demo.check(count(rows, v -> v.open && requestThread.equals(v.thread)) == 0,
                "only pool threads had spans open at render: the request itself had ended");

        // The phases of the root, in order, routing first.
        List<Tempo.Name> tops = r.tops;
        Demo.check(tops.equals(List.of(ROUTING, DECODE, DESCRIBE, LOOKUP, RERANK)), "the phases are " + tops);
        Demo.check(inOrder(r.runtime, "(routing)", "(decode)", "(describe)", "(lookup)", "(rerank)"),
                "Runtime lists the phases in order: " + r.runtime);
        Demo.check(inOrder(r.serverTiming, "routing;", "decode;", "describe;", "lookup;", "rerank;", "total;"),
                "Server-Timing lists the phases in order, then the total");

        // With CPU time on, it is measured for each lane root, so each task shows what kind of work it is.
        long[] load = cpuAndWall(rows, LOAD), match = cpuAndWall(rows, MATCH);
        Demo.check(load[0] >= 0 && load[0] * 2 < load[1], "loads are mostly off CPU: they wait for I/O");
        Demo.check(match[0] > 0, "matches have their CPU time measured");
        Demo.say(String.format(Locale.ROOT, "CPU of wall time: match %d%%, load %d%%",
                100 * match[0] / Math.max(1, match[1]), 100 * load[0] / Math.max(1, load[1])));
        Demo.say("the cold load is still running (^o) as the headers are rendered; pipe this into tools/tempo");
    }

    /** CPU and wall time summed over the closed tasks of {@code name} that measured CPU. */
    static long[] cpuAndWall(List<Row> rows, Tempo.Name name) {
        long[] sum = new long[2];
        for (Row v : rows) {
            if (v.name != name || !v.task || v.open || v.cpu < 0) continue;
            sum[0] += v.cpu;
            sum[1] += v.dur;
        }
        return sum;
    }

    static boolean inOrder(String text, String... parts) {
        int at = 0;
        for (String p : parts) {
            at = text.indexOf(p, at);
            if (at < 0) return false;
        }
        return true;
    }

    /** The name table {@code N=} of a header value; these names need no escaping. */
    static String[] names(String header) {
        String n = Demo.field(header, "N");
        return n == null ? new String[0] : n.split(":");
    }

    static long count(List<Row> rows, Predicate<Row> which) {
        return rows.stream().filter(which).count();
    }

    /** A copy of one {@link Tempo.SpanView}, which the walk reuses, linked to its parent's copy. */
    static final class Row {
        Row parent;
        Tempo.Name name;
        String thread;
        int depth;
        boolean task, open, cancelled, neverStarted, waiting, misuse, healed;
        long dur, wait, cpu;
        final Map<Tempo.Name, Long> attrs = new HashMap<>();

        /** Began on a worker: neither still queued nor cancelled (a task whose cancel won never began). */
        boolean ran() {
            return !neverStarted && !cancelled;
        }

        long attr(Tempo.Name key) {
            return attrs.getOrDefault(key, -1L);
        }

        static List<Row> all(Tempo.Trace s) {
            List<Row> rows = new ArrayList<>();
            s.forEachSpan(v -> {
                Row r = new Row();
                r.parent = v.parent() < 0 ? null : rows.get(v.parent());
                r.name = v.name();
                r.thread = v.thread();
                r.depth = v.depth();
                r.task = v.handoff();
                r.open = v.open();
                r.cancelled = v.cancelled();
                r.neverStarted = v.neverStarted();
                r.waiting = v.waiting();
                r.misuse = v.misuse();
                r.healed = v.healed();
                r.dur = v.durationNanos();
                r.wait = v.waitNanos();
                r.cpu = v.cpuNanos();
                for (int i = 0; i < v.attributes(); i++) r.attrs.put(v.attributeKey(i), v.longAttribute(i));
                rows.add(r);
            });
            return rows;
        }
    }
}
