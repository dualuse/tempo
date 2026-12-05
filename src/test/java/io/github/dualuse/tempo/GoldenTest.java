package io.github.dualuse.tempo;

import io.github.dualuse.tempo.Tempo.Task;
import io.github.dualuse.tempo.Tempo.Name;
import io.github.dualuse.tempo.Tempo.Options;
import io.github.dualuse.tempo.Tempo.Span;
import io.github.dualuse.tempo.Tempo.Trace;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * The vectors of {@code testdata/}: the test-only {@link WireDecoder} decodes every golden vector to its
 * JSON and rejects every invalid one with its code; and each canonical vector is recorded through the
 * public API on a fake clock and rendered by {@link Trace#toHeader()}, byte for byte.
 *
 * <p>Seven canonical vectors are wire-only (testdata/README.md): they describe traces the recorder cannot
 * produce by design. For four of them the test asserts the closest trace it can record instead, given below as
 * a header value that {@code tools/tempo_ref.py} encodes from the vector's JSON with the stated changes,
 * so the expectation does not come from the encoder under test. The reasons, all from the recording
 * model: a thread records one stack, so it cannot start a span while an earlier sibling is open on it; a
 * lane holds 35 open spans; and work reaches another thread only through a handoff, which always carries
 * its queue wait. The other three are decode-only: {@code aggregates}, {@code live-and-folded} and {@code
 * search-example} hold aggregates the recorder does not write (a span or task past the limit is cut off;
 * aggregates come from the ladder only), so only the decoders check them. The scenario of {@code
 * search-example} is recorded within the limit instead, and checked against {@code tools/tempo_ref.py}.
 */
class GoldenTest {

    @AfterEach
    void noTraceLeftOnThread() {
        TempoTest.assertNothingLeftOpen();
    }

    static final Path DATA = Paths.get(System.getProperty("tempo.testdata", "testdata"));

    static String read(String path) {
        try {
            return new String(Files.readAllBytes(DATA.resolve(path)), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static String golden(String name) {
        return read("golden/" + name + ".header").trim();
    }

    // ---- the decoder against every vector ---------------------------------------------------------

    @TestFactory
    Stream<DynamicTest> decoderMatchesEveryGoldenVector() throws IOException {
        List<String> names;
        try (Stream<Path> files = Files.list(DATA.resolve("golden"))) {
            names = files.map(p -> p.getFileName().toString()).filter(f -> f.endsWith(".header"))
                    .map(f -> f.substring(0, f.length() - ".header".length())).sorted().collect(Collectors.toList());
        }
        assertEquals(24, names.size(), "golden vectors");
        return names.stream().map(n -> DynamicTest.dynamicTest(n, () -> {
            Object want = Json.parse(read("golden/" + n + ".json"));
            Map<String, Object> got = WireDecoder.decode(read("golden/" + n + ".header"));
            assertTrue(Json.same(want, got), n + ":\n" + Json.show(got) + "\nwant:\n" + Json.show(want));
        }));
    }

    @TestFactory
    Stream<DynamicTest> decoderRejectsEveryInvalidVectorWithItsCode() {
        Matcher m = Pattern.compile("^\\| `([^`]+\\.header)` \\| `(E_[A-Z]+)` \\|", Pattern.MULTILINE)
                .matcher(read("invalid/README.md"));
        List<String[]> cases = new ArrayList<>();
        while (m.find()) cases.add(new String[] {m.group(1), m.group(2)});
        assertEquals(39, cases.size(), "invalid header vectors listed");
        return cases.stream().map(c -> DynamicTest.dynamicTest(c[0], () -> {
            WireDecoder.Rejected r = assertThrows(WireDecoder.Rejected.class, () -> WireDecoder.decode(read("invalid/" + c[0])));
            assertEquals(c[1], r.code, r.getMessage());
        }));
    }

    // ---- the encoder against the canonical vectors ------------------------------------------------

    static final Name SEARCH = Tempo.name("search"), GET_SEARCH = Tempo.name("GET /search"), DECODE = Tempo.name("decode"),
            DESCRIBE = Tempo.name("describe"), FINGERPRINT = Tempo.name("fingerprint"), INDEX = Tempo.name("index"),
            RERANK = Tempo.name("rerank"), LOAD = Tempo.name("load"), MATCH = Tempo.name("match"),
            ENCODE = Tempo.name("encode"), INFER = Tempo.name("infer"), AWAIT = Tempo.name("await"),
            JOIN = Tempo.name("join"), SCORE = Tempo.name("score"), DEFLATE = Tempo.name("deflate"),
            K = Tempo.name("k"), BYTES = Tempo.name("bytes");

    /**
     * A recording on named threads, one per entry of the vector's thread table, against a fake clock set
     * in microseconds before each step. Steps run one at a time, each on its thread; the CPU clock is one
     * value the script sets ({@code -1}: not measured), the wall clock the vector's {@code wall}.
     */
    static final class Script implements AutoCloseable {
        final TempoTest.Clock clock = new TempoTest.Clock();
        final long base = clock.t, wall;
        final String vector; // null for a recording of no vector
        final ExecutorService[] threads;
        volatile long cpu = -1;

        /** The vector's threads and wall clock. */
        Script(String vector) {
            this(vector, Json.object(read("golden/" + vector + ".json")));
        }

        private Script(String vector, Map<String, Object> doc) {
            this(vector, doc.get("wall") == null ? 0 : (Long) doc.get("wall"), ((List<?>) doc.get("threads")).toArray(new String[0]));
        }

        Script(long wall, String... names) {
            this(null, wall, names);
        }

        private Script(String vector, long wall, String... names) {
            this.vector = vector;
            this.wall = wall;
            threads = new ExecutorService[names.length];
            for (int i = 0; i < threads.length; i++) {
                String n = names[i];
                threads[i] = Executors.newSingleThreadExecutor(r -> new Thread(r, n));
            }
        }

        Options options() {
            return new Options().clock(clock).cpuClock(() -> cpu).wallClock(() -> wall).headerBytes(1 << 16);
        }

        /** Sets the CPU clock, in microseconds; -1 reads as not measured. */
        Script cpu(long us) {
            cpu = us < 0 ? -1 : us * 1000;
            return this;
        }

        <T> T on(int thread, long us, Callable<T> step) {
            clock.t = base + us * 1000;
            return at(thread, step);
        }

        /** Runs {@code step} on its thread without setting the clock. */
        <T> T at(int thread, Callable<T> step) {
            try {
                return threads[thread].submit(step).get();
            } catch (InterruptedException | ExecutionException e) {
                throw new AssertionError("step on thread " + thread + " at " + (clock.t - base) + " ns", e);
            }
        }

        /**
         * {@link Trace#toHeader()} of the open trace on thread 0 at {@code us}; the trace's {@link
         * Trace#toLink(String)} and its snapshot render the same value.
         */
        String render(long us, Trace t) {
            return render(on(0, us, () -> new Object[] {t.toHeader(), t.toLink(Tempo.Link.DEFAULT_LINK_BASE), t.snapshot()}));
        }

        /** {@link #render(long, Trace)} of a trace that has closed, as it closed. */
        String render(long us, Kept k) {
            return render(on(0, us, () -> new Object[] {k.toHeader(), k.toLink(Tempo.Link.DEFAULT_LINK_BASE), k.snapshot()}));
        }

        private String render(Object[] r) {
            String header = (String) r[0];
            try {
                assertEquals(header, LinkTest.unpack((String) r[1], Tempo.Link.DEFAULT_LINK_BASE));
                assertEquals(header, ((Tempo.Snapshot) r[2]).toHeader());
            } catch (java.util.zip.DataFormatException e) {
                throw new AssertionError(String.valueOf(r[1]), e);
            }
            return header;
        }

        void run(int thread, long us, Runnable step) {
            on(thread, us, () -> {
                step.run();
                return null;
            });
        }

        @Override
        public void close() {
            for (ExecutorService e : threads) e.shutdown();
        }
    }

    /** Asserts the value byte for byte, and that the decoder reads it back as the vector's JSON when it is the vector. */
    static void assertHeader(String vector, String expected, String actual) {
        assertEquals(expected, actual, vector);
        if (expected.equals(golden(vector))) {
            assertTrue(Json.same(Json.parse(read("golden/" + vector + ".json")), WireDecoder.decode(actual)), vector);
        }
    }

    @Test
    void singleRoot() {
        try (Script s = new Script("single-root")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options()));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            s.run(0, 1500, t::close);
            assertHeader("single-root", golden("single-root"), s.render(1500, kept));
        }
    }

    @Test
    void attributes() {
        Name offset = Tempo.name("offset"), zero = Tempo.name("zero"), hits = Tempo.name("hits"),
                ratio = Tempo.name("ratio"), delta = Tempo.name("delta"), threshold = Tempo.name("threshold"),
                mean = Tempo.name("mean"), skew = Tempo.name("skew");
        try (Script s = new Script("attributes")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options()));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            s.run(0, 0, () -> root.set(K, 10).set(offset, -42).set(zero, 0));
            Span index = s.on(0, 100, () -> root.span(INDEX).set(hits, 9007199254740991L).set(ratio, 0.5).set(delta, -0.25));
            s.run(0, 4100, index::close);
            Span rerank = s.on(0, 4200, () -> root.span(RERANK)
                    .set(threshold, 0.000001).set(mean, 123456.789).set(skew, -3.141593).set(INDEX, 3));
            s.run(0, 9200, rerank::close);
            s.run(0, 10000, t::close);
            assertHeader("attributes", golden("attributes"), s.render(10000, kept));
        }
    }

    @Test
    void handoff() {
        try (Script s = new Script("handoff")) {
            Trace t = s.cpu(-1).on(0, 0, () -> Tempo.trace(SEARCH, s.options().cpu(true)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            Span describe = s.cpu(0).on(0, 50, () -> Tempo.trace(DESCRIBE)); // measured: a nested Trace Block
            Task infer1 = s.on(0, 100, () -> Here.task(INFER)), infer2 = s.on(0, 140, () -> Here.task(INFER));

            Span i1 = s.cpu(0).on(1, 220, infer1::begin);
            Span encode = s.cpu(0).on(1, 230, () -> Tempo.trace(ENCODE));
            s.cpu(990).run(1, 1230, encode::close);
            Task load = s.on(1, 1300, () -> Here.task(LOAD));
            Span l = s.cpu(0).on(2, 1330, load::begin);
            s.cpu(50).run(2, 2130, l::close);
            Task match = s.on(1, 2200, () -> Here.task(MATCH));
            s.cpu(4800).run(1, 5220, i1::close);
            Span m = s.cpu(0).on(1, 5300, match::begin); // its own thread again: a child that ends after its parent
            s.cpu(880).run(1, 6200, m::close);
            Span i2 = s.cpu(0).on(1, 6240, infer2::begin);
            s.cpu(5900).run(1, 12240, i2::close);

            Span fingerprint = s.on(0, 11500, () -> describe.span(FINGERPRINT));
            s.run(0, 14000, fingerprint::close);
            s.cpu(1200).run(0, 30050, describe::close);
            Span rerank = s.on(0, 30100, () -> root.span(RERANK));
            Task load2 = s.on(0, 30110, () -> Here.task(LOAD));
            Span l2 = s.cpu(0).on(2, 30110, load2::begin);
            s.cpu(300).run(2, 34110, l2::close);
            Task match2 = s.on(0, 34200, () -> Here.task(MATCH));
            Span m2 = s.cpu(0).on(1, 34207, match2::begin);
            s.cpu(2950).run(1, 37207, m2::close);
            s.run(0, 39100, rerank::close);
            s.cpu(-1).run(0, 40000, t::close);
            assertHeader("handoff", golden("handoff"), s.render(40000, kept));
        }
    }

    @Test
    void handoffNotRun() {
        try (Script s = new Script("handoff-not-run")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options().cpu(true)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span rerank = s.on(0, 1000, () -> t.span(RERANK));
            Task a = s.on(0, 1010, () -> Here.task(LOAD)), b = s.on(0, 1020, () -> Here.task(LOAD)),
                    c = s.on(0, 1030, () -> Here.task(LOAD)), d = s.on(0, 1040, () -> Here.task(LOAD));
            Span la = s.cpu(0).on(1, 1025, a::begin);
            Span lb = s.cpu(0).on(2, 1040, b::begin);
            s.cpu(150).run(2, 4040, lb::close);
            s.cpu(200).run(1, 5025, la::close);
            Span ld = s.cpu(0).on(1, 5040, () -> d.begin().flag(Tempo.CANCELLED)); // cancelled while running, as a cancelled future marks it
            s.cpu(100).run(1, 7540, ld::close);
            Task e = s.on(0, 5100, () -> Here.task(MATCH));
            Span me = s.cpu(0).on(3, 5140, e::begin);
            s.cpu(5900).run(3, 11140, me::close);
            s.on(0, 8100, () -> Here.task(MATCH)); // never started
            s.cpu(-1).run(0, 9030, c::cancel);           // cancelled before it started
            s.run(0, 28000, rerank::close);
            Span encode = s.on(0, 28100, () -> t.span(ENCODE));
            s.run(0, 29600, encode::close);
            s.run(0, 30000, t::close);
            assertHeader("handoff-not-run", golden("handoff-not-run"), s.render(30000, kept));
        }
    }

    /** Closest: the two cross-thread children without a handoff become handoffs with no queue wait ({@code ~0}). */
    @Test
    void names() {
        String closest = "v1;w=mwevdy38;T=pool_1-worker:%C3%96lm%C3%BChle-2:io%5F3;N=GET_%2Fsearch:Gr%C3%B6%C3%9Fe:"
                + "%E6%97%A5%E6%9C%AC%E8%AA%9E:%F0%9F%9A%80_launch:%3F:a.b-c:100%25:x%3Ay%3Bz%2Fw%3Dv:snake%5Fcase:bytes_read;"
                + "S=00.0.6y0:9=512:8=1/11.a.rs/12.ua.rs@1~0/13.uk.rs@2~0/14.uk.2s/15.2s.2s/16.2s.2s/17.2s.2s/18.2s.2s;e=9";
        Name snake = Tempo.name("snake_case");
        try (Script s = new Script("names")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(GET_SEARCH, s.options().cpu(false)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            s.run(0, 0, () -> root.set(Tempo.name("bytes read"), 512).set(snake, 1));
            Span grosse = s.on(0, 10, () -> root.span(Tempo.name("Größe")));
            s.run(0, 1010, grosse::close);
            Task h1 = s.on(0, 1100, () -> Here.task(Tempo.name("日本語")));
            Span w1 = s.on(1, 1100, h1::begin);
            s.run(1, 2100, w1::close);
            Task h2 = s.on(0, 2200, () -> Here.task(Tempo.name("🚀 launch")));
            Span w2 = s.on(2, 2200, h2::begin);
            s.run(2, 3200, w2::close);
            String[] small = {"?", "a.b-c", "100%", "x:y;z/w=v", "snake_case"};
            for (int i = 0; i < small.length; i++) {
                Name n = Tempo.name(small[i]);
                Span x = s.on(0, 3300 + 100 * i, () -> root.span(n));
                s.run(0, 3400 + 100 * i, x::close);
            }
            s.run(0, 9000, t::close);
            assertHeader("names", closest, s.render(9000, kept));
        }
    }

    /**
     * Closest: cross-thread children are handoffs ({@code ~0}); the second {@code infer} is submitted at
     * 4150 with a queue wait of 100, before the first opens, because a thread cannot open a sibling of a
     * span it still has open: submitted at 4250 it would be a child of the first {@code infer}.
     */
    @Test
    void threads() {
        String closest = "v1;w=mwevdy32;T=http-1:worker:worker:io-2;N=search:decode:describe:infer:load:encode:index:match;"
                + "S=00.0.12kw/11.a.334/12.35m.ffk@1~0/23.1e.ccg@2~2s/34.6y.p0@3~0/23.1e.bko/35.2s.1jk@0~0/16.fic.jag"
                + "/24.2s.7ps@3~0/27.7sk.asw;e=a";
        try (Script s = new Script("threads")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options().cpu(false)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            Span decode = s.on(0, 10, () -> root.span(DECODE));
            s.run(0, 4010, decode::close);
            Task hd = s.on(0, 4100, () -> Here.task(DESCRIBE));
            Span d = s.on(1, 4100, hd::begin);
            Task hi = s.on(1, 4150, () -> Here.task(INFER));
            Span i1 = s.on(1, 4200, () -> d.span(INFER));
            Span i2 = s.on(2, 4250, hi::begin);
            Task he = s.on(1, 4300, () -> Here.task(ENCODE));
            Span e = s.on(0, 4300, he::begin); // back on the request thread, which is inside the trace
            Task hl = s.on(2, 4400, () -> Here.task(LOAD));
            Span l = s.on(3, 4400, hl::begin);
            s.run(3, 5300, l::close);
            s.run(0, 6300, e::close);
            s.run(1, 19200, i1::close);
            s.run(2, 20250, i2::close);
            s.run(1, 24100, d::close);
            Span index = s.on(0, 24200, () -> root.span(INDEX));
            Task hl2 = s.on(0, 24300, () -> Here.task(LOAD));
            Span l2 = s.on(3, 24300, hl2::begin);
            s.run(3, 34300, l2::close);
            Span match = s.on(0, 34400, () -> index.span(MATCH));
            s.run(0, 48400, match::close);
            s.run(0, 49200, index::close);
            s.run(0, 50000, t::close);
            assertHeader("threads", closest, s.render(50000, kept));
        }
    }

    /**
     * Phases on the wire, records with {@code ^p}: phases of the root and a child that crosses their
     * boundary; phases of a task on a pool thread; an unnamed span labelled only by its phases (the empty
     * name); a phase named after the fact; a span with two phases between two other phases of the root; and
     * a phase that a {@code done} naming another one ended ({@code ^mp}). The vector {@code phases} also has
     * an attribute ({@code rows}) and a failure on a phase, which the API no longer writes ({@code phase}
     * returns its span, and there is no phase handle): this test leaves those two out and checks the rest of
     * the vector, which stays the format's contract as it is (the decoders still read all of it).
     */
    @Test
    void phases() {
        Name batch = Tempo.name("PUT /batch"), parse = Tempo.name("parse"), read = Tempo.name("read"),
                store = Tempo.name("store"), flush = Tempo.name("flush"), compress = Tempo.name("compress"),
                write = Tempo.name("write"), open = Tempo.name("open"), copy = Tempo.name("copy"),
                verify = Tempo.name("verify"), replay = Tempo.name("replay"), fetch = Tempo.name("fetch"),
                apply = Tempo.name("apply"), check = Tempo.name("check"), seal = Tempo.name("seal");
        try (Script s = new Script("phases")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(batch, s.options().cpu(false)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            s.run(0, 100, () -> root.phase(parse));                    // the vector's phase attribute: left out
            Span r = s.on(0, 150, () -> root.span(read));
            s.run(0, 600, () -> root.phase(store));                     // read crosses this boundary
            s.run(0, 900, r::close);
            Task h = s.on(0, 950, () -> Here.task(flush));
            Span w = s.on(1, 1000, h::begin);
            s.run(1, 1000, () -> w.phase(compress));
            s.run(1, 1500, () -> w.phase(write));
            s.run(0, 1800, root::done);
            Span u = s.on(0, 1900, () -> root.span(""));
            s.run(0, 1900, () -> u.phase(open));
            s.run(0, 2000, () -> u.phase(copy));                       // the vector's failed phase: left out
            s.run(0, 2400, u::close);
            s.run(1, 2600, w::close);
            s.run(0, 2700, () -> root.done(verify));                    // from the last boundary, 1800
            Span rp = s.on(0, 2750, () -> root.span(replay));
            s.run(0, 2750, () -> rp.phase(fetch));
            s.run(0, 2780, () -> rp.phase(apply));
            s.run(0, 2790, rp::close);
            s.run(0, 2850, () -> root.phase(check));
            s.run(0, 2900, () -> root.done(seal));                      // another phase is open: misuse
            s.run(0, 3000, t::close);
            String phases = "v1;w=mwevdy54;T=http-3:pool-1;N=PUT_%2Fbatch:parse:read:store:flush:compress:write:verify::"
                    + "open:copy:replay:fetch:apply:check;S=00.0.2bc/11.2s.dw^p/12.1e.ku/13.ci.xc^p/14.9q.18g@1~1e"
                    + "/25.1e.dw^p/26.dw.uk^p/17.nm.p0^p/18.2s.dw/29.0.2s^p/2a.2s.b4^p/1b.nm.14/2c.0.u^p/2d.u.a^p/1e.2s.1e^mp;e=f";
            assertHeader("phases", phases, s.render(3000, kept));
            assertEquals(golden("phases").replace(":rows;S=", ";S=").replace("^p:f=1200/", "^p/").replace("^fp/", "^p/"),
                    phases); // the vector, its phase attribute (and the name of its key) and its failed phase left out
            WireDecoder.decode(phases);
            assertEquals(1, s.on(0, 3000, t::misuses));
        }
    }

    /**
     * Closest: a lane holds 35 open spans (depths 0 to 34), so {@code level-35} is a phase of {@code
     * level-34}, named after the fact, which starts where its span does (331, not 338) and is a phase on
     * the wire. And {@code level-3} with its subtree ends 1180 earlier, before its sibling {@code rerank}
     * starts: one thread, one stack.
     */
    @Test
    void deepNesting() {
        String closest = "v1;w=mwevdy31;T=http-1;N=search:describe:level-2:level-3:level-4:level-5:level-6:level-7:level-8:"
                + "level-9:level-10:level-11:level-12:level-13:level-14:level-15:level-16:level-17:level-18:level-19:level-20:"
                + "level-21:level-22:level-23:level-24:level-25:level-26:level-27:level-28:level-29:level-30:level-31:level-32:"
                + "level-33:level-34:level-35:rerank:match:encode:deflate;S=00.0.1xg0/11.2s.1pq8/22.7.1ppo/33.7.1osc/44.7.1ors"
                + "/55.7.1or8/66.7.1oqo/77.7.1oq4/88.7.1opk/99.7.1op0/aa.7.1oog/bb.7.1onw/cc.7.1onc/dd.7.1oms/ee.7.1om8"
                + "/ff.7.1olo/gg.7.1ol4/hh.7.1okk/ii.7.1ok0/jj.7.1ojg/kk.7.1oiw/ll.7.1oic/mm.7.1ohs/nn.7.1oh8/oo.7.1ogo"
                + "/pp.7.1og4/qq.7.1ofk/rr.7.1of0/ss.7.1oeg/tt.7.1odw/uu.7.1odc/vv.7.1ocs/ww.7.1oc8/xx.7.1obo/yy.7.1ob4"
                + "/zz.0.1oak^p/310.1osw.1e/411.5.k/411.p.a/112.1tic.2bc/213.a.28k;e=15";
        try (Script s = new Script("deep-nesting")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options()));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span[] level = new Span[35];
            level[0] = t;
            level[1] = s.on(0, 100, () -> level[0].span(DESCRIBE));
            for (int k = 2; k <= 34; k++) {
                int at = k;
                level[k] = s.on(0, 100 + 7 * (k - 1), () -> level[at - 1].span(Tempo.name("level-" + at)));
            }
            s.run(0, 331 + 79320 - 1180, () -> level[34].done(Tempo.name("level-35")));
            for (int k = 34; k >= 3; k--) s.run(0, 100 + 7 * (k - 1) + 80000 - 20 * (k - 1) - 1180, level[k]::close);
            Span rerank = s.on(0, 78914, () -> level[2].span(RERANK));
            Span m1 = s.on(0, 78919, () -> rerank.span(MATCH));
            s.run(0, 78939, m1::close);
            Span m2 = s.on(0, 78944, () -> rerank.span(MATCH));
            s.run(0, 78954, m2::close);
            s.run(0, 78964, rerank::close);
            s.run(0, 80087, level[2]::close);
            s.run(0, 80100, level[1]::close);
            Span encode = s.on(0, 85000, () -> level[0].span(ENCODE));
            Span deflate = s.on(0, 85010, () -> encode.span(DEFLATE));
            s.run(0, 87910, deflate::close);
            s.run(0, 88000, encode::close);
            s.run(0, 90000, t::close);
            assertHeader("deep-nesting", closest, s.render(90000, kept));
        }
    }

    /**
     * Closest: {@code rerank} stays open until the render, and while it is open on the request thread
     * nothing new can be a child of the root there. So the two zero-length misuse entries come before
     * it, healed at once: {@code describe} when the failed {@code decode} opens beside it, and that
     * {@code decode} when {@code rerank} opens.
     */
    @Test
    void failedOpen() {
        String closest = "v1;w=mwevdy35;l=0.1;T=http-9:io-4;N=search:decode:index:await:describe:rerank:load:join;"
                + "S=00.0.1b2g^o/11.u.1jk^f/12.1li.99c/23.1e.93s^w/14.9c4.0^m/11.0.0^fm/15.0.1040^o/26.2s.zzk@1~1o^o"
                + "/27.2s.zyg^ow;e=9";
        try (Script s = new Script("failed-open")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options().cpu(false)));
            Span root = t;
            Span decode = s.on(0, 30, () -> root.span(DECODE).fail());
            s.run(0, 2030, decode::close);
            Span index = s.on(0, 2100, () -> root.span(INDEX));
            Span await = s.on(0, 2150, () -> index.span(AWAIT).waiting());
            s.run(0, 13950, await::close);
            s.run(0, 14100, index::close);
            s.run(0, 14200, () -> root.span(DESCRIBE));
            s.run(0, 14200, () -> root.span(DECODE).fail()); // heals describe
            Span rerank = s.on(0, 14200, () -> root.span(RERANK)); // heals decode
            Task h = s.on(0, 14300, () -> Here.task(LOAD));
            Span load = s.on(1, 14360, h::begin);
            s.run(0, 14400, () -> rerank.span(JOIN).waiting());
            assertHeader("failed-open", closest, s.render(61000, t));
            s.run(1, 61000, load::close);
            s.run(0, 61000, t::close);
        }
    }

    /**
     * The scenario of the worked example of FORMAT.md §10, recorded within the limit, so every task is a
     * record of its own: 83 records, 1,538 bytes. {@code fingerprint} is a child of the root submitted while
     * {@code describe} runs: a thread submits under its innermost open span, so the script ends {@code
     * describe} first and then submits at the earlier time on the fake clock. Then 36 {@code load} tasks one
     * after another on {@code io-1}, and 36 {@code match} tasks spread over {@code cpu-1} and {@code cpu-2};
     * {@code encode} is a nested Trace Block. The whole value and its fit into 415 bytes, the size of the
     * worked example, are what {@code tools/tempo_ref.py} makes of the same trace written as JSON ({@code
     * encode}, then {@code fit 415}); the fitted value, 352 bytes, folds the tasks of each name into
     * aggregates beside the slowest and the failed one, as the vector does.
     */
    @Test
    void searchExampleRecordedInFull() {
        try (Script s = new Script("search-example")) {
            Trace t = s.cpu(-1).on(0, 0, () -> Tempo.trace(GET_SEARCH, s.options().cpu(true).limit(Integer.MAX_VALUE)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            Span root = t;
            Span decode = s.on(0, 120, () -> root.span(DECODE));
            s.run(0, 8420, decode::close);
            Span describe = s.cpu(0).on(0, 8450, () -> Tempo.trace(DESCRIBE)); // measured: a nested Trace Block
            s.cpu(40100).run(0, 49650, describe::close);
            Task fingerprint = s.on(0, 8460, () -> Here.task(FINGERPRINT));
            Span f = s.cpu(0).on(1, 8770, fingerprint::begin);
            s.cpu(22000).run(1, 31670, f::close);
            Span index = s.cpu(-1).on(0, 49700, () -> root.span(INDEX).set(K, 40));
            s.run(0, 80200, index::close);
            Span rerank = s.on(0, 80250, () -> root.span(RERANK));
            Task load1 = s.on(0, 80300, () -> Here.task(LOAD)), load2 = s.on(0, 80310, () -> Here.task(LOAD)),
                    match1 = s.on(0, 86500, () -> Here.task(MATCH)), match2 = s.on(0, 94000, () -> Here.task(MATCH));
            // cpu-2 begins before io-1, so the thread table reads http-7, cpu-1, cpu-2, io-1
            Span m1 = s.cpu(0).on(1, 86520, () -> match1.begin().set(SCORE, 0.83));
            s.cpu(9350).run(1, 95920, m1::close);
            Span m2 = s.cpu(0).on(2, 94015, () -> match2.begin().set(SCORE, 0.41));
            s.cpu(8700).run(2, 102815, m2::close);
            Span l1 = s.cpu(-1).on(3, 80345, () -> load1.begin().set(BYTES, 48213));
            s.run(3, 86445, l1::close);
            Span l2 = s.on(3, 86510, () -> load2.begin().fail());
            s.run(3, 93910, l2::close);

            // load: begins every 1500 from 94440 to the slowest (4100) submitted at 124400, then every 1850
            // from 128900 to the fastest (600) at 154800; waits of 40, the last 400; CPU on the first
            for (int i = 0; i < 36; i++) {
                long begin = i <= 20 ? 94440 + 1500 * i : 128900 + 1850 * (i - 21), wait = i == 35 ? 400 : 40;
                long dur = i == 20 ? 4100 : i == 35 ? 600 : 1450;
                Task h = s.on(0, begin - wait, () -> Here.task(LOAD));
                Span l = s.cpu(i == 0 ? 0 : -1).on(3, begin, h::begin);
                s.cpu(i == 0 ? 2100 : -1).run(3, begin + dur, l::close);
            }
            // match: 18 on cpu-1 from 100400 (the slowest, 9400, submitted at 152400; the fastest, 2100,
            // last), 18 on cpu-2 from 102800 (wait 60, CPU 700 under its run time); other waits 24
            long[] cpu1 = {100424, 104424, 108424, 112424, 116424, 120424, 124424, 128424, 132424, 136424, 140424,
                    144424, 148424, 152424, 162400, 167000, 171600, 176300};
            for (int i = 0; i < 36; i++) {
                int thread = i < 18 ? 1 : 2, k = i % 18;
                long begin = thread == 1 ? cpu1[k] : k == 0 ? 102860 : 107000 + 4100 * (k - 1);
                long wait = thread == 2 && k == 0 ? 60 : 24;
                long dur = thread == 1 ? (k == 13 ? 9400 : k == 17 ? 2100 : 4000) : k == 0 ? 4100 : 4000;
                Task h = s.on(0, begin - wait, () -> Here.task(MATCH));
                Span m = s.cpu(0).on(thread, begin, h::begin);
                s.cpu(thread == 2 && k == 0 ? dur - 700 : dur).run(thread, begin + dur, m::close);
            }
            s.cpu(-1).run(0, 182050, rerank::close);
            Trace encode = s.on(0, 182100, () -> Tempo.trace(ENCODE));
            s.run(0, 184100, encode::close);
            s.run(0, 184200, t::close);
            String full = "v1;w=mwevdy2z;T=http-7:cpu-1:cpu-2:io-1;N="
                + "GET_%2Fsearch:decode:describe:fingerprint:index:rerank:load:match:encode:k:bytes:score;S="
                + "00.0.3y4o/11.3c.6ek/12.6fe.vsg*uxw/13.a.ho4@1~8m*gz4/14.vtk.nj8:9=40/15.nkm.26js/26.1e.4pg@3~19:a=48213"
                + "/26.a.5pk@3~4s8^f/27.4ry.794@1~k*77q:b=0.83/27.5sc.6sg@2~f*6po:b=0.41/26.b4.14a@3~14*1mc/26.15o.14a@3~14"
                + "/26.15o.14a@3~14/26.15o.14a@3~14/26.15o.14a@3~14/27.0.334@1~o*334/26.15o.14a@3~14/27.p0.35w@2~1o*2mg"
                + "/26.go.14a@3~14/27.rs.334@1~o*334/26.dw.14a@3~14/26.15o.14a@3~14/27.g0.334@2~o*334/26.po.14a@3~14"
                + "/27.dw.334@1~o*334/26.rs.14a@3~14/26.15o.14a@3~14/27.4w.334@2~o*334/26.10s.14a@3~14/27.0.334@1~o*334"
                + "/26.15o.14a@3~14/27.zg.334@2~o*334/26.68.14a@3~14/27.rs.334@1~o*334/26.dw.14a@3~14/26.15o.14a@3~14"
                + "/27.oc.334@2~o*334/26.hc.14a@3~14/27.dw.334@1~o*334/26.rs.14a@3~14/26.15o.14a@3~14/27.d8.334@2~o*334"
                + "/26.sg.35w@3~14/27.0.334@1~o*334/27.2dg.334@2~o*334/27.po.334@1~o*334/26.cs.14a@3~14/26.1fe.14a@3~14"
                + "/27.o2.334@2~o*334/27.mw.334@1~o*334/26.4g.14a@3~14/26.1fe.14a@3~14/27.z6.334@2~o*334/26.g8.14a@3~14"
                + "/27.3w.334@1~o*334/26.1bi.14a@3~14/27.1aa.334@2~o*334/26.54.14a@3~14/27.c8.334@1~o*334/26.136.14a@3~14"
                + "/26.1fe.14a@3~14/27.60.334@2~o*334/27.ek.334@1~o*334/26.uu.14a@3~14/26.1fe.14a@3~14/27.h4.334@2~o*334"
                + "/27.bs.334@1~o*334/26.mi.14a@3~14/26.1fe.14a@3~14/27.s8.334@2~o*334/27.90.794@1~o*794/26.e6.14a@3~14"
                + "/26.15e.go@3~b4/27.1dc.334@2~o*334/27.35w.334@2~o*334/27.1mc.334@1~o*334/27.1jk.334@2~o*334"
                + "/27.208.334@1~o*334/27.15o.334@2~o*334/27.2e4.334@1~o*334/27.rs.334@2~o*334/27.2us.1mc@1~o*1mc"
                + "/18.26l6.1jk;e=2b";
            assertEquals(full, s.render(184200, kept));
            assertEquals(1538, full.length());
            assertEquals(83, ((List<?>) WireDecoder.decode(full).get("spans")).size());
            assertEquals(0, kept.cutOff() + kept.dropped());
            String fit = "v1;w=mwevdy2z;x=22.0;T=http-7:cpu-1:io-1;N="
                + "GET_%2Fsearch:decode:describe:fingerprint:index:rerank:load:match:encode:k:score;S="
                + "00.0.3y4o/11.3c.6ek/12.6fe.vsg*uxw/13.a.ho4@1~8m*gz4/14.vtk.nj8:9=40/15.nkm.26js"
                + "/26.1e.1adg@2~1f9.b4*1mc+11.go.4pg.1ly4.0/26.a.5pk@2~4s8^f/27.4ry.794@1~k*77q:a=0.83"
                + "/27.5sc.3cog@_~pf.1o*3c28+11.1mc.794.1t4g.1928/18.26l6.1jk;e=b";
            assertEquals(fit, s.on(0, 184200, () -> kept.toHeader(415)));
            assertEquals(352, fit.length());
        }
    }

    /** The fallback: below 256 bytes there is no ladder. */
    @Test
    void fallback() {
        try (Script s = new Script("fallback")) {
            Trace t = s.on(0, 0, () -> Tempo.trace(SEARCH, s.options().headerBytes(255)));
            Kept kept = s.at(0, () -> Kept.of(t)); // read as it closed
            for (int i = 0; i < 100; i++) {
                Span x = s.on(0, 100 + 1000 * i, () -> t.span(LOAD));
                s.run(0, 600 + 1000 * i, x::close);
            }
            s.run(0, 207126, t::close);
            assertHeader("fallback", golden("fallback"), s.render(207126, kept));
            Tempo.Snapshot snap = kept.snapshot();
            String full = Tempo.Header.of(snap, 1 << 16);
            assertEquals(939, full.length());
            assertEquals(full, Tempo.Header.of(snap, 939));
            // one byte less, and the 100 children fold: 99 into an aggregate beside the first (the slowest of equals)
            assertEquals("v1;x=2r.0;T=%3F;N=search:load;S=00.0.4fti/11.2s.dw/11.rs.1270+2r.dw.dw.2404.0;e=3", Tempo.Header.of(snap, 938));
            assertEquals(golden("fallback"), Tempo.Header.of(snap, 255));
            assertEquals(golden("fallback"), Tempo.Header.of(snap, 0));
        }
    }
}
