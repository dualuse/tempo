package io.github.dualuse.tempo.demo.medium;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.Arrays;
import java.util.Locale;

/**
 * A search service that traces every request in production with a small budget, and draws more for a
 * request that asks for it: {@code tempo=1} gets a budget of 64 records instead of 24. Every
 * span is timed and counts in the totals of its name; the budget only decides how many are drawn one by
 * one. The filter in front of the handler picks the budget before it starts the trace, and the same
 * handler serves both requests.
 *
 * <p>It shows {@code Options.budget}, spans drawn first come, first served while the budget lasts, a hot
 * loop of 5,000 {@code score} spans of which those past the budget are cut off, {@code encode}, opened
 * after that, cut off too, and {@code t.total(score)}, which counts every score whatever the trace drew.
 * The hot loop uses a {@code Tempo.name} constant, which needs no lookup per span.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=BudgetAndFolding                     both requests, then the coarse response
 * ./gradlew -q demo -Pdemo=BudgetAndFolding | tools/tempo --tree   or --agg, or open the printed Tempo-Link
 * </pre>
 *
 * Look for: the header size of each request in the story, the first few {@code score} rows and no more,
 * no {@code encode}, {@code x=} in the header with the number cut off (its second part, dropped), and
 * {@code p99} on {@code rank}, which a request without opt-in does not compute.
 */
@SuppressWarnings("try") // blocks that only time their work never name the span; see src/demo/README.md
public final class BudgetAndFolding {
    private BudgetAndFolding() {
    }

    static final Tempo.Name SEARCH = Tempo.name("GET /search"), PARSE = Tempo.name("parse"),
            LOAD = Tempo.name("load"), FETCH = Tempo.name("fetch"), DECODE = Tempo.name("decode"),
            RANK = Tempo.name("rank"), SCORE = Tempo.name("score"), ENCODE = Tempo.name("encode"),
            TERMS = Tempo.name("terms"), SHARD = Tempo.name("shard"), CANDIDATES = Tempo.name("candidates"),
            P99 = Tempo.name("p99");

    static final int SHARDS = 3, ITERATIONS = 5_000;

    // How many spans and tasks a trace draws one by one; past that spans are cut off. The default is 512, more
    // than a header of 3,000 bytes holds; a small budget for every request, a larger one on request.
    static final int COARSE = 24, DETAILED = 64;

    public static void main(String[] args) throws Exception {
        Tempo.Trace coarse = serve("q=desk+lamp");
        Tempo.Trace detailed = serve("q=desk+lamp&tempo=1");

        String thread = Thread.currentThread().getName();
        for (Tempo.Trace t : new Tempo.Trace[] {coarse, detailed}) {
            Demo.check(Demo.count(t, v -> !thread.equals(v.thread()) || v.misuse() || v.healed()) == 0,
                    "every span ran on " + thread + " and was used correctly");
            Tempo.Total score = t.total(SCORE);
            Demo.check(score.count() == ITERATIONS && score.mean() == score.sum() / ITERATIONS
                            && score.min() <= score.mean() && score.mean() <= score.max(),
                    "total(score) counts all " + ITERATIONS + " scores, drawn or cut off, and its mean is their sum over their count");
        }
        checkCutOff(coarse, COARSE);
        checkCutOff(detailed, DETAILED);
        Demo.check(Demo.count(coarse, FETCH) == SHARDS && Demo.count(coarse, DECODE) == SHARDS,
                "the spans before the hot loop fit the small budget: a fetch and a decode per shard");
        Demo.check(Demo.dropped(coarse.toHeader()) == cutOff(coarse), "x= in the coarse header counts every span cut off as dropped");
        Demo.check(rankHas(coarse, CANDIDATES) && !rankHas(coarse, P99), "coarse: rank has candidates, but p99 was not computed");
        Demo.check(rankHas(detailed, P99), "detailed: rank has p99");
        Demo.check(coarse.toHeader().length() < detailed.toHeader().length(), "the small budget makes the smaller header");

        Demo.say("Two requests through the same handler (Tempo-Timing bytes, records, score rows, cut off):");
        story("q=desk+lamp          ", coarse);
        story("q=desk+lamp&tempo=1  ", detailed);
        Demo.say("The budget caps the rows, first come, first served: encode comes after the hot loop and is cut off in both.");
        Demo.say(String.format(Locale.ROOT, "Both traces count all %d scores, drawn or not: mean %.1f us (coarse), %.1f us (detailed).",
                ITERATIONS, coarse.total(SCORE).mean() / 1e3, detailed.total(SCORE).mean() / 1e3));

        Demo.say("The response to the coarse request:");
        Demo.respond(coarse);
    }

    /** The filter in front of every handler: it picks the budget, then starts the trace. */
    static Tempo.Trace serve(String query) {
        boolean detail = "1".equals(param(query, "tempo")); // a real service honours it for trusted callers only
        Tempo.Trace t = Tempo.trace(SEARCH, Tempo.Options.DEFAULTS.strict(true).budget(detail ? DETAILED : COARSE));
        try (t) {
            search(query, detail);
        }
        return t;
    }

    /** The handler. Nothing in it depends on the budget except the p99, which only a request that opted in pays for. */
    static void search(String query, boolean detail) {
        try (Tempo.Span p = Tempo.span(PARSE)) {
            Demo.cpu(200);
            p.set(TERMS, param(query, "q").split("\\+").length);
        }

        Tempo.run(LOAD, () -> {
            for (int shard = 0; shard < SHARDS; shard++) {
                try (Tempo.Span f = Tempo.span(FETCH)) {
                    f.set(SHARD, shard);
                    Demo.io(2);
                    try (Tempo.Span d = Tempo.span(DECODE)) {
                        Demo.cpu(100);
                    }
                }
            }
        });

        int[] scores = new int[ITERATIONS];
        try (Tempo.Span r = Tempo.span(RANK)) {
            for (int i = 0; i < ITERATIONS; i++) {
                // A hot loop: within the budget each score is a row, past it each is cut off, in the totals only.
                // SCORE is a Tempo.name constant, so the loop looks nothing up.
                try (Tempo.Span sc = Tempo.span(SCORE)) {
                    scores[i] = (int) Long.remainderUnsigned(Demo.cpu(1), 1000);
                }
            }
            r.set(CANDIDATES, ITERATIONS);
            // Sorting 5,000 scores is work done only for an attribute: a request without opt-in skips it.
            if (detail) r.set(P99, p99(scores));
        }

        Tempo.run(ENCODE, () -> Demo.cpu(150));
    }

    // ------------------------------------------------------------------ reading the traces back

    /** The budget's rows, the rest of the score loop and encode cut off: in the totals, not drawn. */
    private static void checkCutOff(Tempo.Trace t, int budget) {
        int rootId = 0;
        long[] rows = {0}, scoreRows = {0}, aggregates = {0};
        t.forEachSpan(v -> {
            if (v.id() != rootId) rows[0]++;
            if (v.aggregate()) aggregates[0]++;
            if (v.name() == SCORE) scoreRows[0]++;
        });
        String which = budget == COARSE ? "coarse: " : "detailed: ";
        Demo.check(rows[0] == budget, which + "exactly the budget of " + budget + " spans are rows under the root");
        Demo.check(aggregates[0] == 0, which + "spans past the budget leave no summary row");
        Demo.check(t.total(SCORE).count() == ITERATIONS && scoreRows[0] < ITERATIONS,
                which + "the totals count all " + ITERATIONS + " scores, the rows fewer");
        Demo.check(Demo.count(t, ENCODE) == 0 && t.total(ENCODE).count() == 1, which + "encode, past the budget, is cut off and counted");
    }

    /** Spans cut off past the budget: the scores and encodes the totals count but the trace does not draw. */
    private static long cutOff(Tempo.Trace t) {
        return t.total(SCORE).count() - Demo.count(t, SCORE) + t.total(ENCODE).count() - Demo.count(t, ENCODE);
    }

    private static void story(String query, Tempo.Trace t) {
        String header = t.toHeader();
        Demo.say(String.format(Locale.ROOT, "  %s %5d bytes %4d records %3d score rows %5d cut off", query,
                header.length(), Demo.count(t, v -> true), Demo.count(t, SCORE), cutOff(t)));
    }

    private static boolean rankHas(Tempo.Trace t, Tempo.Name key) {
        return Demo.count(t, v -> {
            if (v.name() != RANK) return false;
            for (int i = 0; i < v.attributes(); i++) if (v.attributeKey(i) == key) return true;
            return false;
        }) == 1;
    }

    private static int p99(int[] scores) {
        int[] sorted = scores.clone();
        Arrays.sort(sorted);
        return sorted[sorted.length * 99 / 100];
    }

    private static String param(String query, String key) {
        for (String kv : query.split("&")) if (kv.startsWith(key + "=")) return kv.substring(key.length() + 1);
        return null;
    }
}
