package io.github.dualuse.tempo.demo.medium;

import io.github.dualuse.tempo.Tempo;
import io.github.dualuse.tempo.demo.Demo;

import java.util.Arrays;
import java.util.Locale;

/**
 * A search service that traces every request with a safety net of 2,000 rows: a request draws a few hundred,
 * and only a runaway one ({@code q=*}, which scores every document) reaches it. Every span is timed and counts
 * in the totals of its name; the limit is not a sampling rate but caps what a runaway trace holds, and past it
 * spans are cut off: not drawn, but counted. How much of what was drawn a response carries is decided at
 * output: the {@code Tempo-Timing} header holds 3,000 bytes, folded to fit, and a request that asks for it
 * with {@code tempo=1} gets 16,000 bytes and a p99. The filter in front of the handler picks the options
 * before it starts the trace, and the same handler serves every request.
 *
 * <p>It shows {@code Options.limit} as a safety net, {@code Options.headerBytes}, a hot loop of {@code
 * score} spans, all of them rows within the limit, the ladder folding them into the header at output, a
 * runaway loop of 20,000 scores of which those past the limit are cut off, {@code encode}, opened after
 * that, cut off too, {@code Trace.cutOff()}, and {@code t.total(score)}, which counts every score whatever
 * the trace drew. The hot loop uses a {@code Tempo.name} constant, which needs no lookup per span.
 *
 * <pre>
 * ./gradlew -q demo -Pdemo=BudgetAndFolding                     three requests, then the first response
 * ./gradlew -q demo -Pdemo=BudgetAndFolding | tools/tempo --tree   or --agg, or open the printed Tempo-Link
 * </pre>
 *
 * Look for: the header size of each request in the story; in the response, {@code x=} with the score rows
 * the ladder folded to fit 3,000 bytes (its first part) and nothing cut off (its second part, dropped); and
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

    static final int SHARDS = 3, CANDIDATES_PER_TERM = 300, ALL_DOCUMENTS = 20_000;

    // A safety net: rows a trace holds at most. The default, 100,000, suits most services; this one knows its
    // requests draw a few hundred and sets a lower one. It is the same for every request: what a response
    // carries is decided at output, by the header's bytes.
    static final int LIMIT = 2_000, COARSE_BYTES = 3_000, DETAILED_BYTES = 16_000;

    public static void main(String[] args) throws Exception {
        Tempo.Trace coarse = serve("q=desk+lamp");
        Tempo.Trace detailed = serve("q=desk+lamp&tempo=1");
        Tempo.Trace runaway = serve("q=*");

        String thread = Thread.currentThread().getName();
        for (Tempo.Trace t : new Tempo.Trace[] {coarse, detailed, runaway}) {
            Demo.check(Demo.count(t, v -> !thread.equals(v.thread()) || v.misuse() || v.healed()) == 0,
                    "every span ran on " + thread + " and was used correctly");
            Tempo.Total score = t.total(SCORE);
            Demo.check(score.count() == candidates(t) && score.mean() == score.sum() / score.count()
                            && score.min() <= score.mean() && score.mean() <= score.max(),
                    "total(score) counts all " + score.count() + " scores, drawn or cut off, and its mean is their sum over their count");
        }
        for (Tempo.Trace t : new Tempo.Trace[] {coarse, detailed}) {
            Demo.check(t.cutOff() == 0 && Demo.count(t, SCORE) == 2 * CANDIDATES_PER_TERM && Demo.count(t, ENCODE) == 1,
                    "within the safety net nothing is cut off: every score is a row, and encode too");
        }
        String coarseHeader = coarse.toHeader(), detailedHeader = detailed.toHeader();
        Demo.check(Demo.bytes(coarseHeader) <= COARSE_BYTES && Demo.folded(coarseHeader) > 0 && Demo.dropped(coarseHeader) == 0,
                "the coarse header fits " + COARSE_BYTES + " bytes: the ladder folds score rows at output (x=), none were cut off");
        Demo.check(Demo.bytes(detailedHeader) <= DETAILED_BYTES && Demo.folded(detailedHeader) < Demo.folded(coarseHeader)
                        && coarseHeader.length() < detailedHeader.length(),
                "the detailed header, " + DETAILED_BYTES + " bytes at most, carries more of the same rows");
        checkCutOff(runaway);
        Demo.check(rankHas(coarse, CANDIDATES) && !rankHas(coarse, P99), "coarse: rank has candidates, but p99 was not computed");
        Demo.check(rankHas(detailed, P99), "detailed: rank has p99");

        Demo.say("Three requests through the same handler (Tempo-Timing bytes, folded at output, rows, score rows, cut off):");
        story("q=desk+lamp          ", coarse);
        story("q=desk+lamp&tempo=1  ", detailed);
        story("q=*                  ", runaway);
        Demo.say("The output decides what a response carries; the limit only caps the runaway, whose encode is cut off.");
        Demo.say(String.format(Locale.ROOT, "Every trace counts all its scores, drawn or not: mean %.1f us, %.1f us, %.1f us.",
                coarse.total(SCORE).mean() / 1e3, detailed.total(SCORE).mean() / 1e3, runaway.total(SCORE).mean() / 1e3));

        Demo.say("The response to the first request:");
        Demo.respond(coarse);
    }

    /** The filter in front of every handler: it picks the options, then starts the trace (lenient: strict throws past the limit). */
    static Tempo.Trace serve(String query) {
        boolean detail = "1".equals(param(query, "tempo")); // a real service honours it for trusted callers only
        Tempo.Options options = Tempo.Options.DEFAULTS.limit(LIMIT).headerBytes(detail ? DETAILED_BYTES : COARSE_BYTES);
        Tempo.Trace t = Tempo.trace(SEARCH, options);
        try (t) {
            search(query, detail);
        }
        return t;
    }

    /** The handler. Nothing in it depends on the options except the p99, which only a request that opted in pays for. */
    static void search(String query, boolean detail) {
        String[] terms = param(query, "q").split("\\+");
        try (Tempo.Span p = Tempo.span(PARSE)) {
            Demo.cpu(200);
            p.set(TERMS, terms.length);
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

        int candidates = "*".equals(terms[0]) ? ALL_DOCUMENTS : terms.length * CANDIDATES_PER_TERM;
        int[] scores = new int[candidates];
        try (Tempo.Span r = Tempo.span(RANK)) {
            for (int i = 0; i < candidates; i++) {
                // A hot loop: each score is a row while the trace is within its limit; past it, in the totals only.
                // SCORE is a Tempo.name constant, so the loop looks nothing up.
                try (Tempo.Span sc = Tempo.span(SCORE)) {
                    scores[i] = (int) Long.remainderUnsigned(Demo.cpu(1), 1000);
                }
            }
            r.set(CANDIDATES, candidates);
            // Sorting the scores is work done only for an attribute: a request without opt-in skips it.
            if (detail) r.set(P99, p99(scores));
        }

        Tempo.run(ENCODE, () -> Demo.cpu(150));
    }

    // ------------------------------------------------------------------ reading the traces back

    /** The scores the handler ran, as its rank span says. */
    private static long candidates(Tempo.Trace t) {
        return Demo.attribute(t, RANK, CANDIDATES);
    }

    /** The runaway: the limit's rows, the rest of the score loop and encode cut off: in the totals, not drawn. */
    private static void checkCutOff(Tempo.Trace t) {
        int rootId = 0;
        long[] rows = {0};
        t.forEachSpan(v -> {
            if (v.id() != rootId) rows[0]++;
        });
        Demo.check(rows[0] == LIMIT, "runaway: exactly the limit of " + LIMIT + " spans are rows under the root");
        Demo.check(t.total(SCORE).count() == ALL_DOCUMENTS && Demo.count(t, SCORE) < ALL_DOCUMENTS,
                "runaway: the totals count all " + ALL_DOCUMENTS + " scores, the rows fewer");
        Demo.check(Demo.count(t, ENCODE) == 0 && t.total(ENCODE).count() == 1, "runaway: encode, past the limit, is cut off and counted");
        Demo.check(t.cutOff() == cutOff(t) && Demo.dropped(t.toHeader()) == cutOff(t),
                "runaway: Trace.cutOff() counts every span cut off, as x= in its header does as dropped");
    }

    /** Spans cut off past the limit: the scores and encodes the totals count but the trace does not draw. */
    private static long cutOff(Tempo.Trace t) {
        return t.total(SCORE).count() - Demo.count(t, SCORE) + t.total(ENCODE).count() - Demo.count(t, ENCODE);
    }

    private static void story(String query, Tempo.Trace t) {
        String header = t.toHeader();
        Demo.say(String.format(Locale.ROOT, "  %s %5d bytes %5d folded %5d rows %5d score rows %6d cut off", query,
                Demo.bytes(header), Demo.folded(header), Demo.count(t, v -> true), Demo.count(t, SCORE), t.cutOff()));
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
