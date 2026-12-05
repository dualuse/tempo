package io.github.dualuse.tempo;

import org.openjdk.jmh.infra.BenchmarkParams;
import org.openjdk.jmh.profile.GCProfiler;
import org.openjdk.jmh.results.Result;
import org.openjdk.jmh.results.RunResult;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.OptionsBuilder;
import org.openjdk.jmh.runner.options.TimeValue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * The cost gate CI runs ({@code ./gradlew jmhGate}): the gated benchmarks of {@link TempoBenchmark} in one
 * JMH run with {@code -prof gc}, checked against the six cost promises of CONTRIBUTING.md. Exits non-zero
 * when one fails.
 *
 * <p>Allocation is {@code gc.alloc.rate.norm}. A cycling benchmark pays a fixed per-trace setup every
 * {@code cycle} operations, so its B/op is {@code perOp + setup / cycle}. The gate applies to {@code
 * perOp}, solved from the two cycle lengths; the setup is reported, and a root trace's start and close
 * ({@code traceLifecycle}) is gated on its own. Each B/op is the lowest of the measurement iterations: an
 * allocation per operation shows in every iteration, while the JVM's own one-off allocations (a few hundred
 * bytes, seen in the thread's allocation counter of a loop that allocates nothing) land in one and would
 * otherwise be read as per-trace setup at the shorter cycle. A render is gated on what it allocates besides
 * the String it returns, whose size the benchmark counts with its renders ({@link TempoBenchmark.Out}). JMH
 * itself allocates about 7 KB per iteration on the benchmark thread, which an operation of milliseconds
 * carries in its B/op divided by its few hundred operations per iteration; so a render, or a walk, may
 * allocate {@code NOTHING} plus {@code JMH_ITERATION} divided by its renders per iteration besides its String.
 * That is under 0.3 B for the 300-span trace, 20 B at 10,000 rows and about 200 B at 100,000: a render that
 * allocated an object of its own would show at the small sizes, one that allocated per row at every size.
 *
 * <p>Time is gated only as a ratio, never absolute: the cost promises as a ratio to {@link
 * TempoBenchmark#baselineNanoTime()}, one {@code System.nanoTime()} ({@code TIMES_BASELINE}), and the
 * {@code GROWTH} gates as the ratio of a benchmark's time at its larger parameter to its time at the
 * smaller one (500 calls per trace to 100, {@code FLAT}; 100,000 rows to 10,000, {@code LINEAR}), each
 * measured in the same run on the same machine: absolute times differ between machines, the ratios much
 * less. Each time is the median of the measurement iterations (of the longer cycle for a cycling
 * benchmark gated against the baseline), so one slow iteration on a busy machine does not decide the gate.
 *
 * <ol>
 * <li>0 B once warm for {@code t.span} (open and close, also as the body form), {@code phase}, {@code done},
 * {@code set}, {@code add}, {@code fail}, {@code waiting}, a span cut off past the limit or a sub-cap, a
 * nested {@code Tempo.trace} opened and closed, and a root trace started and closed ({@code
 * traceLifecycle}); {@code spanLarge} in traces of 10,000 and 100,000 spans.
 * <li>A task allocates one object, itself, drawn or cut off, and through {@code Tempo.executor}, where it is
 * also the future: a {@code SupplierTask} 72 B; a {@code RunnableTask} or an executor's task 80 B (64-bit
 * JVM, compressed oops). Running it allocates nothing: in the {@code across} groups on a thread of its
 * own, where a group op is half a task; that thread's lane of each trace is solved out of the per-task
 * figure and held to a ceiling of its own ({@code ACROSS_SETUP}, both threads together).
 * <li>A span cut off past the limit ({@code spanCutOff}) or a nested Trace Block's sub-cap ({@code
 * spanSubCapCutOff}) costs at most 6.4 times one clock read.
 * <li>A recorded span, {@code t.span(name).close()}, costs at most 6.4 times one clock read.
 * <li>A nested {@code Tempo.trace}, opened and closed, costs at most 8 times one clock read.
 * <li>A render ({@code toHeader}, {@code toHeader(maxBytes)}, {@code toLink}, {@code toRuntime}, {@code
 * toServerTiming}) allocates only its result String, for the 300-span trace and for traces of 10,000 and
 * 100,000 rows; {@code forEachSpan} allocates nothing.
 * </ol>
 *
 * <p>Nested Trace Blocks: a span ({@code spanInBlock}) and an {@code add} ({@code addInBlock}) in one
 * allocate nothing, a task in one ({@code taskInBlock}, {@code blockCallWithTask}) its one object. A nested
 * Trace Block called many times in a trace costs the same at the 500th call as at the 100th ({@code
 * GROWTH}, {@code FLAT}), and so does one that reads its own total ({@code blockTotal}), which allocates
 * only that {@code Total}. A render of a large trace grows about linearly with its rows ({@code LINEAR}).
 * BENCHMARKS.md records the numbers.
 */
public final class CostGate {

    static final double NOTHING = 0.01;  // B/op: allocates nothing
    static final double SUPPLIER_TASK = 72, RUNNABLE_TASK = 80; // B per task: one object (scope stamp, context, gen)
    static final double TOTAL = 64;      // B: the Total a read returns (six longs)
    static final double JMH_ITERATION = 12 * 1024; // B per iteration that JMH allocates on the benchmark thread
    static final double ACROSS_SETUP = 256; // B per trace of the across groups: the submitter's trace and the worker's lane
    static final double SPAN_CUT_OFF = 6.4, SPAN = 6.4, NESTED_TRACE = 8; // times one clock read
    static final double FLAT = 1.5;      // times: an operation at the longer cycle to the same at the shorter
    static final double LINEAR = 13;     // times: a render of 100,000 rows to one of 10,000
    static final String BASELINE = "baselineNanoTime";

    enum Unit { PER_OP, SETUP_PER_TRACE, BESIDES_STRING, TIMES_BASELINE, GROWTH }

    /** One check: a benchmark, what is measured, and its limit; {@code limit < 0} only reports. */
    static final class Gate {
        final String group, benchmark;
        final Unit unit;
        final double limit;

        Gate(String group, String benchmark, Unit unit, double limit) {
            this.group = group;
            this.benchmark = benchmark;
            this.unit = unit;
            this.limit = limit;
        }
    }

    static final String P1 = "Promise 1: 0 B once warm (spans, phases, attributes, flags, cut-offs, nested and root traces)",
            P2 = "Promise 2: a task allocates one object, itself; running it nothing",
            P3 = "Promise 3: a span cut off past the limit or a sub-cap costs at most 6.4 clock reads",
            P4 = "Promise 4: t.span costs at most 6.4 clock reads",
            P5 = "Promise 5: a nested Tempo.trace costs at most 8 clock reads",
            P6 = "Promise 6: a render allocates only its result String, forEachSpan nothing",
            BLOCKS = "Nested Trace Blocks called many times: allocation, and cost flat in the calls; a render linear in the rows";

    static final List<Gate> GATES = List.of(
            new Gate(P1, "span", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanNotInlined", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanBody", Unit.PER_OP, NOTHING),
            new Gate(P1, "phase", Unit.PER_OP, NOTHING),
            new Gate(P1, "done", Unit.PER_OP, NOTHING),
            new Gate(P1, "setLong", Unit.PER_OP, NOTHING),
            new Gate(P1, "add", Unit.PER_OP, NOTHING),
            new Gate(P1, "fail", Unit.PER_OP, NOTHING),
            new Gate(P1, "waiting", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanCutOff", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanSubCapCutOff", Unit.PER_OP, NOTHING),
            new Gate(P1, "nestedTrace", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanInBlock", Unit.PER_OP, NOTHING),
            new Gate(P1, "traceLifecycle", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanLarge", Unit.PER_OP, NOTHING),

            new Gate(P2, "task", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "supplierInline", Unit.PER_OP, SUPPLIER_TASK + NOTHING),
            new Gate(P2, "taskInline", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "taskCutOff", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "taskInBlock", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "executorSubmit", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "executorCall", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "across", Unit.PER_OP, RUNNABLE_TASK / 2 + NOTHING),
            new Gate(P2, "across", Unit.SETUP_PER_TRACE, ACROSS_SETUP),

            new Gate(P3, "spanCutOff", Unit.TIMES_BASELINE, SPAN_CUT_OFF),
            new Gate(P3, "spanSubCapCutOff", Unit.TIMES_BASELINE, SPAN_CUT_OFF),

            new Gate(P4, "span", Unit.TIMES_BASELINE, SPAN),
            new Gate(P4, "spanInBlock", Unit.TIMES_BASELINE, -1),

            new Gate(P5, "nestedTrace", Unit.TIMES_BASELINE, NESTED_TRACE),

            new Gate(P6, "toHeader", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toHeaderLadder", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toLink", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toRuntime", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toServerTiming", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "forEachSpan", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toHeaderLarge", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toLinkLarge", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toRuntimeLarge", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "toServerTimingLarge", Unit.BESIDES_STRING, NOTHING),
            new Gate(P6, "forEachSpanLarge", Unit.BESIDES_STRING, NOTHING),

            new Gate(BLOCKS, "blockCallWithTask", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(BLOCKS, "blockCallWithTask", Unit.GROWTH, FLAT),
            new Gate(BLOCKS, "addInBlock", Unit.PER_OP, NOTHING),
            new Gate(BLOCKS, "blockTotal", Unit.PER_OP, TOTAL + NOTHING),
            new Gate(BLOCKS, "blockTotal", Unit.GROWTH, FLAT),
            new Gate(BLOCKS, "toHeaderLarge", Unit.GROWTH, LINEAR));

    public static void main(String[] args) throws RunnerException {
        StringJoiner include = new StringJoiner("|", TempoBenchmark.class.getName() + "\\.(", ")$");
        include.add(BASELINE);
        GATES.stream().map(g -> g.benchmark).distinct().forEach(include::add);

        Iterable<RunResult> run = new Runner(new OptionsBuilder()
                .include(include.toString())
                .addProfiler(GCProfiler.class)
                .forks(1)
                .warmupIterations(3).warmupTime(TimeValue.seconds(1))
                .measurementIterations(3).measurementTime(TimeValue.seconds(1))
                .build()).run();

        Map<String, Map<Integer, Double>> bytes = new TreeMap<>(); // benchmark -> cycle or rows (0 if none) -> B/op
        Map<String, Map<Integer, Double>> nanos = new TreeMap<>(); // benchmark -> cycle or rows -> median ns/op
        Map<String, Map<Integer, double[]>> results = new TreeMap<>(); // render -> rows (0 if none) -> B of its String, renders per iteration
        for (RunResult r : run) {
            BenchmarkParams p = r.getParams();
            String name = p.getBenchmark().substring(p.getBenchmark().lastIndexOf('.') + 1);
            String c = p.getParam("cycle") != null ? p.getParam("cycle") : p.getParam("rows");
            int cycle = c == null ? 0 : Integer.parseInt(c);
            bytes.computeIfAbsent(name, k -> new TreeMap<>()).put(cycle, allocNorm(r));
            nanos.computeIfAbsent(name, k -> new TreeMap<>()).put(cycle, r.getPrimaryResult().getStatistics().getPercentile(50));
            double[] string = resultBytes(r);
            if (string != null) results.computeIfAbsent(name, k -> new TreeMap<>()).put(cycle, string);
        }

        boolean ok = true;
        List<String> missing = new ArrayList<>();
        Double baseline = nanos.containsKey(BASELINE) ? nanos.get(BASELINE).get(0) : null;
        if (baseline == null) missing.add(BASELINE);
        String group = null;
        for (Gate g : GATES) {
            if (!g.group.equals(group)) {
                System.out.println();
                System.out.println(group = g.group);
            }
            boolean time = g.unit == Unit.TIMES_BASELINE || g.unit == Unit.GROWTH;
            Map<Integer, Double> byCycle = (time ? nanos : bytes).get(g.benchmark);
            if (byCycle == null || g.unit == Unit.TIMES_BASELINE && baseline == null
                    || g.unit == Unit.BESIDES_STRING && !results.containsKey(g.benchmark)) {
                missing.add(g.benchmark);
                ok = false;
                continue;
            }
            int longest = Collections.max(byCycle.keySet());
            switch (g.unit) {
                case SETUP_PER_TRACE: {
                    // a group op is half a task, so a trace of `cycle` tasks spans 2 * cycle group ops
                    int c1 = Collections.min(byCycle.keySet());
                    double b1 = byCycle.get(c1), b2 = byCycle.get(longest);
                    double perOp = (b2 * longest - b1 * c1) / (longest - c1), setup = (b1 - perOp) * c1 * 2;
                    ok &= check(g, setup, String.format("%.0f B per trace", setup));
                    break;
                }
                case PER_OP:
                    if (byCycle.size() == 2) {
                        int c1 = Collections.min(byCycle.keySet());
                        double b1 = byCycle.get(c1), b2 = byCycle.get(longest);
                        double perOp = (b2 * longest - b1 * c1) / (longest - c1), setup = (b1 - perOp) * c1;
                        ok &= check(g, perOp, String.format("%.4f B/op net of %.0f B per trace", perOp, setup));
                    } else {
                        ok &= check(g, byCycle.get(0), String.format("%.4f B/op", byCycle.get(0)));
                    }
                    break;
                case BESIDES_STRING: {
                    // each size: the bytes besides the String, within the limit plus JMH's share per render
                    for (Map.Entry<Integer, Double> e : byCycle.entrySet()) {
                        double[] string = results.get(g.benchmark).get(e.getKey());
                        if (string == null) {
                            missing.add(g.benchmark + " at " + e.getKey());
                            ok = false;
                            continue;
                        }
                        double besides = e.getValue() - string[0], limit = g.limit + JMH_ITERATION / string[1];
                        String at = e.getKey() == 0 ? "" : " at " + e.getKey() + " rows";
                        ok &= check(g, besides, limit, String.format("%.0f B = %.0f B String + %.4f B, %.0f renders per iteration%s",
                                e.getValue(), string[0], besides, string[1], at));
                    }
                    break;
                }
                case TIMES_BASELINE:
                    double ns = byCycle.get(longest), ratio = ns / baseline;
                    ok &= check(g, ratio, String.format("%.1f ns = %.2f x %s %.1f ns", ns, ratio, BASELINE, baseline));
                    break;
                case GROWTH: {
                    int c1 = Collections.min(byCycle.keySet());
                    double n1 = byCycle.get(c1), n2 = byCycle.get(longest);
                    ok &= check(g, n2 / n1, String.format("%.1f ns at %d = %.2f x %.1f ns at %d", n2, longest, n2 / n1, n1, c1));
                    break;
                }
            }
        }
        if (!missing.isEmpty()) {
            System.out.println("FAIL  no result for " + missing);
            ok = false;
        }
        System.exit(ok ? 0 : 1);
    }

    private static double allocNorm(RunResult r) {
        for (Map.Entry<String, Result> e : r.getSecondaryResults().entrySet())
            if (e.getKey().endsWith("gc.alloc.rate.norm")) return e.getValue().getStatistics().getMin();
        throw new IllegalStateException("no gc.alloc.rate.norm for " + r.getParams().getBenchmark());
    }

    /**
     * The mean bytes of the String a render returned and its renders per measurement iteration ({@link
     * TempoBenchmark.Out}, summed over the iterations); null for a benchmark that counts none.
     */
    private static double[] resultBytes(RunResult r) {
        Result bytes = null, renders = null;
        for (Map.Entry<String, Result> e : r.getSecondaryResults().entrySet()) {
            if (e.getKey().endsWith("resultBytes")) bytes = e.getValue();
            if (e.getKey().endsWith("renders")) renders = e.getValue();
        }
        if (bytes == null || renders == null || renders.getScore() == 0) return null;
        long iterations = r.getPrimaryResult().getStatistics().getN();
        return new double[] {bytes.getScore() / renders.getScore(), renders.getScore() / Math.max(1, iterations)};
    }

    private static boolean check(Gate g, double value, String shown) { return check(g, value, g.limit, shown); }

    private static boolean check(Gate g, double value, double limit, String shown) {
        if (limit < 0) {
            System.out.printf("      %-19s %s (reported)%n", g.benchmark, shown);
            return true;
        }
        boolean pass = value <= limit;
        String gate = new java.math.BigDecimal(limit).round(new java.math.MathContext(4)).stripTrailingZeros().toPlainString();
        if (g.unit == Unit.TIMES_BASELINE || g.unit == Unit.GROWTH) gate += " x";
        else if (g.unit == Unit.BESIDES_STRING) gate += " B";
        System.out.printf("%s  %-19s %s (gate %s)%n", pass ? "ok  " : "FAIL", g.benchmark, shown, gate);
        return pass;
    }
}
