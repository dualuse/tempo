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
 * JMH run with {@code -prof gc}, checked against the four cost promises and the render ceilings. Exits
 * non-zero when one fails.
 *
 * <p>Allocation is {@code gc.alloc.rate.norm}. A cycling benchmark pays a fixed per-trace setup every
 * {@code cycle} operations, so its B/op is {@code perOp + setup / cycle}. The gate applies to {@code
 * perOp}, solved from the two cycle lengths; the setup is reported, and {@code traceLifecycle} is held to
 * a ceiling of its own. Each B/op is the lowest of the measurement iterations: an allocation per
 * operation shows in every iteration, while the JVM's own one-off allocations (a few hundred bytes, seen
 * in the thread's allocation counter of a loop that allocates nothing) land in one and would otherwise
 * be read as per-trace setup at the shorter cycle.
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
 * <li>0 B per recorded span in steady state. A recorded span takes its depth's handle, which its lane makes
 * once and recycles at every close; a handle allocated per span would grow with the cycle and show in
 * {@code perOp}. Gated: {@code span}, {@code spanStatic}, {@code spanNotInlined},
 * {@code run}, {@code phase}, {@code done}, {@code setLong}; and {@code spanLarge} in traces of 10,000 and
 * 100,000 spans, whose lane grows its chunk directory, which its thread keeps for the next trace.
 * <li>One object per task: the task is the one allocation of its submit, drawn or cut off, and through
 * {@code Tempo.executor}, where it is also the future. Gated at the size of that object
 * (64-bit JVM, compressed oops), which carries the stamp of the scope it was submitted in: a {@code Task}
 * without a body, 64 B, a {@code SupplierTask} 72 B; a {@code RunnableTask} or {@code CallableTask}, which is
 * also its future, 80 B. Gated run on the
 * submitting thread and, in the {@code across} groups, on a thread of its own, where a group op is half
 * a task. There the worker sets up its lane of each trace once: that per-trace setup is solved out of the
 * per-task figure and held to a ceiling of its own ({@code ACROSS_SETUP}, both threads together).
 * <li>A span past the limit through the static API, cut off and counted in the totals of its name ({@code
 * spanCutOff}: {@code Tempo.span(name).close()} in a trace past its limit), allocates nothing and
 * costs at most 6.4 times one clock read, gated as promise 4 is; {@code cutOff} does the same through a
 * span handle (allocation gated), and {@code taskCutOff} is a task cut off, its one object.
 * <li>A recorded span through the static API, {@code Tempo.span(name).close()}, costs at most 6.4 times
 * one clock read.
 * </ol>
 *
 * <p>Nested Trace Blocks keep the same promises with one open: a recorded span inside an open nested
 * Trace Block ({@code spanInBlock}) allocates nothing in steady state, a task in it ({@code taskInBlock})
 * its one {@code RunnableTask}, and a nested Trace Block opened and closed ({@code nestedTrace}) nothing: its
 * handle is its depth's, and its scope record is its depth's, reset at every push. The time of a span in a
 * nested Trace Block is reported beside {@code spanStatic}. A nested Trace Block called many times in one
 * trace: {@code blockCallWithTask} (a call with a drawn task) is held to its task, and {@code addInBlock} (a
 * call with an {@code add}, an event per call) to nothing, both at 100 and 500 calls per trace. Their time
 * is held flat in the calls per trace ({@code
 * GROWTH}: the longer cycle's ns/op at most {@code FLAT} times the shorter's), and so is a call that reads
 * its nested Trace Block's total when it ends ({@code blockTotal}), whose bytes are reported. Each {@code
 * GROWTH} gate carries its own limit.
 *
 * <p>Rendering the 300-span trace of {@code Rendered} is held to ceilings: the encoder alone ({@code
 * snapshotToHeader}) to its one output String (3,440 characters, 3.5 KB) plus about 2 KB of per-render
 * tables and walk state; {@code toHeader} adds the copy of the trace that {@code snapshot()} takes. That
 * copy is an accepted deviation from "one output String": a render runs once per request, and avoiding
 * it would need a second walker over the live lanes.
 *
 * <p>Large traces, {@code RenderedLarge} of 10,000 and 100,000 rows: the copy {@code snapshot()} takes
 * ({@code snapshotLarge}) is held to {@code SNAPSHOT_ROW} bytes per row, and {@code toHeaderLarge} (the
 * snapshot, the encoder's whole value and the ladder down to 3,000 bytes) to {@code HEADER_ROW} bytes per
 * row, each at both sizes ({@code PER_ROW}), and its time to at most {@code LINEAR} times the 10,000-row
 * figure at 100,000 rows ({@code GROWTH}): ten times the rows, so it grows about linearly, not faster.
 * BENCHMARKS.md records the numbers.
 */
public final class CostGate {

    static final double NOTHING = 0.01;  // B/op: allocates nothing
    static final double TASK = 64, SUPPLIER_TASK = 72, RUNNABLE_TASK = 80; // B per task: one object (scope stamp, context, gen)
    static final double NESTED = 0;      // B per nested Trace Block: its handle and scope record are pooled
    static final double SETUP = 1024;    // B per trace start + close
    static final double ACROSS_SETUP = 1024; // B per trace of the across groups: the submitter's trace and the worker's lane
    static final double ENCODE = 6 * 1024, RENDER = 24 * 1024; // B per render of the 300-span trace
    static final double SNAPSHOT_ROW = 80, HEADER_ROW = 250; // B per row of a large trace, per snapshot and per render
    static final double SPAN_CUT_OFF = 6.4, SPAN_STATIC = 6.4; // times one clock read
    static final double FLAT = 1.5;      // times: an operation at the longer cycle to the same at the shorter
    static final double LINEAR = 13;     // times: a render of 100,000 rows to one of 10,000
    static final String BASELINE = "baselineNanoTime";

    enum Unit { PER_OP, SETUP_PER_TRACE, PER_TRACE, PER_RENDER, PER_ROW, TIMES_BASELINE, GROWTH }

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

    static final String P1 = "Promise 1: 0 B per recorded span, steady state",
            P2 = "Promise 2: one object per task",
            P3 = "Promise 3: a static span past the limit allocates nothing and costs at most 6.4 clock reads",
            P4 = "Promise 4: a recorded static span costs at most 6.4 clock reads",
            BLOCKS = "Nested Trace Blocks: one, and spans and adds in one, allocate nothing, a task itself;"
                    + " its cost flat in the calls",
            REST = "Allocation of the other operations, and the render ceilings",
            LARGE = "Large traces: a snapshot and a render per row, the render's time about linear in the rows";

    static final List<Gate> GATES = List.of(
            new Gate(P1, "span", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanStatic", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanNotInlined", Unit.PER_OP, NOTHING),
            new Gate(P1, "run", Unit.PER_OP, NOTHING),
            new Gate(P1, "phase", Unit.PER_OP, NOTHING),
            new Gate(P1, "done", Unit.PER_OP, NOTHING),
            new Gate(P1, "setLong", Unit.PER_OP, NOTHING),
            new Gate(P1, "spanLarge", Unit.PER_OP, NOTHING),

            new Gate(P2, "task", Unit.PER_OP, TASK + NOTHING),
            new Gate(P2, "supplierInline", Unit.PER_OP, SUPPLIER_TASK + NOTHING),
            new Gate(P2, "taskInline", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "callableInline", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "taskCutOff", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "executorSubmit", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "executorCall", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "executorCallableTask", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(P2, "across", Unit.PER_OP, TASK / 2 + NOTHING),
            new Gate(P2, "across", Unit.SETUP_PER_TRACE, ACROSS_SETUP),

            new Gate(P3, "spanCutOff", Unit.PER_OP, NOTHING),
            new Gate(P3, "spanCutOff", Unit.TIMES_BASELINE, SPAN_CUT_OFF),

            new Gate(P4, "spanStatic", Unit.TIMES_BASELINE, SPAN_STATIC),
            new Gate(P4, "span", Unit.TIMES_BASELINE, -1),

            new Gate(BLOCKS, "spanInBlock", Unit.PER_OP, NOTHING),
            new Gate(BLOCKS, "spanInBlock", Unit.TIMES_BASELINE, -1),
            new Gate(BLOCKS, "nestedTrace", Unit.PER_OP, NESTED + NOTHING),
            new Gate(BLOCKS, "taskInBlock", Unit.PER_OP, RUNNABLE_TASK + NOTHING),
            new Gate(BLOCKS, "blockCallWithTask", Unit.PER_OP, NESTED + RUNNABLE_TASK + NOTHING),
            new Gate(BLOCKS, "blockCallWithTask", Unit.GROWTH, FLAT),
            new Gate(BLOCKS, "addInBlock", Unit.PER_OP, NESTED + NOTHING),
            new Gate(BLOCKS, "blockTotal", Unit.GROWTH, FLAT),
            new Gate(BLOCKS, "blockTotal", Unit.PER_OP, -1),

            new Gate(REST, "cutOff", Unit.PER_OP, NOTHING),
            new Gate(REST, "add", Unit.PER_OP, NOTHING),
            new Gate(REST, "traceLifecycle", Unit.PER_TRACE, SETUP),
            new Gate(REST, "snapshotToHeader", Unit.PER_RENDER, ENCODE),
            new Gate(REST, "toHeader", Unit.PER_RENDER, RENDER),

            new Gate(LARGE, "snapshotLarge", Unit.PER_ROW, SNAPSHOT_ROW),
            new Gate(LARGE, "toHeaderLarge", Unit.PER_ROW, HEADER_ROW),
            new Gate(LARGE, "toHeaderLarge", Unit.GROWTH, LINEAR));

    public static void main(String[] args) throws RunnerException {
        StringJoiner include = new StringJoiner("|", TempoBenchmark.class.getName() + "\\.(", ")$");
        include.add(BASELINE);
        GATES.stream().map(g -> g.benchmark).distinct().forEach(include::add);

        Iterable<RunResult> results = new Runner(new OptionsBuilder()
                .include(include.toString())
                .addProfiler(GCProfiler.class)
                .forks(1)
                .warmupIterations(3).warmupTime(TimeValue.seconds(1))
                .measurementIterations(3).measurementTime(TimeValue.seconds(1))
                .build()).run();

        Map<String, Map<Integer, Double>> bytes = new TreeMap<>(); // benchmark -> cycle or rows (0 if none) -> B/op
        Map<String, Map<Integer, Double>> nanos = new TreeMap<>(); // benchmark -> cycle or rows -> median ns/op
        for (RunResult r : results) {
            BenchmarkParams p = r.getParams();
            String name = p.getBenchmark().substring(p.getBenchmark().lastIndexOf('.') + 1);
            String c = p.getParam("cycle") != null ? p.getParam("cycle") : p.getParam("rows");
            int cycle = c == null ? 0 : Integer.parseInt(c);
            bytes.computeIfAbsent(name, k -> new TreeMap<>()).put(cycle, allocNorm(r));
            nanos.computeIfAbsent(name, k -> new TreeMap<>()).put(cycle, r.getPrimaryResult().getStatistics().getPercentile(50));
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
            if (byCycle == null || g.unit == Unit.TIMES_BASELINE && baseline == null) {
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
                case PER_TRACE:
                    ok &= check(g, byCycle.get(0), String.format("%.0f B/trace", byCycle.get(0)));
                    break;
                case PER_RENDER:
                    ok &= check(g, byCycle.get(0), String.format("%.0f B/render", byCycle.get(0)));
                    break;
                case PER_ROW: {
                    // the most bytes per row of the sizes, each shown
                    double most = 0;
                    StringJoiner shown = new StringJoiner(", ");
                    for (Map.Entry<Integer, Double> e : byCycle.entrySet()) {
                        double perRow = e.getValue() / e.getKey();
                        most = Math.max(most, perRow);
                        shown.add(String.format("%.1f B/row at %d rows", perRow, e.getKey()));
                    }
                    ok &= check(g, most, shown.toString());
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

    private static boolean check(Gate g, double value, String shown) {
        if (g.limit < 0) {
            System.out.printf("      %-17s %s (reported)%n", g.benchmark, shown);
            return true;
        }
        boolean pass = value <= g.limit;
        String limit = g.limit == Math.rint(g.limit) ? String.format("%.0f", g.limit) : String.valueOf(g.limit);
        if (g.unit == Unit.TIMES_BASELINE || g.unit == Unit.GROWTH) limit += " x";
        System.out.printf("%s  %-17s %s (gate %s)%n", pass ? "ok  " : "FAIL", g.benchmark, shown, limit);
        return pass;
    }
}
