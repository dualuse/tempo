package io.github.dualuse.tempo;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.IIII_Result;
import org.openjdk.jcstress.infra.results.III_Result;
import org.openjdk.jcstress.infra.results.II_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE_INTERESTING;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

/**
 * jcstress tests of the lane state (IDLE, ACTIVE, RETIRED), the commit protocol, and the pooled lanes of a
 * closed trace; {@link TaskStress} has the task state. The lanes written under a read are task lanes (id 1
 * on), as a render reads them on the trace's thread while tasks on other threads commit.
 */
public final class LaneStress {

    static final Tempo.Name N = Tempo.name("stress"), K = Tempo.name("stress-key");

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** A context with its root lane (id 0) registered, so the lanes registered next are task lanes. */
    static Tempo.Context context() {
        Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        lane(ctx);
        return ctx;
    }

    /** A lane whose chunk directories start with one entry, so its 257th row and event grow them. */
    static Tempo.Lane small(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot(), 1));
    }

    /** The owner opens a span of {@code n} under the root, with {@code attributes} attributes of value {@code row - 1}, and closes it. */
    static void span(Tempo.Lane lane, Tempo.Name n, int attributes) {
        int r = lane.openSpan(n, 0).row;
        for (int i = 0; i < attributes; i++) lane.event(r, K.id << Tempo.KIND_BITS | Tempo.ATTR_LONG, r - 1);
        lane.close(1);
    }

    /**
     * The owner records one span (open, flag, attribute, close) while a reader copies the lane. A copy
     * that found the lane in the same IDLE state before and after holds either nothing or the whole span.
     * Result: live (1) or not, rows, and for one row 1 closed + 2 flagged + 4 attribute.
     */
    @JCStressTest
    @Outcome(id = "0, 0, -1", expect = ACCEPTABLE, desc = "Idle before the span")
    @Outcome(id = "0, 1, 7", expect = ACCEPTABLE, desc = "Idle after the span, complete")
    @Outcome(id = "1, .*", expect = ACCEPTABLE_INTERESTING, desc = "Copied while recording: best effort, marked live")
    @Outcome(expect = FORBIDDEN, desc = "An idle copy of a partial span")
    @State
    public static class Commit {
        final Tempo.Context ctx = context();
        final Tempo.Lane lane = lane(ctx);

        @Actor
        public void owner() {
            lane.openRoot(N, 0, -1);
            lane.flag(0, Tempo.FAILED);
            lane.event(0, K.id << Tempo.KIND_BITS | Tempo.ATTR_LONG, 42);
            lane.close(0);
        }

        @Actor
        public void reader(III_Result r) {
            Tempo.Shape s = Tempo.Shape.of(lane);
            r.r1 = s.live ? 1 : 0;
            r.r2 = s.rows;
            r.r3 = s.rows == 0 ? -1 : (s.dur[0] != Tempo.Lane.OPEN ? 1 : 0)
                    + ((s.flags[0] & Tempo.FAILED) != 0 ? 2 : 0) + (s.from[1] - s.from[0] == 1 ? 4 : 0);
        }
    }

    /**
     * A late annotation by the owner of an idle task lane (IDLE to ACTIVE and back) races the trace's close.
     * Whoever moves the lane, it ends RETIRED with its chunks returned, exactly once. Result: the owner got
     * in (1) or was refused, and the lane retired with its chunk table cleared (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "0, 1"}, expect = ACCEPTABLE, desc = "Retired, by the owner or by the close")
    @Outcome(expect = FORBIDDEN, desc = "A lane left unretired, or retired with its chunks")
    @State
    public static class Retire {
        final Tempo.Context ctx = context();
        final Tempo.Lane lane = lane(ctx);

        {
            lane.openRoot(N, 0, -1);
            lane.close(0);
        }

        @Actor
        public void owner(II_Result r) {
            if (lane.enter()) {
                lane.rows[0].flags[0] |= Tempo.FAILED;
                lane.leave();
                r.r1 = 1;
            }
        }

        @Actor
        public void close() {
            ctx.close();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r2 = lane.retired() && lane.rows[0] == null ? 1 : 0;
        }
    }

    /**
     * A straggler registers a lane and opens a task in it while the trace's close walks the registry. The
     * task either records in a lane that retires when it ends, or is refused. Result: recorded (1) or not,
     * and every lane retired (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "0, 1"}, expect = ACCEPTABLE, desc = "Every lane retired")
    @Outcome(expect = FORBIDDEN, desc = "A lane left unretired")
    @State
    public static class Register {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane first = lane(ctx);
        final Tempo.ThreadSlot slot = new Tempo.ThreadSlot();
        Tempo.Lane late;

        @Actor
        public void straggler(II_Result r) {
            Tempo.Lane l = slot.lane(ctx, first.gen);
            late = l;
            if (l != null && l.openRoot(N, 0, -1) != Tempo.NOOP) {
                l.close(0);
                r.r1 = 1;
            }
        }

        @Actor
        public void close() {
            ctx.close();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r2 = first.retired() && (late == null || late.retired()) ? 1 : 0;
        }
    }

    /**
     * A closed trace's lanes go back to their owners' pools. A worker's idle lane of trace A is asked to
     * retire by A's close on another thread, while the worker takes a lane for trace B from its pool, which
     * is that lane if it has retired by then, and records 5 spans of N in it. The close of A never retires
     * the lane in its life in B (its request carries A's gen), and B sees only its own spans. Result: B's
     * count, the lane B recorded in still unretired (1), and whether it was A's lane (1).
     */
    @JCStressTest
    @Outcome(id = "5, 1, 0", expect = ACCEPTABLE, desc = "B's spans in a lane of its own")
    @Outcome(id = "5, 1, 1", expect = ACCEPTABLE_INTERESTING, desc = "B's spans in A's lane, pooled and taken again")
    @Outcome(expect = FORBIDDEN, desc = "B lost spans or saw A's, or A's close retired B's lane")
    @State
    public static class Reuse {
        final Tempo.ThreadSlot slot = new Tempo.ThreadSlot();
        final Tempo.Context first = context(), second = context();
        final Tempo.Lane a = slot.lane(first, first.gen);
        Tempo.Lane b;

        {
            a.openRoot(K, 0, -1);
            for (int i = 0; i < 3; i++) {
                a.openSpan(N, 0);
                a.close(1);
            }
            a.close(0); // a task lane: idle, not retired
        }

        @Actor
        public void worker() {
            Tempo.Lane l = slot.lane(second, second.gen);
            l.owner = Thread.currentThread();
            l.openRoot(K, 0, -1);
            for (int i = 0; i < 5; i++) {
                l.openSpan(N, 0);
                l.close(1);
            }
            l.close(0);
            b = l;
        }

        @Actor
        public void close() {
            first.close();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = (int) second.total(N.id).count();
            r.r2 = b.retired() ? 0 : 1;
            r.r3 = b == a ? 1 : 0;
        }
    }

    /**
     * The owner records a root and 257 spans with an attribute each in a lane whose directories start
     * with one chunk, so both grow into a copy as the 257th row and event need a second chunk, while a
     * reader copies the lane. The reader acquires the commit, then the directory: every row and event the
     * commit exposes is in it, and an idle copy holds nothing or everything. Result: live (1) or not,
     * rows, attributes, and whether every row copied is a span of N and every attribute is on its row (1).
     */
    @JCStressTest
    @Outcome(id = "0, 0, 0, 1", expect = ACCEPTABLE, desc = "Idle before the spans")
    @Outcome(id = "0, 258, 257, 1", expect = ACCEPTABLE, desc = "Idle after the spans, complete")
    @Outcome(id = "1, \\d+, \\d+, 1", expect = ACCEPTABLE_INTERESTING, desc = "Copied while recording and growing: marked live")
    @Outcome(expect = FORBIDDEN, desc = "A row or event lost to the growth, or an idle copy of part of the spans")
    @State
    public static class Grow {
        final Tempo.Context ctx = context();
        final Tempo.Lane lane = small(ctx);

        @Actor
        public void owner() {
            lane.openRoot(N, 0, -1);
            for (int i = 0; i < Tempo.Lane.CHUNK + 1; i++) span(lane, N, 1);
            lane.close(0);
        }

        @Actor
        public void reader(IIII_Result r) {
            Tempo.Shape s = Tempo.Shape.of(lane);
            r.r1 = s.live ? 1 : 0;
            r.r2 = s.rows;
            r.r3 = s.attrKey.length;
            boolean ok = true;
            for (int i = 0; i < s.rows; i++) ok &= s.name[i] == N.id;
            for (int i = 0; i < s.rows; i++) {
                for (int a = s.from[i]; a < s.from[i + 1]; a++) ok &= s.attrValue[a] == i - 1;
            }
            r.r4 = ok ? 1 : 0;
        }
    }

    /**
     * A reader totals N in place while the owner records 2 more spans of N, each with 2 attributes, in a
     * lane of 255 rows and 254 events whose directories start with one chunk: the rows and the events
     * grow into a second chunk under the read. Result: the reader's count, and the count afterwards.
     */
    @JCStressTest
    @Outcome(id = {"254, 256", "256, 256"}, expect = ACCEPTABLE, desc = "Before or after the spans")
    @Outcome(id = "255, 256", expect = ACCEPTABLE_INTERESTING, desc = "Between the spans, the first chunks grown")
    @Outcome(expect = FORBIDDEN, desc = "A span lost or counted twice in the growth")
    @State
    public static class GrowTotal {
        final Tempo.Context ctx = context();
        final Tempo.Lane lane = small(ctx);

        {
            lane.openRoot(K, 0, -1);
            for (int i = 0; i < Tempo.Lane.CHUNK - 2; i++) span(lane, N, 1);
        }

        @Actor
        public void owner() {
            span(lane, N, 2);
            span(lane, N, 2);
            lane.close(0);
        }

        @Actor
        public void reader(II_Result r) {
            r.r1 = (int) ctx.total(N.id).count();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r2 = (int) ctx.total(N.id).count();
        }
    }

    /**
     * A worker records a root and two spans with two attributes each on its task lane while the trace's
     * owner renders the trace and totals N. A span not marked live is whole: closed, with both its
     * attributes, each on its own row; no row past the commit is read. Result: the render saw the lane live
     * (1) or not, the spans of N it saw on the worker's lane, and whether every one not live was whole (1).
     */
    @JCStressTest
    @Outcome(id = "0, 0, 1", expect = ACCEPTABLE, desc = "Rendered before the worker recorded")
    @Outcome(id = "0, 3, 1", expect = ACCEPTABLE, desc = "Rendered after, complete")
    @Outcome(id = "1, \\d+, 1", expect = ACCEPTABLE_INTERESTING, desc = "Rendered while the worker recorded: marked live")
    @Outcome(expect = FORBIDDEN, desc = "A span not marked live read in part, a row past the commit, or an attribute on another row")
    @State
    public static class RenderVsCommit {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane root = lane(ctx), lane = lane(ctx);

        {
            root.openRoot(K, 0, -1); // stays open: the trace is rendered while open
        }

        @Actor
        public void worker() {
            lane.owner = Thread.currentThread();
            lane.openRoot(N, 0, -1);
            span(lane, N, 2);
            span(lane, N, 2);
            lane.close(0);
        }

        @Actor
        public void owner(III_Result r) {
            boolean[] live = {false};
            int[] seen = {0};
            boolean[] ok = {true};
            Tempo.Snapshot reader = new Tempo.Snapshot(false); // a render's: read in the owner's scratch
            if (reader.read(ctx, 0, 0, null)) reader.forEachSpan(v -> {
                if (v.shape.lane != 1) return;
                seen[0]++;
                if (v.live()) {
                    live[0] = true;
                    return;
                }
                ok[0] &= v.name() == N && !v.open();
                if (v.depth() > 0) {
                    ok[0] &= v.attributes() == 2;
                    for (int i = 0; i < v.attributes(); i++) ok[0] &= v.longAttribute(i) == v.row - 1;
                }
            });
            long total = ctx.total(N.id).count();
            r.r1 = live[0] ? 1 : 0;
            r.r2 = seen[0];
            r.r3 = ok[0] && total <= 3 ? 1 : 0;
        }
    }
}
