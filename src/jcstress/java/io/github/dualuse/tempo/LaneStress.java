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
 * jcstress tests of the lane state (IDLE, ACTIVE, RETIRED), the commit protocol and the pooled arrays of a
 * retired lane; {@link TaskStress} has the task state.
 */
public final class LaneStress {

    static final Tempo.Name N = Tempo.name("stress"), K = Tempo.name("stress-key");

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** A lane whose chunk directories start with one entry, so its 257th row and event grow them. */
    static Tempo.Lane small(Tempo.Context ctx) {
        Tempo.ThreadSlot slot = new Tempo.ThreadSlot();
        slot.giveKit(new Tempo.Kit(1));
        return ctx.register(new Tempo.Lane(ctx, slot));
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
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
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
     * A late annotation by the owner (IDLE to ACTIVE and back) races release(). Whoever moves the lane,
     * it ends RETIRED with its chunks returned, exactly once. Result: the owner got in (1) or was
     * refused, and the lane retired with its chunk table cleared (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "0, 1"}, expect = ACCEPTABLE, desc = "Retired, by the owner or by release()")
    @Outcome(expect = FORBIDDEN, desc = "A lane left unretired, or retired with its chunks")
    @State
    public static class Retire {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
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
        public void release() {
            ctx.release();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r2 = lane.retired() && lane.rows[0] == null ? 1 : 0;
        }
    }

    /**
     * A straggler registers a lane and opens a task in it while release() walks the registry. The task
     * either records in a lane that retires when it ends, or is refused. Result: recorded (1) or not, and
     * every lane retired (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "0, 1"}, expect = ACCEPTABLE, desc = "Every lane retired")
    @Outcome(expect = FORBIDDEN, desc = "A lane left unretired")
    @State
    public static class Register {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane first = lane(ctx);
        Tempo.Lane late;

        @Actor
        public void straggler(II_Result r) {
            Tempo.Lane l = lane(ctx);
            late = l;
            if (l != null && l.openRoot(N, 0, -1) != Tempo.NOOP) {
                l.close(0);
                r.r1 = 1;
            }
        }

        @Actor
        public void release() {
            ctx.release();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r2 = first.retired() && (late == null || late.retired()) ? 1 : 0;
        }
    }

    /**
     * A retired lane's arrays go to its owner's next lane. The owner records 5 spans of N in a lane of a
     * second trace, which takes the arrays of the first trace's lane if release() has retired it by then,
     * while a reader totals N in the first trace, which has 3. The reader sees the first trace's 3 or,
     * released, none: never the second trace's spans. Result: the reader's count, the second trace's
     * count, and whether the second lane took the first one's arrays (1).
     */
    @JCStressTest
    @Outcome(id = {"3, 5, 0", "0, 5, 0"}, expect = ACCEPTABLE, desc = "The first trace's count, or none once released")
    @Outcome(id = {"3, 5, 1", "0, 5, 1"}, expect = ACCEPTABLE_INTERESTING, desc = "The same, the arrays reused")
    @Outcome(expect = FORBIDDEN, desc = "The reader saw the second trace's spans, or the second trace lost some")
    @State
    public static class Reuse {
        final Tempo.ThreadSlot slot = new Tempo.ThreadSlot();
        final Tempo.Context first = new Tempo.Context(new Tempo.Options()), second = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane a = first.register(new Tempo.Lane(first, slot));
        Tempo.Lane b;

        {
            a.openRoot(K, 0, -1);
            for (int i = 0; i < 3; i++) {
                a.openSpan(N, 0);
                a.close(1);
            }
            a.close(0);
        }

        @Actor
        public void owner() {
            Tempo.Lane l = second.register(new Tempo.Lane(second, slot));
            l.openRoot(K, 0, -1);
            for (int i = 0; i < 5; i++) {
                l.openSpan(N, 0);
                l.close(1);
            }
            l.close(0);
            b = l;
        }

        @Actor
        public void release() {
            first.release();
        }

        @Actor
        public void reader(III_Result r) {
            r.r1 = (int) first.total(N.id).count();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r2 = (int) second.total(N.id).count();
            r.r3 = b.rows == a.rows ? 1 : 0;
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
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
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
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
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
}
