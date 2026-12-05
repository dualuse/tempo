package io.github.dualuse.tempo;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;
import org.openjdk.jcstress.infra.results.II_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

/**
 * jcstress tests of the limit: the rows of a trace's limit on its {@link Tempo.Context}, taken by lanes on
 * two threads in batches and given back as a lane goes idle. No row is lost or made: what is recorded, cut
 * off and left always adds up to the limit.
 */
public final class LimitStress {

    static final Tempo.Name N = Tempo.name("stress");

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** The owner opens its lane's root, records {@code spans} spans under it, each a row or cut off, and closes the root. */
    static void spans(Tempo.Lane lane, int spans) {
        lane.openRoot(N, 0, -1);
        for (int i = 0; i < spans; i++) {
            lane.openSpan(N, 0);
            lane.close(1);
        }
        lane.close(0); // idle: what the lane holds goes back
    }

    /**
     * Two lanes take two rows each from a limit of 3. One gets both, the other the last one; never more
     * than the limit in all. Result: what each got, and whether none is left (1).
     */
    @JCStressTest
    @Outcome(id = {"2, 1, 1", "1, 2, 1"}, expect = ACCEPTABLE, desc = "One took two, the other the last one")
    @Outcome(expect = FORBIDDEN, desc = "More handed out than the limit, or a row lost")
    @State
    public static class Take {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().limit(3));
        int a, b;

        @Actor
        public void first() {
            a = ctx.credits(2, ctx.gen);
        }

        @Actor
        public void second() {
            b = ctx.credits(2, ctx.gen);
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = a;
            r.r2 = b;
            r.r3 = ctx.unspent() == 0 ? 1 : 0;
        }
    }

    /**
     * A lane takes two rows while one is left, racing another lane that gives back the two it held: the
     * take and the give-back both land, whatever the order. Result: what the take got (1 before the
     * give-back, 2 after it), and whether the limit balances (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "2, 1"}, expect = ACCEPTABLE, desc = "Took before the give-back, or after it")
    @Outcome(expect = FORBIDDEN, desc = "A row lost or made by the take racing the give-back")
    @State
    public static class TakeAndRefund {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().limit(3));
        final int held = ctx.credits(2, ctx.gen); // the other lane's: one is left
        int got;

        @Actor
        public void take() {
            got = ctx.credits(2, ctx.gen);
        }

        @Actor
        public void refund() {
            ctx.refund(held, ctx.gen);
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r1 = got;
            r.r2 = held == 2 && ctx.unspent() + got == 3 ? 1 : 0;
        }
    }

    /**
     * Two lanes on two threads record four spans each against a limit of 5, a row at a time: exactly 5 are
     * rows, the other 3 cut off, and none is left. Result: the rows of each lane (its root not counted),
     * and whether rows, cut-offs and the limit balance (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 4, 1", "2, 3, 1", "3, 2, 1", "4, 1, 1"}, expect = ACCEPTABLE, desc = "The limit shared, all of it used")
    @Outcome(expect = FORBIDDEN, desc = "More rows than the limit, a row lost, or a span neither recorded nor cut off")
    @State
    public static class Spans {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().limit(5).cpu(false));
        final Tempo.Lane root = lane(ctx), a = lane(ctx), b = lane(ctx); // a and b task lanes: their close keeps the trace open

        @Actor
        public void first() {
            spans(a, 4);
        }

        @Actor
        public void second() {
            spans(b, 4);
        }

        @Arbiter
        public void arbiter(III_Result r) {
            int ra = a.rowCount - 1, rb = b.rowCount - 1;
            r.r1 = ra;
            r.r2 = rb;
            r.r3 = ra + rb == 5 && a.cutOff + b.cutOff == 3 && ctx.unspent() == 0 && a.credit == 0 && b.credit == 0 ? 1 : 0;
        }
    }

    /**
     * Lanes take a limit of 2,048 in batches of 2; 3 rows are left. One lane records a span and gives the
     * row it still holds back as it goes idle, while the other records three spans: it gets that row or
     * not, as the give-back races its take. Result: the rows of each lane, and whether rows, cut-offs and
     * what is left balance (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 2, 1", "0, 3, 1", "1, 1, 1"}, expect = ACCEPTABLE, desc = "Recorded, cut off and left add up to the 3 rows")
    @Outcome(expect = FORBIDDEN, desc = "A row lost or made by a give-back racing a take")
    @State
    public static class BlockGiveBack {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().limit(2048).cpu(false));
        final int spent = ctx.credits(2045, ctx.gen);
        final Tempo.Lane root = lane(ctx), a = lane(ctx), b = lane(ctx); // a and b task lanes: their close keeps the trace open

        @Actor
        public void one() {
            spans(a, 1);
        }

        @Actor
        public void three() {
            spans(b, 3);
        }

        @Arbiter
        public void arbiter(III_Result r) {
            int ra = a.rowCount - 1, rb = b.rowCount - 1;
            r.r1 = ra;
            r.r2 = rb;
            r.r3 = spent == 2045 && ctx.batch == 2 && ra + rb + ctx.unspent() == 3 && ra + a.cutOff == 1 && rb + b.cutOff == 3
                    && a.credit == 0 && b.credit == 0 ? 1 : 0;
        }
    }
}
