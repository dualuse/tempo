package io.github.dualuse.tempo;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;
import org.openjdk.jcstress.infra.results.II_Result;

import java.util.concurrent.atomic.AtomicLong;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

/**
 * jcstress tests of the scope state of nested Trace Blocks: a nested Trace Block's sub-budget taken from
 * the trace's by lanes on two threads and given back, the scope a task carries to the thread where it runs
 * (drawn and cut off), and a nested Trace Block's totals read while its task still records.
 */
public final class BlockStress {

    static final Tempo.Name N = Tempo.name("stress"), B = Tempo.name("stress-block");

    /** An open root lane of {@code ctx} with a block open on it, of {@code options}. */
    static Tempo.Trace block(Tempo.Context ctx, Tempo.Lane lane, Tempo.Options options) {
        lane.openRoot(N, 0, -1);
        Tempo.Trace t = new Tempo.Trace(lane, ctx, lane.depth, lane.scope, options);
        lane.nest(t, B, 0);
        return t;
    }

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** A trace whose clock moves on every read, without CPU time, with {@code budget}. */
    static Tempo.Context context(int budget) {
        return new Tempo.Context(new Tempo.Options().clock(new AtomicLong()::incrementAndGet).cpu(false).budget(budget));
    }

    /**
     * A lane of the block takes its sub-budget (2) twice, one at a time, while a lane of the trace outside
     * the block takes from the trace's budget (2). The block never draws more than the trace has left and
     * no credit is lost or made. Result: what the block's lane got, what the trace's lane got, and whether
     * both budgets balance (1).
     */
    @JCStressTest
    @Outcome(id = {"2, 0, 1", "1, 1, 1"}, expect = ACCEPTABLE, desc = "The block took the trace's last credits, or shared them")
    @Outcome(expect = FORBIDDEN, desc = "More handed out than the trace had, or a budget out of balance")
    @State
    public static class SubBudget {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().budget(2));
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Trace block = block(ctx, lane, new Tempo.Options().budget(2));
        int inBlock, outside;

        @Actor
        public void blockLane() {
            inBlock = block.credits() + block.credits();
        }

        @Actor
        public void traceLane() {
            outside = ctx.root.credits();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = inBlock;
            r.r2 = outside;
            r.r3 = ctx.unspent() + inBlock + outside == 2 && block.unspent() + inBlock == 2 ? 1 : 0;
        }
    }

    /**
     * Two workers run, each on its own thread, a task submitted in the block and one submitted after it
     * closed: each task carries its scope to the lane it runs in, and its run is linked to its record in
     * the block, so the block counts its own task only, wherever it ran, and the trace both. Result: the
     * block's count, the trace's count.
     */
    @JCStressTest
    @Outcome(id = "1, 2", expect = ACCEPTABLE, desc = "The block counts its task, the trace both")
    @Outcome(expect = FORBIDDEN, desc = "A task counted in the wrong scope, or lost")
    @State
    public static class TaskScope {
        final Tempo.Context ctx = context(512);
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Trace block = block(ctx, lane, new Tempo.Options());
        final Tempo.RunnableTask inside = new Tempo.RunnableTask(lane, N, () -> { });
        final Tempo.RunnableTask after;

        {
            lane.close(block.depth);
            after = new Tempo.RunnableTask(lane, N, () -> { });
        }

        @Actor
        public void first() {
            inside.run();
        }

        @Actor
        public void second() {
            after.run();
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r1 = (int) ctx.total(N.id, block).count();
            r.r2 = (int) ctx.total(N.id).count(); // the root, still open, is not counted
        }
    }

    /**
     * A lane of the block takes a block of its sub-budget (2) while the trace has 1 credit left, so it gives
     * back what the trace could not hand it, and races another lane of the block refunding the 2 it held:
     * the give-back and the refund both land, whatever the order. Result: what the block's lane got (1 if
     * the trace had only 1 left, 2 after the refund), and whether both budgets balance (1).
     */
    @JCStressTest
    @Outcome(id = {"1, 1", "2, 1"}, expect = ACCEPTABLE, desc = "Took before the refund (one, the rest given back) or after it")
    @Outcome(expect = FORBIDDEN, desc = "A credit lost or made by the give-back racing the refund")
    @State
    public static class SubBudgetRefund {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options().budget(3));
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Trace block = block(ctx, lane, new Tempo.Options().budget(128)); // takes 2 at a time
        final int held = block.credits(); // the other lane's: the trace has 1 left
        int got;

        @Actor
        public void take() {
            got = block.credits();
        }

        @Actor
        public void refund() {
            block.refund(held);
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r1 = got;
            r.r2 = held == 2 && ctx.unspent() + got == 3 && block.unspent() + got == 128 ? 1 : 0;
        }
    }

    /**
     * A task of the block cut off past the budget runs on a worker while the submitter keeps cutting off
     * tasks in the block. The task still runs in the block, its run in an entry of the worker's lane that
     * the block's totals read. Result: the block's count, the trace's count of tasks that ran.
     */
    @JCStressTest
    @Outcome(id = "1, 1", expect = ACCEPTABLE, desc = "The task cut off ran in the block")
    @Outcome(expect = FORBIDDEN, desc = "It ran in the wrong scope, or was lost")
    @State
    public static class CutOffTaskScope {
        static final Tempo.Name[] MORE = new Tempo.Name[40];

        static {
            for (int i = 0; i < MORE.length; i++) MORE[i] = Tempo.name("stress-more-" + i);
        }

        final Tempo.Context ctx = context(0);
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Trace block = block(ctx, lane, new Tempo.Options());
        final Tempo.RunnableTask first = new Tempo.RunnableTask(lane, N, () -> { });

        @Actor
        public void worker() {
            first.run();
        }

        @Actor
        public void submitter() { // the lane's one writer from now on
            for (Tempo.Name n : MORE) new Tempo.RunnableTask(lane, n, () -> { });
        }

        @Arbiter
        public void arbiter(II_Result r) {
            r.r1 = (int) ctx.total(N.id, block).count();
            r.r2 = (int) ctx.total(N.id).count();
        }
    }

    /**
     * A block's totals, read in place and through a snapshot, while its task records a span in it on
     * another thread: each read sees the span ended or not, never fails, and once the task is done both
     * count it. Result: the live count, the snapshot's count, the count once done.
     */
    @JCStressTest
    @Outcome(id = {"0, 0, 1", "0, 1, 1", "1, 0, 1", "1, 1, 1"}, expect = ACCEPTABLE, desc = "Each read before or after the span ended")
    @Outcome(expect = FORBIDDEN, desc = "A read saw more than there is, or the span was lost")
    @State
    public static class TotalWhileRecording {
        static final Tempo.Name S = Tempo.name("stress-span");
        final Tempo.Context ctx = context(512);
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Trace block = block(ctx, lane, new Tempo.Options());
        final Tempo.RunnableTask task = new Tempo.RunnableTask(lane, N, () -> Tempo.span(S).close());

        @Actor
        public void worker() {
            task.run();
        }

        @Actor
        public void reader(III_Result r) {
            r.r1 = (int) ctx.total(S.id, block).count();
            r.r2 = (int) block.snapshot().total(S).count();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r3 = (int) Math.min(ctx.total(S.id, block).count(), block.snapshot().total(S).count());
        }
    }
}
