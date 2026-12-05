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
 * jcstress tests of the scope records of nested Trace Blocks: the record a task carries to the thread
 * where it runs (drawn and cut off), and a nested Trace Block's totals read while its task still records.
 */
public final class BlockStress {

    /** A span under the calling thread's innermost open span, as a task's body opens one deep in its code. */
    static Tempo.Span here(Tempo.Name n) {
        Tempo.Lane l = Tempo.SLOT.get().current;
        return l == null ? Tempo.NOOP : l.openSpan(n, 0);
    }

    static final Tempo.Name N = Tempo.name("stress"), B = Tempo.name("stress-block");

    /** An open root lane with a nested Trace Block open on it, of {@code options}: its scope record. */
    static Tempo.Scope block(Tempo.Lane lane, Tempo.Options options) {
        lane.openRoot(N, 0, -1);
        return lane.nest(B, 0, options).stop();
    }

    /** The subtree of nested Trace Block {@code block} now, read from any thread. */
    static Tempo.Snapshot snapshot(Tempo.Context ctx, Tempo.Scope block) {
        return Tempo.Snapshot.of(ctx, block.lane.id, block.row, block);
    }

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** A trace whose clock moves on every read, without CPU time, with {@code limit}. */
    static Tempo.Context context(int limit) {
        return new Tempo.Context(new Tempo.Options().clock(new AtomicLong()::incrementAndGet).cpu(false).limit(limit));
    }

    /**
     * Two workers run, each on its own thread, a task submitted in the nested Trace Block and one submitted
     * after it closed: each task carries its scope to the lane it runs in, and its run is linked to its
     * record in the nested Trace Block, so the nested Trace Block counts its own task only, wherever it ran,
     * and the trace both. Result: the nested Trace Block's count, the trace's count.
     */
    @JCStressTest
    @Outcome(id = "1, 2", expect = ACCEPTABLE, desc = "The nested Trace Block counts its task, the trace both")
    @Outcome(expect = FORBIDDEN, desc = "A task counted in the wrong scope, or lost")
    @State
    public static class TaskScope {
        final Tempo.Context ctx = context(512);
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Scope block = block(lane, new Tempo.Options());
        final Tempo.RunnableTask inside = new Tempo.RunnableTask(lane, N, () -> { });
        final Tempo.RunnableTask after;

        {
            lane.close(block.depth); // popped, its record still readable: no push at its depth since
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
     * A task of the nested Trace Block cut off past the limit runs on a worker while the submitter keeps
     * cutting off tasks in the nested Trace Block. The task still runs in the nested Trace Block, its run in
     * an entry of the worker's lane that its totals read. Result: the nested Trace Block's count, the
     * trace's count of tasks that ran.
     */
    @JCStressTest
    @Outcome(id = "1, 1", expect = ACCEPTABLE, desc = "The task cut off ran in the nested Trace Block")
    @Outcome(expect = FORBIDDEN, desc = "It ran in the wrong scope, or was lost")
    @State
    public static class CutOffTaskScope {
        static final Tempo.Name[] MORE = new Tempo.Name[40];

        static {
            for (int i = 0; i < MORE.length; i++) MORE[i] = Tempo.name("stress-more-" + i);
        }

        final Tempo.Context ctx = context(0);
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Scope block = block(lane, new Tempo.Options());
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
     * A nested Trace Block's totals, read in place and through a snapshot, while its task records a span in it on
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
        final Tempo.Scope block = block(lane, new Tempo.Options());
        final Tempo.RunnableTask task = new Tempo.RunnableTask(lane, N, () -> here(S).close());

        @Actor
        public void worker() {
            task.run();
        }

        @Actor
        public void reader(III_Result r) {
            r.r1 = (int) ctx.total(S.id, block).count();
            r.r2 = (int) snapshot(ctx, block).total(S).count();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r3 = (int) Math.min(ctx.total(S.id, block).count(), snapshot(ctx, block).total(S).count());
        }
    }
}
