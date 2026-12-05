package io.github.dualuse.tempo;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;

import java.util.concurrent.atomic.AtomicLong;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE_INTERESTING;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

/**
 * jcstress tests of a nested Trace Block's identity, its scope record with the stamp of its push, against
 * the record's reuse: the owner pops nested Trace Block N and pushes N' at the same depth, which resets the
 * depth's record, while another thread runs a task of N or adds through N's handle.
 */
public final class ScopeStress {

    /** A span under the calling thread's innermost open span, as a task's body opens one deep in its code. */
    static Tempo.Span here(Tempo.Name n) {
        Tempo.Lane l = Tempo.SLOT.get().current;
        return l == null ? Tempo.NOOP : l.openSpan(n, 0);
    }

    static final Tempo.Name N = Tempo.name("stress"), B = Tempo.name("stress-block"), C = Tempo.name("stress-next"),
            X = Tempo.name("stress-x"), M = Tempo.name("stress-add");

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /** A trace whose clock moves on every read, without CPU time, of {@code options}. */
    static Tempo.Context context(Tempo.Options options) {
        return new Tempo.Context(options.clock(new AtomicLong()::incrementAndGet).cpu(false));
    }

    /**
     * The owner closes nested Trace Block N and opens N' at its depth, while a worker runs a task submitted
     * in N, whose body records one span X. The task enters N while N's record is still N's, or the root once
     * it was reset for N'; it never enters N'. X is in the root once, whatever happened. Result: X in the root;
     * X in N'; whether N' got a new record because the worker was inside N's at the reset (interesting).
     */
    @JCStressTest
    @Outcome(id = "1, 0, 0", expect = ACCEPTABLE, desc = "X once in the root, in N or in nothing nested")
    @Outcome(id = "1, 0, 1", expect = ACCEPTABLE_INTERESTING, desc = "The worker was inside N's record: N' got a new one")
    @Outcome(expect = FORBIDDEN, desc = "X in N', lost from the root, or counted twice")
    @State
    public static class TaskVsPop {
        final Tempo.Context ctx = context(new Tempo.Options());
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Scope n;
        final Tempo.RunnableTask task;

        {
            lane.openRoot(N, 0, -1);
            n = lane.nest(B, 0, Tempo.Options.DEFAULTS).stop();
            task = new Tempo.RunnableTask(lane, N, () -> here(X).close());
        }

        @Actor
        public void owner() {
            lane.close(1);
            lane.nest(C, 0, Tempo.Options.DEFAULTS);
        }

        @Actor
        public void worker() {
            task.run();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            Tempo.Scope next = lane.stopRecord(1);
            r.r1 = (int) ctx.total(X.id).count();
            r.r2 = (int) ctx.total(X.id, next).count();
            r.r3 = next != n ? 1 : 0;
        }
    }

    /**
     * Another thread adds through the handle of nested Trace Block N, whose record a task saw, while the owner
     * closes N and opens N' at its depth, which takes the same handle and resets the depth's record. The add
     * counts in the root once: in N too (or, N's record reset under it, in the root alone), or through the
     * handle bound again, in N' (interesting); or, read while the open was under way, it is refused as stale
     * and counted as misuse. Never both, never neither. Result: in the root; in N'; misuse counted.
     */
    @JCStressTest
    @Outcome(id = "1, 0, 0", expect = ACCEPTABLE, desc = "Added in the root, and in N or in nothing nested")
    @Outcome(id = "1, 1, 0", expect = ACCEPTABLE_INTERESTING, desc = "Added through the handle reissued for N'")
    @Outcome(id = "0, 0, 1", expect = ACCEPTABLE, desc = "Read during the open: refused as stale, counted")
    @Outcome(expect = FORBIDDEN, desc = "Lost, added and counted, or counted twice")
    @State
    public static class AddVsPop {
        final Tempo.Context ctx = context(new Tempo.Options());
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Span h;

        {
            lane.openRoot(N, 0, -1);
            h = lane.nest(B, 0, Tempo.Options.DEFAULTS);
            new Tempo.RunnableTask(lane, N, () -> { }); // never run: N's record is shared from now on
        }

        @Actor
        public void owner() {
            lane.close(1);
            lane.nest(C, 0, Tempo.Options.DEFAULTS);
        }

        @Actor
        public void other() {
            h.add(M, 5);
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = (int) ctx.total(M.id).count();
            r.r2 = (int) ctx.total(M.id, lane.stopRecord(1)).count();
            r.r3 = ctx.misuses();
        }
    }

    /**
     * As {@link AddVsPop} in a strict trace, where every record has a handle of its own: N's handle is never
     * N''s, so the add counts in the root (and N), or is refused as stale and counted, never in N'. Result:
     * in the root; in N'; misuse counted.
     */
    @JCStressTest
    @Outcome(id = "1, 0, 0", expect = ACCEPTABLE, desc = "Added in the root, and in N or in nothing nested")
    @Outcome(id = "0, 0, 1", expect = ACCEPTABLE, desc = "After N closed: refused as stale, counted")
    @Outcome(expect = FORBIDDEN, desc = "In N' without its handle, lost, added and counted, or counted twice")
    @State
    public static class StrictAddVsPop {
        final Tempo.Context ctx = context(new Tempo.Options().strict(true));
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Span h;

        {
            lane.openRoot(N, 0, -1);
            h = lane.nest(B, 0, Tempo.Options.DEFAULTS);
        }

        @Actor
        public void owner() {
            lane.close(1);
            lane.nest(C, 0, Tempo.Options.DEFAULTS);
        }

        @Actor
        public void other() {
            try {
                h.add(M, 5);
            } catch (AssertionError stale) { // strict: counted, then thrown
            }
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = (int) ctx.total(M.id).count();
            r.r2 = (int) ctx.total(M.id, lane.stopRecord(1)).count();
            r.r3 = ctx.misuses();
        }
    }

    /**
     * A worker runs a task of trace A, whose body records one span X, while the owner closes A and starts
     * trace B in the same pooled context, with the same pooled lane. The task records in A or nothing; B
     * never shows its rows, its queue wait, its credits or a misuse. Result: X counted in B; B's registry
     * holds its root lane alone (1); B's limit untouched, no wait and no misuse in B (1).
     */
    @JCStressTest
    @Outcome(id = "0, 1, 1", expect = ACCEPTABLE, desc = "B untouched by the straggler")
    @Outcome(expect = FORBIDDEN, desc = "B shows the straggler's rows, total, credits, lane or misuse")
    @State
    public static class StragglerVsReuse {
        final Tempo.Options options = new Tempo.Options().clock(new AtomicLong()::incrementAndGet).cpu(false);
        final Tempo.ThreadSlot slot = new Tempo.ThreadSlot();
        final Tempo.Context ctx = slot.takeContext();
        final Tempo.Lane root;
        final Tempo.RunnableTask task;

        {
            ctx.start(options, 0);
            root = slot.takeLane(ctx, ctx.gen);
            ctx.register(root, root.gen);
            ctx.scope.lane = root;
            root.openRoot(N, 0, -1);
            task = new Tempo.RunnableTask(root, N, () -> { // a span, then misuse: closed again, and a null name
                Tempo.Span x = here(X);
                x.close();
                x.close();
                here((Tempo.Name) null).close(); // a null name: misuse
            });
        }

        @Actor
        public void owner() {
            root.close(0); // A closes: its context and lane go back to the slot
            Tempo.Context b = slot.takeContext();
            b.start(options, 0);
            Tempo.Lane l = slot.takeLane(b, b.gen);
            b.register(l, l.gen);
            b.scope.lane = l;
            l.openRoot(N, 0, -1);
        }

        @Actor
        public void worker() {
            task.run();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = (int) ctx.total(X.id).count(); // ctx is B's now: the slot's one context
            r.r2 = ctx.count();
            r.r3 = ctx.unspent() == options.limit && ctx.total(N.id).waitSum() == 0 && ctx.misuses() == 0
                    && (int) ctx.lanesById()[0].committed() == 0 ? 1 : 0; // B's lane: its root's row, no event
        }
    }
}
