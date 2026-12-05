package io.github.dualuse.tempo;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.III_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE_INTERESTING;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

/**
 * jcstress tests of the handles per depth: a stale {@code set} races the lane retiring, and a foreign
 * {@code add} through a closed handle races the owner opening its depth again.
 */
public final class HandleStress {

    static final Tempo.Name N = Tempo.name("stress"), K = Tempo.name("stress-key"), M = Tempo.name("stress-add");

    static Tempo.Lane lane(Tempo.Context ctx) {
        return ctx.register(new Tempo.Lane(ctx, new Tempo.ThreadSlot()));
    }

    /**
     * The owner calls {@code set} on a closed span of its task lane, idle, while the trace's close retires
     * the lane. The set is refused and counted as misuse once, whether the lane has retired or not, never
     * recorded; the handle stays its depth's own, and the lane retires. Result: 2 refused and counted once; the handle still the lane's (1);
     * retired (1).
     */
    @JCStressTest
    @Outcome(id = "2, 1, 1", expect = ACCEPTABLE, desc = "Refused and counted once; the lane retired")
    @Outcome(expect = FORBIDDEN, desc = "A set recorded after close, lost, or counted twice, or the lane left unretired")
    @State
    public static class StaleSet {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane root = lane(ctx), lane = lane(ctx); // lane: a task lane, id 1
        final Tempo.Span h;

        {
            lane.openRoot(N, 0, -1);
            h = lane.openSpan(N, 0);
            lane.close(1);
            lane.close(0);
        }

        @Actor
        public void owner() {
            lane.owner = Thread.currentThread(); // the actor thread stands in for the lane's owner
            h.set(K, 42);
        }

        @Actor
        public void close() {
            ctx.close();
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = lane.eventCount + 2 * ctx.misuses();
            r.r2 = h.lane == lane ? 1 : 0;
            r.r3 = lane.retired() ? 1 : 0;
        }
    }

    /**
     * Another thread calls {@code add} through the handle of a closed span while the owner opens a span at
     * the same depth, which takes the same handle with a new stamp. The add reaches the trace, as an add
     * after close does, either before the new open or, the handle bound again, through the new span; or,
     * read while the open was under way, it is refused as stale and counted as misuse. Never both, never
     * neither. Result: the handle recycled (1); the add in the trace's total (1); misuse counted (1).
     */
    @JCStressTest
    @Outcome(id = "1, 1, 0", expect = ACCEPTABLE, desc = "Added, through the closed span or the new one")
    @Outcome(id = "1, 0, 1", expect = ACCEPTABLE_INTERESTING, desc = "Read during the open: refused as stale, counted")
    @Outcome(expect = FORBIDDEN, desc = "Lost, or added and counted, or the handle not recycled")
    @State
    public static class StaleAdd {
        final Tempo.Context ctx = new Tempo.Context(new Tempo.Options());
        final Tempo.Lane lane = lane(ctx);
        final Tempo.Span h;
        Tempo.Span issued;

        {
            lane.openRoot(N, 0, -1);
            h = lane.openSpan(N, 0);
            lane.close(1);
        }

        @Actor
        public void owner() {
            issued = lane.openSpan(N, 0);
        }

        @Actor
        public void other() {
            h.add(M, 5);
        }

        @Arbiter
        public void arbiter(III_Result r) {
            r.r1 = issued == h ? 1 : 0;
            r.r2 = (int) ctx.total(M.id).count();
            r.r3 = ctx.misuses();
        }
    }
}
