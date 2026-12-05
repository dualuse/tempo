package io.github.dualuse.tempo;

/**
 * Tests: a trace read after it closed. A trace's handle is stale once the trace closes (its context, lanes and
 * handles go back to the thread's pools), so a test that checks a closed trace keeps it: this reads the trace
 * itself while it is readable, and afterwards the {@link Tempo.Snapshot} taken as the trace's root closed
 * (after its {@code onClose}). A nested Trace Block reads on after its own close, as its handle does, until
 * its depth opens again (then, as its handle, empty and misuse) or the root closes (then the copy).
 */
final class Kept {
    private final Tempo.Trace trace;
    private final Tempo.Context ctx;
    private final long stamp; // the handle's as it was kept: handles are recycled, so another stamp is another trace
    private Tempo.Snapshot copy;
    private int dropped;

    private Kept(Tempo.Trace trace) {
        this.trace = trace;
        this.ctx = trace.ctx();
        this.stamp = trace.stamp;
    }

    /** Keeps {@code t}, an open trace or nested Trace Block; null for null. */
    static Kept of(Tempo.Trace t) {
        if (t == null) return null;
        Kept k = new Kept(t);
        boolean nested = t.lane != null && (t.depth != 0 || t.lane.id != 0);
        t.keep(x -> k.copy(), nested); // a nested Trace Block is copied as the trace's root closes, if still readable
        return k;
    }

    /** Copies the trace while it is still readable. */
    private void copy() {
        if (!live()) return;
        copy = trace.snapshot();
        dropped = trace.dropped();
    }

    private boolean live() { return trace.stamp == stamp && trace.readable(); }

    /** Whether the trace has closed. */
    boolean closed() { return copy != null; }

    Tempo.Snapshot snapshot() { return live() || copy == null ? trace.snapshot() : copy; }

    String toHeader() { return snapshot().toHeader(); }

    String toHeader(int maxBytes) { return snapshot().toHeader(maxBytes); }

    String toLink() { return snapshot().toLink(); }

    String toLink(String base) { return snapshot().toLink(base); }

    String toRuntime(int digits) { return snapshot().toRuntime(digits); }

    String toRuntime(int digits, long totalNanos) { return snapshot().toRuntime(digits, totalNanos); }

    String toServerTiming() { return snapshot().toServerTiming(); }

    void forEachSpan(Tempo.SpanVisitor visitor) { snapshot().forEachSpan(visitor); }

    void forEachPhase(Here.PhaseVisitor visitor) { Here.forEachPhase(snapshot(), visitor); }

    Tempo.Total total(Tempo.Name name) { return live() || copy == null ? trace.total(name) : copy.total(name); }

    Tempo.Total total(String name) { return live() || copy == null ? trace.total(name) : copy.total(name); }

    int cutOff() { return live() || copy == null ? trace.cutOff() : copy.cutOff(); }

    long elapsedNanos() { return live() || copy == null ? trace.elapsedNanos() : copy.elapsedNanos(); }

    /** The trace's misuses: counted on, also after the close, until its context is taken for another trace. */
    int misuses() { return ctx.misuses(); }

    int dropped() { return live() || copy == null ? trace.dropped() : dropped; }

    Tempo.Context ctx() { return ctx; }
}
