package io.github.dualuse.tempo;

/**
 * Tests: spans and tasks opened at the calling thread's innermost open span, read through Tempo's internals.
 * The public API opens a span only on a handle ({@code t.span(...)}) and a task only with a body ({@link
 * Tempo#runnable}); many tests open spans deep in helper code, or begin a task by hand at a chosen moment,
 * and do so through this class.
 */
final class Here {
    private Here() {}

    /** The calling thread's innermost open span, or {@link Tempo#NOOP} outside a trace. */
    static Tempo.Span current() {
        Tempo.Lane l = Tempo.SLOT.get().current;
        return l == null ? Tempo.NOOP : l.handles[l.depth - 1];
    }

    /** Opens a span under the calling thread's innermost open span; {@link Tempo#NOOP} outside a trace. */
    static Tempo.Span span(Tempo.Name name) {
        Tempo.Lane l = Tempo.SLOT.get().current;
        return l != null ? l.openSpan(name, 0) : Tempo.NOOP;
    }

    /** Like {@link #span(Tempo.Name)}, the name looked up as {@link Tempo.Span#span(String)} looks it up. */
    static Tempo.Span span(String name) {
        Tempo.Lane l = Tempo.SLOT.get().current;
        return l != null ? l.openSpan(name) : Tempo.NOOP;
    }

    /** {@link Tempo.Span#span(Tempo.Name, Tempo.ThrowingRunnable)} on the innermost open span. */
    static <E extends Exception> void span(Tempo.Name name, Tempo.ThrowingRunnable<E> body) throws E { current().span(name, body); }

    static <E extends Exception> void span(String name, Tempo.ThrowingRunnable<E> body) throws E { current().span(name, body); }

    /** {@link Tempo.Span#span(Tempo.Name, Tempo.ThrowingSupplier)} on the innermost open span. */
    static <T, E extends Exception> T span(Tempo.Name name, Tempo.ThrowingSupplier<T, E> body) throws E { return current().span(name, body); }

    static <T, E extends Exception> T span(String name, Tempo.ThrowingSupplier<T, E> body) throws E { return current().span(name, body); }

    /**
     * A task without a body under the innermost open span, which a test begins by hand ({@link Tempo.Task#begin()}
     * returns its span, null if it lost to a cancel) on the thread and at the moment it chooses.
     */
    static Tempo.Task task(Tempo.Name name) { return new Tempo.Task(name, null, 0); }

    static Tempo.Task task(String name) { return new Tempo.Task(null, name, 0); }

    /**
     * The task of an executor's {@code submit(Callable)} for {@code body}, made here rather than by the executor:
     * a task and its own future, which a pool runs as a {@link Runnable}; a throwable stays in the future.
     */
    static <V> Tempo.CallTask<V> callable(Tempo.Name name, java.util.concurrent.Callable<V> body) { return new Tempo.CallTask<>(name, body); }

    /** Whether {@code s} records into a trace: not {@link Tempo#NOOP}, and its trace not closed. */
    static boolean recording(Tempo.Span s) { return s.lane != null && !s.lane.retired(); }

    /** Visits the phases of the trace's root (or of a nested Trace Block's row): name, start and duration. */
    static void forEachPhase(Tempo.Trace t, PhaseVisitor visitor) {
        Tempo.Tops tops = t.tops(new Tempo.Tops());
        for (int i = 0; i < tops.n; i++) visitor.visit(Tempo.Name.byId(tops.name[i]), tops.start[i], tops.dur[i]);
    }

    /** Like {@link #forEachPhase(Tempo.Trace, PhaseVisitor)} of a copy. */
    static void forEachPhase(Tempo.Snapshot s, PhaseVisitor visitor) {
        Tempo.Tops tops = s.tops(new Tempo.Tops());
        for (int i = 0; i < tops.n; i++) visitor.visit(Tempo.Name.byId(tops.name[i]), tops.start[i], tops.dur[i]);
    }

    /** Receives a phase of a trace's root. */
    @FunctionalInterface
    interface PhaseVisitor {
        void visit(Tempo.Name name, long startNanos, long durationNanos);
    }
}
