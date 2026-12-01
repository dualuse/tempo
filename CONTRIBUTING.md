# Contributing

Issues and pull requests are welcome. A few rules keep the library small and the format
stable.

## Before you open a pull request

Run what CI runs:

```
./gradlew check                    # unit tests, the golden vectors in Java, the link-base rule, the demos
./gradlew jmhGate                  # cost gate: the four cost promises and the allocation ceilings
./gradlew jcstress                 # concurrency tests of the lane state, handles and tasks
python3 tests/run_golden.py        # vectors, ladder and samples against tools/tempo_ref.py
python3 -m unittest tests.test_cli # the command-line viewer (Python 3.8+)
python3 -m unittest tests.test_check_private  # tools/check-private.sh
node tests/test_parser.mjs && node tests/test_analysis.mjs && node tests/check_spa_parser_sync.mjs
node tests/check_site_headless.mjs   # Tempo Timeline in headless Chrome: samples, themes, phone and desktop
```

- **One file.** The library is `Tempo.java`. It targets Java 11 and has no runtime dependencies.
- **Four cost promises.** They are gates, not goals, and `./gradlew jmhGate` (`CostGate.java`)
  checks each one; see [BENCHMARKS.md](BENCHMARKS.md).
  1. A recorded span allocates 0 B once warm: its handle comes from the thread's pool, its row
     from the lane's pooled chunks, which grow with the trace and go back to the pool when it is
     released. So do phases, attributes and flags, also in a trace of 100,000 spans.
  2. A task allocates one object, itself: the `RunnableTask`, `CallableTask` or supplier task,
     which through `Tempo.executor` is also the `Future`. Running it allocates nothing, on the
     submitting thread or on a thread of its own once that thread has its lane in the trace; the
     lane, set up once per trace and thread, reuses the arrays of the thread's earlier lanes.
  3. A span past the limit (`Options.limit`), cut off and counted in the totals of its name
     only, allocates 0 B and costs at most 6.4 times one `System.nanoTime()` through the static
     API, measured in the same run.
  4. A recorded span through the static API costs at most 6.4 times one `System.nanoTime()`,
     measured in the same run.

  The promises hold with a nested Trace Block (a trace started while another trace is open on
  the thread) open as well: a recorded span, a span cut off or an `add` inside a nested Trace
  Block allocates nothing, a task its one object, and a nested Trace Block one object, its
  `Trace`, which is both its span and its scope. What only a nested Trace Block's totals read
  (its spans and tasks cut off, its `add`s) is an event on its lane, in the lane's pooled chunks,
  so a nested Trace Block called many times per trace allocates per call its `Trace` only, and a
  call costs the same however many came before, while the lane has room for those events (fewer
  events of any kind than four per row and 4,096 besides). Past that room, and for an `add` to a
  nested Trace Block from a task of a nested Trace Block inside it on another thread, they go to
  lane-less totals that each nested Trace Block allocates once. Without a nested Trace Block the
  recording path pays nothing for them; with one, at most the scope bookkeeping. Reading a nested
  Trace Block's totals is as large as the nested Trace Block, not the trace. A render of a large
  trace stays within a gated number of bytes per row, and its time grows about linearly with
  the rows.

  A change that cannot keep a promise is discussed first; a gate is never loosened to let it
  pass. Rendering may allocate its output, within the ceilings of the gate.
- **Exact tests.** Tests use the fake clock (`Options.clock`) and assert exact numbers; no
  sleeps for timing. `Options` are immutable, so a test derives what it needs from a base
  (`opts().strict(true)`) without changing the base.
- **Misuse heals.** Outside strict mode the library never throws into the caller: misuse is
  healed and counted. The one exception is `Tempo.executor` over a null pool, which throws
  `NullPointerException`, as there is no pool to run anything on. In strict mode
  (`Options.strict`) every misuse is an `AssertionError`.
- **The format is a contract.** [FORMAT.md](FORMAT.md) is normative. A change to the wire or
  JSON form changes FORMAT.md, the vectors in `testdata/`, `tools/tempo_ref.py` and both
  viewers in one pull request, and a change to the wire form the Java encoder too.
- **Demos are checked.** Each demo in `src/demo` checks what it claims about its own trace, and
  `./gradlew demos` (part of `check`) runs them all. A change to the API or its behaviour updates
  the demos that show it; see [src/demo/README.md](src/demo/README.md).
- **One style in examples.** The README, the demos and the Javadoc open spans with the static
  call `Tempo.span`, try-with-resources first and `Tempo.run` / `Tempo.call` as the compact form. No example passes a trace or a span into a method; code
  that needs the innermost span asks `Tempo.current()`.
- **One-statement methods on one line.** In `Tempo.java` a method or constructor whose body is a
  single statement is written on one line, `@Override` included, as long as the line stays within
  145 characters: `@Override public String toString() { return text; }`.
- **Invented names only.** Examples, tests, samples and commit messages use made-up span names,
  hosts and timings, never ones taken from a real service.

## Private-term check (maintainers)

`tools/check-private.sh` greps the tracked files and the whole history (`git log --all -p`,
commit messages included) for the patterns of a deny-list kept outside the repository, and
fails on a hit. The list is the file named by `$TEMPO_DENYLIST`, by default
`~/.config/tempo/denylist`: one extended regular expression per line, matched
case-insensitively; blank lines and lines starting with `#` are ignored. Without the file the
check is skipped with a warning. Never commit the list or its terms.

Install it as the pre-push hook of your clone:

```
mkdir -p ~/.config/tempo && $EDITOR ~/.config/tempo/denylist
ln -s ../../tools/check-private.sh .git/hooks/pre-push
```

Git passes the hook the remote's name and URL; the script ignores them.

CI runs the same check on every push to `master`, with the list taken from the repository
secret `TEMPO_DENYLIST` (the file's contents). Forks and pull requests have no such secret, so
there the check is skipped. On CI it prints only file paths and commit ids
(`--names-only`), never the matching text.

## Licence

By contributing you agree that your contribution is licensed under the
[Apache License 2.0](LICENSE).
