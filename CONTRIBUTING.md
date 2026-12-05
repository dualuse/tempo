# Contributing

Issues and pull requests are welcome. A few rules keep the library small and the format
stable.

## Before you open a pull request

Run what CI runs:

```
./gradlew check                    # unit tests, the golden vectors in Java, the link-base rule, the demos
./gradlew jmhGate                  # cost gate: the six cost promises
./gradlew jcstress                 # concurrency tests of the lane state, handles and tasks
python3 tests/run_golden.py        # vectors, ladder and samples against tools/tempo_ref.py
python3 -m unittest tests.test_cli # the command-line viewer (Python 3.8+)
python3 -m unittest tests.test_check_private  # tools/check-private.sh
node tests/test_parser.mjs && node tests/test_analysis.mjs && node tests/check_spa_parser_sync.mjs
node tests/check_site_headless.mjs   # Tempo Timeline in headless Chrome: samples, themes, phone and desktop
```

- **One file.** The library is `Tempo.java`. It targets Java 11 and has no runtime dependencies.
- **Six cost promises.** They are gates, not goals, and `./gradlew jmhGate` (`CostGate.java`)
  checks each one, times as a ratio to one `System.nanoTime()` measured in the same run; see
  [BENCHMARKS.md](BENCHMARKS.md).
  1. **0 B once warm** for `t.span` (open and close, also `t.span(name, body)`), `phase`, `done`,
     `set`, `add`, `fail` and `waiting`, a span cut off past the limit or a sub-cap, a nested
     `Tempo.trace` (open and close) and a root trace's start and close; also in a trace of 100,000
     spans. A span takes its depth's pooled handle and writes into its lane's pooled chunks; a
     nested trace takes its depth's handle and scope record; a root takes its context, lane and
     handle from the thread's pools, and its close gives them back.
  2. **A task allocates one object, itself**: the `RunnableTask` or `SupplierTask`, which through
     `Tempo.executor` is also the `Future`. Running it allocates nothing once the thread has its
     lane in the trace, which it takes from its own pool.
  3. **A span cut off** past the limit or a sub-cap costs at most 6.4 times one `System.nanoTime()`.
  4. **`t.span`** (open and close) costs at most 6.4 times one `System.nanoTime()`.
  5. **A nested `Tempo.trace`** (open and close) costs at most 8 times one `System.nanoTime()`.
  6. **A render** (`toHeader`, `toLink`, `toRuntime`, `toServerTiming`) allocates only its result
     String, for a small trace and for traces of 10,000 and 100,000 rows; `forEachSpan` allocates
     nothing. A render reads the lanes in place into a per-thread scratch that it keeps.

  The gate also holds a nested Trace Block called many times in a trace to a cost flat in the
  calls, its `total` to the `Total` it returns, and the render of a large trace to a time about
  linear in its rows. A change that cannot keep a promise is discussed first; a gate is never
  loosened to let it pass, and a new benchmark's gate is set by the promise, not by what it
  measures.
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
- **One style in examples.** The README, the demos and the Javadoc open a trace with
  `Tempo.trace` in try-with-resources and spans on its handle, `t.span(name)` in
  try-with-resources first and `t.span(name, body)` as the compact form. No example passes a trace
  or a span into a method to record on it: code further down that has no handle opens a trace of
  its own, a nested Trace Block inside a request. A trace is read where it is open, or in the
  `Options.onClose` consumer it is handed as it closes.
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
