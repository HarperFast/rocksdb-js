# Benchmark CLI design notes

## Benchmark ids are static

A benchmark's id is its describe path plus its name (`benchmarkId` in `src/harness/registry.ts`),
and the manifest lists every id at build time by importing the built suites in collect mode
(`scripts/generate-manifest.ts`). Collect mode loads neither Vitest nor rocksdb-js, and the result
document must list every manifest id for its mode (`assembleResults` in `src/result.ts`). So a suite
registers its benchmarks synchronously from static data and touches the library only inside a
callback: an id that depends on the loaded release (a loop over `supportedCompression`, for example)
would differ between releases and fail every run that did not match the build machine. A release
that cannot run a benchmark skips it, through `requires` or `skipIf`. The manifest marks which
benchmarks declare a `skipIf` (`skippable`), and only those may report another skip reason, so a
skip is never a way to leave a benchmark out of a complete run.

A mode-filtered benchmark is still registered, as a skipped test (`defineBenchmark` in
`src/harness/index.ts`): Vitest fails a describe left with no tests.

## Feature gates come from the table, not from probing

`requires` resolves through `FEATURES` in `src/features.ts`, a semver range per feature, built from
the published packages. A runtime check is not enough on its own: releases accept and ignore unknown
open options, so a benchmark gated only on a probe would run, and publish numbers, for a feature the
release lacks. The CLI passes the resolved list to the harness in `ROCKSDB_JS_BENCH_FEATURES`.

## The server applies the CLI's rules

`src/rules.ts` holds the rules the results server also enforces: feature resolution, skip reasons,
run matching and the profile hash. `scripts/sync-app.ts` copies it, with `src/contract.ts`, into
`benchmark/app/shared/`, and `pnpm check` fails when the copy differs, so it imports only `semver`,
`node:crypto` and the contract. A run resolves its features from the manifest's table
(`benchmarkRelease` in `src/commands/run.ts`), the table the server reads from the published
manifest, so what `assembleResults` builds is what `completenessProblems` accepts
(`test/rules.test.ts`).

## The workload hash covers what a benchmark executes

`workloadHash` (`src/workload.ts`) covers the built suite file and every module it reaches through
relative imports, plus the two modules started by path rather than imported: the runner, which holds
the Vitest options, and the worker entry. It also covers the Vitest and Tinybench versions the
manifest was built with. Tinybench is pinned, but an installed CLI can still resolve another copy,
so `runReleases` (`src/commands/run.ts`) refuses to start when the resolved versions differ, and
`benchmarkRelease` checks again against what the runner loaded. Trend lines connect only equal
hashes. Two consequences:

- Anything a benchmark's behavior depends on must be reachable that way, and its test data must come
  from the harness's seeded `random()` (seeded from the id), not `Math.random()` in setup.
- The harness must not import CLI modules such as `features.ts`: every change to them would change
  every hash and restart every series.

## Nothing outside the result's identity reaches the measurement

The benchmark process gets an allowlisted environment (`runnerEnv` in `src/config.ts`), not the
user's: rocksdb-js reads tuning and test switches from `ROCKSDB_JS_*` variables and Node.js reads
`NODE_OPTIONS`, and an inherited one would change what is measured while the result claims the
release's defaults. For the same reason `acquireRunLock` (`src/lock.ts`) allows one run per cache
directory: two would measure each other. It does not exclude a run by another user or with another
`XDG_CACHE_HOME`.

A run deletes only what it created: its own installs directory and each release's data directory
(`ownedPaths` in `src/commands/run.ts`), and only once every process it started is gone
(`src/child.ts`). It never removes installs an earlier run left behind, because a lock whose holder
has exited proves nothing about the processes that holder started; it names them for the operator
instead. POSIX children lead their own process group, which is killed and polled until empty.
Windows has no equivalent check after a normal exit, so `run` refuses Windows (`platformRefusal` in
`src/commands/run.ts`) until #1232 adds one.

## A failed worker fails the benchmark

`BenchmarkWorker` in `src/harness/run.ts` rejects the phase in flight when a worker posts an error,
emits `error`, or exits, and `runWorkers` fails when any worker exits nonzero after acknowledging
teardown. Resolving instead would count a dead worker's iteration as measured, and a run with a
failure is never written as a result (`benchmarkRelease` in `src/commands/run.ts`).

Tinybench decides whether a task is async by calling it once without awaiting the result, which
would leave that call running into the warmup (overlapping transactions failed with `ERR_BUSY`).
`runSingle` makes that probe call itself, awaits it, and passes Tinybench an explicit `async`.
`test/harness-workers.test.ts` covers each worker phase and `test/harness-single.test.ts` the probe.
