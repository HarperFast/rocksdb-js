# Benchmark CLI design notes

## Benchmark ids are static

A benchmark's id is its describe path plus its name (`benchmarkId` in `src/harness/registry.ts`),
and the manifest lists every id at build time by importing the built suites in collect mode
(`scripts/generate-manifest.ts`). Collect mode loads neither Vitest nor rocksdb-js, and the result
document must list every manifest id for its mode (`assembleResults` in `src/result.ts`). So a suite
registers its benchmarks synchronously from static data and touches the library only inside a
callback: an id that depends on the loaded release (a loop over `supportedCompression`, for
example) would differ between releases and fail every run that did not match the build machine.
A release that cannot run a benchmark skips it, through `requires` or `skipIf`.

A mode-filtered benchmark is still registered, as a skipped test (`defineBenchmark` in
`src/harness/index.ts`): Vitest fails a describe left with no tests.

## Feature gates come from the table, not from probing

`requires` resolves through `FEATURES` in `src/features.ts`, a semver range per feature, built from
the published packages. A runtime check is not enough on its own: releases accept and ignore
unknown open options, so a benchmark gated only on a probe would run, and publish numbers, for a
feature the release lacks. The CLI passes the resolved list to the harness in
`ROCKSDB_JS_BENCH_FEATURES`.

## The workload hash covers what a benchmark executes

`workloadHash` (`src/workload.ts`) covers the built suite file and every module it reaches through
relative imports, plus the worker entry, which is loaded by URL. Trend lines connect only equal
hashes. Two consequences:

- Anything a benchmark's behavior depends on must be reachable that way, and its test data must
  come from the harness's seeded `random()` (seeded from the id), not `Math.random()` in setup.
- The harness must not import CLI modules such as `features.ts`: every change to them would change
  every hash and restart every series.

## A failed worker fails the benchmark

`BenchmarkWorker` in `src/harness/run.ts` rejects the phase in flight when a worker posts an error,
emits `error`, or exits. Resolving instead would count a dead worker's iteration as measured, and a
run with a failure is never written as a result (`benchmarkRelease` in `src/commands/run.ts`).
`test/harness-workers.test.ts` covers each phase.
