# @harperfast/rocksdb-js-bench

Benchmarks published
[`@harperfast/rocksdb-js`](https://www.npmjs.com/package/@harperfast/rocksdb-js) releases on your
machine and submits the results to the rocksdb-js benchmark site, which tracks performance by
release for each hardware profile.

It only benchmarks **published releases**: each run installs the release from npm into a private
directory, verifies the rocksdb-js package and its prebuilt binary against the registry, and deletes
the install once the release's benchmarks finish. To benchmark your own build of rocksdb-js, run
`pnpm bench` in the repository instead.

## Requirements

- Node.js 22.18+ or 24+, with `npm` on the `PATH` (used to install releases)
- macOS or Linux (glibc or musl), x64 or arm64, with a prebuilt binary for it. `run` refuses Windows
  until it can confirm a release's processes are gone
  ([#1232](https://github.com/HarperFast/rocksdb-js/issues/1232)); the other commands work there.
- To submit: membership in the HarperFast GitHub organization

## Quick start

The results site is delivered separately and this CLI has no default server URL yet. Before running
`setup`, obtain the deployed HTTPS origin from the site operator and set it below (replace the
example origin). `setup` saves that URL with the token for later commands. Without a deployed
server, use `run --version <v>` without `--submit` to save results locally.

```sh
export ROCKSDB_JS_BENCH_URL='https://bench.example.com' # replace with the deployed origin
npx @harperfast/rocksdb-js-bench setup          # save a submission token
npx @harperfast/rocksdb-js-bench status         # what this machine has and has not submitted
npx @harperfast/rocksdb-js-bench run --missing --submit
```

The `rocksdb-js` CLI forwards to this one too: `rocksdb-js bench run` benchmarks the release it came
from, and `rocksdb-js bench <command>` runs any other command. In a rocksdb-js checkout it runs that
checkout's build of this CLI (`pnpm build` or `pnpm build:bench-cli`), not an installed one.

Plug in a laptop before benchmarking. The CLI checks power before each release and once a minute
while it runs, and refuses to submit a result measured on battery or in low-power mode unless you
pass `--force`. A stretch shorter than a minute between checks can go unnoticed.

## Commands

| Command                 | What it does                                                                                                                                                                                                                                                                                          |
| ----------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `run --version <v>`     | Benchmark one release. `--versions '>=2.10.0'` takes a semver range; `--missing` takes every release `status` reports as missing or stale.                                                                                                                                                            |
| `run ... --mode full`   | Run the full suite. The default, `essential`, is the subset release benchmarks have always used.                                                                                                                                                                                                      |
| `run ... --runtime bun` | Run under Bun instead of Node.js.                                                                                                                                                                                                                                                                     |
| `run ... --submit`      | Submit each result as it finishes. Every result is also written to a file (`--out`, default the current directory).                                                                                                                                                                                   |
| `submit <file>`         | Submit a saved result file.                                                                                                                                                                                                                                                                           |
| `hide <runId>`          | Hides one of your runs (`submit` prints its id) so `status` no longer counts it; `--unhide` shows it again. Only the run's submitter may.                                                                                                                                                             |
| `status`                | List each release as `ok`, `missing`, `stale` (some benchmarks, or the releases that provide a feature they need, changed since you submitted it), `below-minimum`, or `no-prebuild`. `--user <login>` shows someone else's runs and needs no token; `--all-profiles` ignores this machine's profile. |
| `setup`                 | Gets a submission token through GitHub's device flow (see below) and saves it. Without a terminal it reads a token from stdin instead, and saves it only once the server accepts it. `--revoke-all` revokes every token your account holds first (see below).                                         |
| `whoami`                | Shows the GitHub account and org membership of the saved token.                                                                                                                                                                                                                                       |

Each release runs in its own process with a deadline (`--timeout`, minutes, default 120). Only one
run at a time can use a cache directory (one per user by default), so don't run two as different
users on one machine.

The benchmark process gets a minimal environment. `ROCKSDB_JS_*` tuning and test variables and
`NODE_OPTIONS` are not passed to it, so a result always measures the release's defaults; the CLI
lists any it left out.

## Getting a token

`setup` prints a short code and the address `https://github.com/login/device`. Open that page, sign
in to GitHub, enter the code, and authorize the app it names. `setup` waits until you do (Ctrl-C
stops it), then trades the GitHub authorization for a submission token from the results server. The
server checks that you are a HarperFast member, revokes the GitHub authorization, and issues a token
that lasts 90 days. The GitHub authorization is never printed or saved.

Running `setup` again replaces the saved token and revokes the old one. Tokens on your other
machines keep working.

An account may hold 10 tokens at once. Past that, `setup` is refused; if you no longer have the
machines holding them, run `setup --revoke-all`. It signs in on GitHub as usual and has the server
revoke every token your account holds before it issues the new one, so every other machine has to
run `setup` again.

The CLI knows which GitHub app belongs to its default server. If `ROCKSDB_JS_BENCH_URL` points at
another server, that server names the app to authorize, and `setup` warns you and asks you to type
`y` before you do. Only continue if you trust that server. Without a terminal to ask on, `setup`
refuses to authorize such an app.

You do not need a token to look at results: `status --user <login>` shows anyone's runs.

## Configuration

| Variable                    | Meaning                                                                                                              |
| --------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `ROCKSDB_JS_BENCH_URL`      | The results server. `setup` saves the server a token was issued for, and the token is only ever sent to that server. |
| `ROCKSDB_JS_BENCH_TOKEN`    | A token, overriding the saved one.                                                                                   |
| `ROCKSDB_JS_BENCH_DATA_DIR` | Where benchmark databases are created. It must be a real disk, not tmpfs.                                            |

The token is saved in `$XDG_CONFIG_HOME/rocksdb-js-bench/.env` (`~/.config/...` by default,
`%APPDATA%\rocksdb-js-bench\.env` on Windows), readable only by you. The CLI never reads a `.env`
from the current directory, never accepts the token as an argument, and never passes it to the
processes it starts. In-progress installs and benchmark data live under
`$XDG_CACHE_HOME/rocksdb-js-bench` (`~/.cache/...` by default). A run removes its own; if one is
killed, the next run counts the directories it left in `installs/` and the data directory for you to
delete once no `rocksdb-js-bench` process is running.

## What a result contains

The rocksdb-js version and the integrity of the package and its prebuilt binary; the version and
integrity of every dependency npm resolved for it (a release's dependencies float within their
semver ranges, so two runs of one release can load different dependency code); the features that
release has; the CLI version and mode; the runtime; a hardware profile (CPU, cores, memory, OS,
libc, filesystem and whether the disk is internal, plus power state); and Tinybench's latency and
throughput statistics for every benchmark, or why it was skipped. The full shape is the JSON Schema
in `dist/schema/result.v1.json`.

Each benchmark carries a workload hash. Results are compared across releases only when the hash is
the same, so changing a benchmark starts a new series instead of comparing different workloads.

## Writing benchmarks

Suites live in `suites/*.bench.ts` in the
[rocksdb-js repository](https://github.com/HarperFast/rocksdb-js/tree/main/benchmark/cli). LMDB
comparisons belong in `benchmark/local`, which `pnpm bench` runs and the CLI does not.

```ts
import { benchmark, describe, generateTestData } from '../src/harness/index.ts';

describe('getMany()', () => {
	benchmark({
		name: 'getManySync() 64 keys',
		mode: 'essential',
		requires: ['getMany'],
		setup(ctx) {
			ctx.keys = generateTestData(64).map((item) => {
				ctx.db.putSync(item.key, item.value);
				return item.key;
			});
		},
		bench({ db, keys }) {
			db.getManySync(keys);
		},
	});
});
```

- Each benchmark gets its own database and runs on its own. `workerBenchmark` runs `setup`, `bench`
  and `teardown` in `numWorkers` threads that share one database.
- A benchmark that uses an API added in a later release declares it in `requires`, and the feature's
  release range goes in `src/features.ts`. Older releases then skip it.
- Register benchmarks from static data only; never call rocksdb-js at the top level of a suite. Use
  `skipIf(target)` when a release can run the API but this build cannot (a compression algorithm,
  for example).
- Generate test data with the harness helpers or `random()`, which are seeded per benchmark.

`benchmark/cli/DESIGN.md` explains why these rules exist.

## Publishing

Bump `version` in `benchmark/cli/package.json`, merge to `main`, and run the **Publish benchmark
CLI** workflow (dry run first). The version is independent of rocksdb-js.
