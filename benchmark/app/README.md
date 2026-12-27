# rocksdb-js benchmark results site

A Harper v5 application that verifies and stores benchmark runs submitted by the
[`@harperfast/rocksdb-js-bench`](../cli/README.md) CLI and charts them on a public dashboard at the
site root. It serves the v1 API in [`shared/contract.ts`](shared/contract.ts), plus the two
dashboard reads in [`lib/dashboard.ts`](lib/dashboard.ts):

| Route                              | Auth                 | Purpose                                                                                                              |
| ---------------------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v1/whoami`               | token                | Login, GitHub id, HarperFast membership, token expiry                                                                |
| `POST /api/v1/runs`                | token, member        | Submit a result document                                                                                             |
| `POST /api/v1/runs/{runId}/hidden` | token, member, owner | Hide or unhide one of your runs                                                                                      |
| `GET /api/v1/status`               | public, rate-limited | The newest matching run for each requested release (at most 200, none repeated)                                      |
| `GET /api/v1/profiles`             | public, rate-limited | Machine profiles with the runtimes each has runs on, newest first                                                    |
| `GET /api/v1/series`               | public, rate-limited | Per-release throughput for one profile and runtime major: median, min and max, median rme and p99                    |
| `GET /api/v1/auth/github`          | public               | The GitHub App's client id and slug for the device flow                                                              |
| `POST /api/v1/tokens`              | public, rate-limited | Exchange a device-flow GitHub token for a submit token; `revokeExisting` first revokes every token the account holds |
| `DELETE /api/v1/tokens/current`    | token                | Revoke the token the request carries                                                                                 |

Every accepted run was submitted by an active HarperFast member, checked with GitHub when the run is
accepted, and claims a published rocksdb-js release and benchmark suite: the server checks the
release's root and prebuild integrity against npm, reads the suite's `manifest.json` from its npm
tarball (verified against the registry's SHA-512), and requires the run to be complete for that
manifest. Execution itself is self-reported. Errors are `{ "error": "...", "code": "..." }`.

Hiding a run also checks membership with GitHub, and `whoami` reports it. A submit of a document the
account has already stored does not: it answers with that run's id and `duplicate: true` before the
membership check, and stores nothing. Revoking the current token never checks membership.

## Dashboard

`web/` is the whole dashboard: plain browser modules, a stylesheet and `index.html`, served as-is by
Harper's `static` plugin at `/`. It has no build step and no dependencies, which is why it is
JavaScript rather than TypeScript. `npm run type-check` checks it against the DOM types through
`tsconfig.web.json` (`checkJs`, with implicit `any` allowed, since it has few annotations). Only
`web/` is served: every other GET falls through to the API. The page's Content-Security-Policy
allows only same-origin scripts, styles and requests, and it renders submitted text with
`textContent` only.

- **Trends** charts each benchmark's median throughput by release for one machine profile and
  runtime major, with a band from the slowest to the fastest run. A benchmark whose workload changed
  gets one line per workload, newest first. Essential and full runs of the same workload are pooled.
- **Compare** puts two profile/runtime selections side by side at a release both measured, as B's
  median over A's per benchmark and workload.

Both views read one shared window: the newest 500 visible runs, cut short sooner at 100,000 results.
The scan walks the indexed `visibleOrder` key newest first, so a read costs at most one window
however many runs are stored. A series response is also capped at 4 MiB, by whole runs. Each worker
thread runs two reads at once and queues 32 more for up to 5 s, at most four per client address
(requests with no address count as one address); past that a read answers 503 `busy` without
spending its quota. `GET /status` has its own admission queue with the same limits, so a burst of
either kind of read cannot take the other's slots, though both share the CPU. The limits are per
thread, so a node with N worker threads (Harper's `threads.count`) can hold 4N windows or status
bodies in memory at once while handlers build responses, and give one address up to 4N tickets of
each kind; size the node's memory for that, or lower the thread count. A slot is released once its
response is built, so bodies still draining to slow clients are not counted. When either cap cuts
the window, the response says `truncated: true` and `coveredFrom` names the oldest run it includes
(runs submitted in that same millisecond may be only partly included), and the page says how far
back it reaches. Each read is fresh; the page loads the machine list once, so a machine whose last
run was just hidden stays in the picker until a reload. Rows stored before the dashboard existed
have no `visibleOrder` or per-result stats and never appear, and rows without `statusOrder` and
`statusMajorOrder` are missing from `/status`; resubmitting the same document returns the stored run
as a duplicate, so it does not repair them.

## Layout

| Path             | What                                                                                                         |
| ---------------- | ------------------------------------------------------------------------------------------------------------ |
| `config.yaml`    | Harper plugins and the settings the app reads                                                                |
| `schema.graphql` | `Run`, `RunDocument`, `SuiteManifest`, `Token`, `RateLimit`; none exported                                   |
| `roles.yaml`     | The permissionless `bench_submitter` role                                                                    |
| `resources/`     | The API's Resource classes, the bearer validator and user provisioning                                       |
| `server/`        | Harper wiring: tables, authentication, responses, settings                                                   |
| `lib/`           | Harper-free logic: submit checks, token exchange, npm and GitHub clients, rate limits                        |
| `shared/`        | Generated from `benchmark/cli` by `pnpm sync:bench-app` (contract, rules, result schema). Never edit by hand |
| `web/`           | The dashboard, served at `/`: browser modules, stylesheet, `index.html`                                      |
| `test/`          | `unit/` (`node:test`) and `integration/` (a local Harper with mocked GitHub and npm)                         |

The app is an npm project with its own `package-lock.json`, outside the repository's pnpm workspace:
Harper installs it on deploy with `npm install --omit=dev --ignore-scripts`. Install and run
everything from this directory, never from the repository root.

## Development

```sh
cd benchmark/app
npm ci
npm run type-check
npm test                  # unit tests
npm run test:integration  # starts a local Harper; about 15 s
```

The integration tests start Harper from the `harper` dev dependency on a loopback address. On macOS
run `npx harper-integration-test-setup-loopback` once (it needs `sudo`) if no address but 127.0.0.1
is configured.

### Running the site by hand

Before the GitHub App exists and the CLI is published, `npm run dev:stubs` stands in for both:
GitHub is the test mock with one HarperFast member, and npm serves the packed CLI as
`@harperfast/rocksdb-js-bench` while forwarding every other request to registry.npmjs.org, so real
releases verify against their real integrity. The CLI's device flow talks to github.com, so locally
a submit token is exchanged with `curl` and handed to `setup` on stdin.

```sh
# From the repository root: build and pack the CLI the stand-in will serve.
pnpm build:bench-cli
pnpm --filter @harperfast/rocksdb-js-bench pack --pack-destination /tmp/bench-pack

# Terminal 1, in benchmark/app: the stand-ins. They write .dev/env.sh and keep running.
npm run dev:stubs -- --tarball /tmp/bench-pack/harperfast-rocksdb-js-bench-0.1.0.tgz

# Terminal 2, in benchmark/app: the site, on a throwaway root and home.
source .dev/env.sh
HOME=/tmp/bench-harper/home npx harper dev . --ROOTPATH=/tmp/bench-harper/root \
  --HDB_ADMIN_USERNAME=admin --HDB_ADMIN_PASSWORD='Abc1234!' \
  --HTTP_PORT=9926 --OPERATIONSAPI_NETWORK_PORT=9925 \
  --AUTHENTICATION_AUTHORIZELOCAL=false --HTTP_MAXREQUESTBODYSIZE=4194304

# Terminal 3, at the repository root: a token, then the CLI.
source benchmark/app/.dev/env.sh
export ROCKSDB_JS_BENCH_URL=http://localhost:9926
# Each line of github-tokens works once; use the next line for the next setup.
curl -s -X POST "$ROCKSDB_JS_BENCH_URL/api/v1/tokens" -H 'content-type: application/json' \
  -d "{\"githubToken\":\"$(sed -n 1p benchmark/app/.dev/github-tokens)\",\"name\":\"local\"}" \
  | node -pe 'JSON.parse(require("fs").readFileSync(0, "utf8")).token' \
  | node benchmark/cli/dist/src/cli.mjs setup
node benchmark/cli/dist/src/cli.mjs run --version 2.16.1 --submit
node benchmark/cli/dist/src/cli.mjs status
open http://localhost:9926/   # the dashboard
```

With a real GitHub App, `npm run dev:stubs -- --tarball <tgz> --npm-only` starts only the npm
stand-in, and `setup` signs in through the App's device flow as usual. Its `env.sh` unsets the
mock's GitHub settings, so source it before the App's own settings.

The site caches each CLI version's suite manifest in `SuiteManifest` and does not ask npm again for
that version. After repacking the same version with changed workloads, submissions fail with
`incomplete-run` until that row goes: bump the version, start on a fresh `--ROOTPATH`, or delete the
row through the operations API.

`AUTHENTICATION_AUTHORIZELOCAL=false` matters: Harper's default runs every loopback request as a
super user, which would hide the API's own authorization. The two port flags matter too: a fresh
install given its root and admin user on the command line takes Harper's production defaults, which
serve 9925 and 9926 over HTTPS only, and the CLI accepts plain HTTP only for loopback.

## Settings and secrets

Each setting is declared under `env:` in `config.yaml`. In production, store the secrets in Harper's
secrets store, scoped to this component (`grants: ["rocksdb-js-bench"]`); this needs a cluster with
secrets custody. Locally and in tests they come from the process environment.

| Name                         | Secret | Value                                                                                |
| ---------------------------- | ------ | ------------------------------------------------------------------------------------ |
| `GITHUB_APP_CLIENT_ID`       | no     | Client id of the HarperFast GitHub App (device flow enabled)                         |
| `GITHUB_APP_SLUG`            | no     | Its slug, as in `github.com/apps/<slug>`; the CLI looks the App up by it             |
| `GITHUB_APP_CLIENT_SECRET`   | yes    | Its client secret, for checking and revoking device-flow tokens                      |
| `GITHUB_APP_PRIVATE_KEY`     | yes    | Its PEM private key, for installation tokens                                         |
| `GITHUB_APP_INSTALLATION_ID` | no     | Its installation id on HarperFast (Organization Members: read; no repository access) |
| `BENCH_SUBMISSIONS`          | no     | `off` (the default), `owners` or `on`                                                |
| `BENCH_OWNERS`               | no     | Comma-separated GitHub ids that may submit while `BENCH_SUBMISSIONS` is `owners`     |
| `BENCH_GITHUB_API_URL`       | no     | Tests only; defaults to `https://api.github.com/`                                    |
| `BENCH_NPM_REGISTRY_URL`     | no     | Tests only; defaults to `https://registry.npmjs.org/`                                |

Settings are read on every request, so rotating a secret or changing the submissions switch needs no
restart. Without the GitHub App settings, `GET /status` still works and everything else answers
`503 not-configured`.

## Cluster setup (once)

The app runs on a dedicated Fabric cluster, because the deploy role `harper deploy setup` creates
can deploy any component on its cluster. That cluster must be **one node**. The rate limits, the
token cap, the single-use token exchange and the duplicate-run check each hold a Harper record lock
across a read and a write ([DESIGN.md](DESIGN.md)), and a record lock excludes only the worker
threads of its own node. A cluster lock transport would extend those locks across nodes, but it
covers only those locked read-then-write paths. Reads that take no lock would still answer from each
node's replica: a token check could accept a token revoked on another node, and `status` could miss
a run another node just accepted, until replication catches up. A multi-node deployment is out of
scope until those reads are addressed.

The per-address limits key on Harper's client address: the connecting socket's peer, or the source
address a front proxy passes with the PROXY protocol. A front proxy that passes neither makes every
client share its address, so those limits then bound all clients together; rollout step 2 checks for
this. An IPv6 client is limited by its /64 prefix, which one holder controls, and an IPv4-mapped
IPv6 address by its IPv4 form. Requests with no address share one allowance per kind of read: 1,200
Status requests and 2,400 dashboard reads (profiles and series together) an hour. A token exchange
with no address skips its per-address limit but keeps its global and per-account limits.

1. Create the GitHub App, owned by the HarperFast organization and installed on it, with the device
   flow enabled, the organization permission Members: read, no repository access and no webhook.
   Make it public: the CLI looks it up by slug without signing in to name it before authorizing it
   against a non-default server, and GitHub hides a private App from that lookup. This is the App
   production keeps for good: its client id is also `DEFAULT_GITHUB_CLIENT_ID` in
   `benchmark/cli/src/config.ts`, and every published CLI keeps the one it was built with. Its
   client secret and private key belong only in the cluster's secrets store. If they were used
   anywhere else, such as for local testing, generate new ones for the cluster and delete the old
   ones in the App's settings.
2. Set the request body cap in the cluster's root configuration. Harper buffers a request body
   before any handler runs, and a chunked body has no `Content-Length`, so this setting is the only
   bound on what an anonymous POST makes a node hold. The largest valid document (2000 `ok` results)
   is about 2 MB:

   ```yaml
   http:
     maxRequestBodySize: 4194304
   ```

3. From a checkout, signed in to the cluster as a super user, run
   `harper deploy setup=true provider=github-actions project=rocksdb-js-bench`. It writes the trust
   policy that pins `.github/workflows/benchmark-app-deploy.yml` on `main` and the `production`
   environment, and sets the `HARPER_CLI_TARGET` repository variable.
4. Create the secrets above with `set_secret` and `grants: ["rocksdb-js-bench"]`. Set `BENCH_OWNERS`
   to the owners' GitHub ids and leave `BENCH_SUBMISSIONS` at `off`: the
   [rollout checklist](#rollout-checklist) opens submissions in stages.
5. Merge to `main`; `benchmark-app-deploy.yml` deploys the app.

The `bench_submitter` role comes from `roles.yaml`, which Harper reconciles on every deploy, and the
app creates the `bench_submitter` user at startup if it is missing (with a random password nobody
keeps; the user is only reached through the bearer validator). A `bench_submitter` user that already
exists with any other role, or inactive, or whose role grants anything beyond what `roles.yaml`
declares, is not used: submit tokens are refused and the app logs an error until the user is fixed.
A failed startup attempt to create the user is retried a minute later. Nothing else needs a manual
operation.

Each worker thread also re-reads the user at least once a minute while serving submit tokens. Within
a minute of the user gaining another role, its role gaining a grant, or the user being deactivated,
every submit token is refused, and an error is logged; within a minute of the user being put back,
tokens work again without a restart. A read of the user that fails refuses submit tokens for 5 s,
then is retried.

## Rollout checklist

Work through these in order. Each gate must pass before the step after it.

1. **One node.** Confirm in Fabric that the cluster has exactly one node (see
   [Cluster setup](#cluster-setup-once)), and deploy the app with `BENCH_SUBMISSIONS=off`.
2. **Client addresses.** The per-address limits need Harper to see each client's own address. Set
   `logging.external.level: debug` in the cluster's root configuration (the level the app's logger
   writes at), then request `/api/v1/status?githubId=1&versions=2.16.1&runtime=node&mode=essential`
   from two different networks, such as an office connection and a phone hotspot. Each request logs
   `Status request from <address>`. The two addresses must differ and match those networks' public
   addresses. If they are the same, the front end is hiding client addresses, and one client could
   spend every client's exchange and status allowance: stop and fix the front end first. Set the
   level back afterwards.
3. **Set the CLI's defaults.** In `benchmark/cli/src/config.ts`, set `DEFAULT_SERVER_URL` to the
   production `https:` URL and `DEFAULT_GITHUB_CLIENT_ID` to the GitHub App's client id, and commit
   the change.
4. **Publish the CLI.** Run `publish-benchmark-cli.yml` on that revision. It checks that the default
   server is an `https:` URL and that its `/api/v1/auth/github`, reached from the GitHub runner,
   names the pinned client id, so the site must be deployed and publicly reachable first. The steps
   below prove the rest.
5. **npm from the deployed network.** The site refuses every redirect, so a `3xx` from any of these
   fails that submit. From the deployed network, check the published suite's version document and
   its `dist.tarball` (the requests `fetchSuiteManifest` makes):

   ```sh
   curl -sS -i --max-redirs 0 'https://registry.npmjs.org/@harperfast%2frocksdb-js-bench/<suite version>' | head -1
   curl -sS -i --max-redirs 0 '<dist.tarball from that document>' | head -1
   ```

   Then check what `verifyRelease` reads, for the newest rocksdb-js release and the suite's oldest
   (`MINIMUM_VERSION` in `benchmark/cli/src/features.ts`), across every prebuild package:

   ```sh
   for v in <newest version> <minimum version>; do
     for p in '' -darwin-arm64 -darwin-x64 -linux-arm64-glibc -linux-arm64-musl \
       -linux-x64-glibc -linux-x64-musl -win32-arm64 -win32-x64; do
       echo "== rocksdb-js$p@$v"
       curl -sS --max-redirs 0 -w '\n%{http_code}\n' "https://registry.npmjs.org/@harperfast%2frocksdb-js$p/$v"
     done
   done
   ```

   Every request must answer `200`. Each document must have the requested `name` and `version`,
   `dist.integrity` and `dist.tarball`. The package without a suffix must list all eight prebuilds
   in `optionalDependencies`. Each prebuild must declare its platform in `os` and `cpu`, and each
   Linux one its `glibc` or `musl` in `libc`.

6. **Smoke test with the published CLI.** Set `BENCH_SUBMISSIONS=owners`, then, as an owner, use
   `npx @harperfast/rocksdb-js-bench@<published version>` with `ROCKSDB_JS_BENCH_URL` unset, so the
   CLI's own default server, GitHub App and suite manifest are what is exercised:
   - `setup` completes the device flow and the token exchange without asking to confirm the App;
   - `whoami` reports the owner as a member;
   - `run --version <v> --submit` stores a run;
   - `status` reports that run.
7. **Open submissions** with `BENCH_SUBMISSIONS=on`, once step 6 has proved the npm manifest path in
   production.

### Recovering from a lost `--revoke-all` response

`setup --revoke-all` revokes every token the account holds and issues the new one in a single
request. If the response never reaches the CLI (a dropped connection, or saving the token fails),
every machine is signed out and the new token is lost. Run `rocksdb-js-bench setup` again: the
account then holds only the lost token, so a plain `setup` succeeds, and the lost token expires on
its own. Each run spends one of the account's 20 token exchanges a day, so after that many the
account must wait for the next day.
