# rocksdb-js benchmark results site

A Harper v5 application that verifies and stores benchmark runs submitted by the
[`@harperfast/rocksdb-js-bench`](../cli/README.md) CLI. It serves the v1 API in
[`shared/contract.ts`](shared/contract.ts):

| Route                              | Auth                 | Purpose                                                                                                              |
| ---------------------------------- | -------------------- | -------------------------------------------------------------------------------------------------------------------- |
| `GET /api/v1/whoami`               | token                | Login, GitHub id, HarperFast membership, token expiry                                                                |
| `POST /api/v1/runs`                | token, member        | Submit a result document                                                                                             |
| `POST /api/v1/runs/{runId}/hidden` | token, member, owner | Hide or unhide one of your runs                                                                                      |
| `GET /api/v1/status`               | public, rate-limited | The newest matching run for each requested release (at most 200, none repeated)                                      |
| `GET /api/v1/auth/github`          | public               | The GitHub App's client id for the device flow                                                                       |
| `POST /api/v1/tokens`              | public, rate-limited | Exchange a device-flow GitHub token for a submit token; `revokeExisting` first revokes every token the account holds |
| `DELETE /api/v1/tokens/current`    | token                | Revoke the token the request carries                                                                                 |

Every accepted run was submitted by an active HarperFast member (checked with GitHub on every
authenticated request) and claims a published rocksdb-js release and benchmark suite: the server
checks the release's root and prebuild integrity against npm, reads the suite's `manifest.json` from
its npm tarball (verified against the registry's SHA-512), and requires the run to be complete for
that manifest. Execution itself is self-reported. Errors are `{ "error": "...", "code": "..." }`.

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

To run the site by hand, set the settings below in the environment and run `npx harper dev .`. With
`BENCH_GITHUB_API_URL` and `BENCH_NPM_REGISTRY_URL` pointed at local stand-ins (see
`test/mocks.ts`), the whole flow works offline.

## Settings and secrets

Each setting is declared under `env:` in `config.yaml`. In production, store the secrets in Harper's
secrets store, scoped to this component (`grants: ["rocksdb-js-bench"]`); this needs a cluster with
secrets custody. Locally and in tests they come from the process environment.

| Name                         | Secret | Value                                                                                |
| ---------------------------- | ------ | ------------------------------------------------------------------------------------ |
| `GITHUB_APP_CLIENT_ID`       | no     | Client id of the HarperFast GitHub App (device flow enabled)                         |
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
can deploy any component on its cluster. That cluster must be **one node, or replicate through a
cluster lock transport**. The rate limits, the token cap, the single-use token exchange and the
duplicate-run check each hold a Harper record lock across a read and a write
([DESIGN.md](DESIGN.md)), and without a lock transport a record lock excludes only the worker
threads of its own node. Across several nodes, each node could then admit one request past a limit,
one GitHub token could be exchanged once per node, and a revoked token keeps working on other nodes
until the revocation replicates.

The per-address limits key on Harper's client address: the connecting socket's peer, or the source
address a front proxy passes with the PROXY protocol. A front proxy that passes neither makes every
client share its address, so those limits then bound all clients together. A request with no address
skips the per-address limits; the token exchange still has its global and per-account limits.

1. Set the request body cap in the cluster's root configuration. Harper buffers a request body
   before any handler runs, and a chunked body has no `Content-Length`, so this setting is the only
   bound on what an anonymous POST makes a node hold. The largest valid document (2000 `ok` results)
   is about 2 MB:

   ```yaml
   http:
     maxRequestBodySize: 4194304
   ```

2. From a checkout, signed in to the cluster as a super user, run
   `harper deploy setup=true provider=github-actions project=rocksdb-js-bench`. It writes the trust
   policy that pins `.github/workflows/benchmark-app-deploy.yml` on `main` and the `production`
   environment, and sets the `HARPER_CLI_TARGET` repository variable.
3. Create the secrets above with `set_secret` and `grants: ["rocksdb-js-bench"]`, and set
   `BENCH_SUBMISSIONS=owners` with the owners' GitHub ids.
4. Merge to `main`; `benchmark-app-deploy.yml` deploys the app.

The `bench_submitter` role comes from `roles.yaml`, which Harper reconciles on every deploy, and the
app creates the `bench_submitter` user at startup if it is missing (with a random password nobody
keeps; the user is only reached through the bearer validator). A `bench_submitter` user that already
exists with any other role, or inactive, is not used: submit tokens stay refused and the app logs an
error until the user is fixed and the app restarted. Nothing else needs a manual operation.

Each worker thread also re-reads the user at least once a minute while serving submit tokens. Within
a minute of the user gaining another role or being deactivated, every submit token is refused with
`503`, and an error is logged; within a minute of the user being put back, tokens work again without
a restart.

## Rollout checklist

Work through these in order. Each gate must pass before the step after it.

1. **One node, or a lock transport.** Before setting `BENCH_SUBMISSIONS` to anything but `off`,
   confirm in Fabric that the cluster has exactly one node, or that it replicates through a cluster
   lock transport (see [Cluster setup](#cluster-setup-once)). Without either, the limits and
   single-use checks above hold per node only.
2. **npm from the deployed network.** The site refuses every redirect, so a `3xx` from any of these
   fails every submit. Check, from the deployed network, the suite's version document and its
   `dist.tarball` (the requests `fetchSuiteManifest` makes), and one rocksdb-js version document
   (the first request `verifyRelease` makes):

   ```sh
   curl -sS -i --max-redirs 0 'https://registry.npmjs.org/@harperfast%2frocksdb-js-bench/<suite version>' | head -1
   curl -sS -i --max-redirs 0 '<dist.tarball from that document>' | head -1
   curl -sS -i --max-redirs 0 'https://registry.npmjs.org/@harperfast%2frocksdb-js/<rocksdb-js version>' | head -1
   ```

   All three must answer `200`.

3. **Smoke test the deployed site** with `BENCH_SUBMISSIONS=owners`, from a checkout's build of the
   CLI (`pnpm build:bench-cli`) with `ROCKSDB_JS_BENCH_URL` set to the deployed origin, before the
   first real publish of the CLI (`publish-benchmark-cli.yml` checks only that its defaults are
   well-formed):
   - `rocksdb-js-bench setup` completes the device flow and the token exchange, and confirm the
     client id it shows is the HarperFast App's;
   - `rocksdb-js-bench whoami` reports the owner as a member;
   - `rocksdb-js-bench run --version <v> --submit` as an owner stores a run;
   - `rocksdb-js-bench status` reports that run.
4. **Open submissions** with `BENCH_SUBMISSIONS=on`, once step 3 has proved the npm manifest path in
   production.

### Recovering from a lost `--revoke-all` response

`setup --revoke-all` revokes every token the account holds and issues the new one in a single
request. If the response never reaches the CLI (a dropped connection, or saving the token fails),
every machine is signed out and the new token is lost. Run `rocksdb-js-bench setup` again: the
account then holds only the lost token, so a plain `setup` succeeds, and the lost token expires on
its own. Each run spends one of the account's 20 token exchanges a day, so after that many the
account must wait for the next day.
