# Benchmark results site design notes

## Table calls never use the request's context

`server/store.ts` opens a transaction with a fresh context for every table call. Harper marks the
request context `authorize`, and the first table call made with it (or inside it, through the
ambient context) is authorized against the caller's role. An anonymous caller has none and
`bench_submitter`'s grants nothing, so every write would be refused. The fresh transaction is also
what lets a quota reservation commit even when the request it admitted later fails: a reservation
that rolled back with its request would let failing requests run unmetered.

## Read-then-write state is serialized with record locks

Harper 5.4 transactions do not re-validate reads at commit, so a read-then-write (a counter below
its limit, a token count below the cap, a run id not yet stored) is safe only under `Table.lock`.
Each such write runs in `underLock` or `runStore.admit`: the lock is taken first in its transaction,
which drops the transaction's read snapshot so the reads after it see what the previous holder
committed, and the lock is released when that transaction commits. The lock excludes every worker
thread of a node, which is why the app runs on exactly one node (README, "Cluster setup"). A plain
write takes no lock, so every read-then-write of these records must go through one. `lastUsedAt` and
`revokedAt` are single-field patches, and hiding patches `hidden` with `visibleOrder` (below);
patches merge with concurrent patches instead of overwriting them.
`BENCH_TEST_CRITICAL_SECTION_DELAY_MS` holds each locked section open so the integration tests can
show the locks exclude each other across threads.

## `/runs/{runId}/hidden` is served by the `/runs` resource

Harper 5.4 hands a request under a static resource path to that resource ahead of a parameterized
route that matches the whole path (`Resources.getMatch`), so the hide route arrives at `Runs.post`
as a sub-path, and `Runs.post` dispatches on it.

## Dashboard reads scan one bounded window by `visibleOrder`

`visibleOrder` is `1:` (visible) or `0:` (hidden), the zero-padded `submittedAt`, then the run id,
and is indexed. `runStore.recent` searches it with a `starts_with '1:'` condition and a descending
sort on the same attribute, which Harper runs as one reverse range over visible keys that stops at
its `limit`, so a read costs at most `MAX_READ_RUNS + 1` records however many are stored. A
condition on any other attribute, or a sort on one, lets Harper read past the limit before sorting.
The key is valid only while it agrees with `hidden`, so both writers of `hidden`, `runRecord` at
insert and `runStore.setHidden`, set the two together; `scanWindow` skips a row whose `hidden`
disagrees rather than trusting it. `scanWindow` hands each row to the route's accumulator instead of
collecting the window: profiles keep per-profile counts, series keep three numbers per accepted
result (at most `3 * MAX_READ_RESULTS`) and a response held under `MAX_SERIES_BYTES`, never the
decoded rows.

Status lookups follow the same rule with `statusOrder`: the account, release, runtime and visibility
come before the `visibleOrder` fields, so `runStore.candidates` is one reverse range over a prefix
that stops one past the request's remaining row budget. A query on a runtime major uses
`statusMajorOrder`, which adds the major after the runtime; without it, newer runs on another major
would spend the budget before the match (`lib/runs.ts statusKeys`). Profile and mode are filtered in
`readStatus` after the row is charged to that budget, never as search conditions. Both writers of
`hidden` set both keys too.
