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
thread of a node, and every node when the database replicates through a cluster lock transport;
without one, two nodes can each admit one request past a limit during the replication window. A
plain write takes no lock, so every read-then-write of these records must go through one.
`lastUsedAt`, `revokedAt` and `hidden` are single-field patches, which merge with concurrent patches
instead of overwriting them. `BENCH_TEST_CRITICAL_SECTION_DELAY_MS` holds each locked section open
so the integration tests can show the locks exclude each other across threads.

## `/runs/{runId}/hidden` is served by the `/runs` resource

Harper 5.4 hands a request under a static resource path to that resource ahead of a parameterized
route that matches the whole path (`Resources.getMatch`), so the hide route arrives at `Runs.post`
as a sub-path, and `Runs.post` dispatches on it.
