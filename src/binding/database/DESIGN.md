# Optimistic commit validation: policy and lock buckets

Every writable optimistic descriptor passes two process-wide settings to
`OptimisticTransactionDB::Open`: `occValidation` (default `'parallel'`) and `occLockBuckets`
(default 2^16), taken from its open-time snapshot (see "Open-time settings come from one snapshot"
below). Neither freezes; a descriptor keeps what it opened with.

**Parallel** (`kValidateParallel`) gives each database a private `OccLockBuckets` pool. A commit
takes the buckets for its keys in sorted order, runs the conflict check, and holds them through
`DB::Write()`, so a bucket can be held for a WAL sync or a write stall. The default is 2^16 rather
than RocksDB's 2^20 (about 2.5 MiB instead of 40 MiB per database on Linux x64). Concurrent commits
to one database (its commit threads, `commitSync()` calls from any thread, and legacy libuv commits)
wait for each other only when their keys collide on a bucket, and colliding commits also lose
RocksDB write-group batching. Collisions grow with the product of the concurrent commits' key counts
over the bucket count: with four commit threads, 2^16 buckets matched 2^20 and 2^22 at 64 keys per
transaction, while at 1,000 keys 2^16 committed 336 transactions/s against 466 at 2^20 and 685 at
2^22 (and 311 on a single commit lane). That is the cost of a small pool, and it is why databases
with large transactions should raise the count.

The pool must stay private. A process-wide shared pool (RocksDB's `shared_lock_buckets`) makes
commits in unrelated databases contend on hash collisions. Because buckets are held through the
write, one database in a write stall can then block commits in every other database whose keys
collide with its pending commit. Sorted acquisition keeps concurrent commits deadlock-free.

**Serial** (`kValidateSerial`) checks conflicts in an `OptimisticTransactionCallback` that runs
inside the write group, and RocksDB allocates no bucket pool for it (`OptimisticTransactionDBImpl`'s
constructor builds one only for `kValidateParallel`). The check and the write are atomic with
respect to every other writer, and `DropColumnFamily` enters the same write thread. The callback's
`AllowWriteBatching()` is false, so RocksDB never groups a serial commit with other writers,
including the database's other commit threads. With four commit threads it gave back the whole gain
they bring: four workers committing 64-key transactions got 4.5k commits/s against 9.9k under
parallel validation (4.6k on a single lane), and eight workers committing 1-key transactions 160k
against 202k. It only came out ahead at 1,000 keys with the default 2^16 buckets (361 against
336/s), where raising the bucket count does better.

`test/occ-lock-buckets.test.ts` covers config validation, conflict detection under both policies
with small pools, and Linux memory assertions for the default count, a configured count, and the
serial policy. `test/occ-serial-drop.test.ts` reruns the column-family drop suites under serial.

# Open-time settings come from one snapshot

A new descriptor fixes the block cache, the WriteBufferManager and its budget (which sizes the arena
block), the OCC options and `commitThreads` when it opens. It reads all of them from one
`DBSettings::snapshotForOpen()`, and `DBSettings::Config` stores every field inside the same
`writeBufferManagerMutex` block, so a first open racing `config()` on another thread gets all of
that call or none of it (#1070). Reading any of them separately later in `DBDescriptor::open` lets
an open that spans a `config()` combine two calls; the OCC and commit-thread fields therefore have
no getter outside the snapshot. The snapshot lock is released before `DB::Open`, so `config()` never
waits for open I/O. A column family added to an already-open database reads the live cache and its
database's manager budget together through `snapshotForColumnFamily()`.
`test/fixtures/fork-config-open-snapshot.mts` flips the cache, manager budget, `occValidation`,
`occLockBuckets` (kept on the descriptor for the probe) and `commitThreads`, pinning one open to
each settings phase before racing the rest. Its `cost-to-cache` mode sets
`writeBufferManagerCostToCache` before the manager exists, since it cannot change afterwards.

# Commit threads: concurrent RocksDB commits per database

Async commits run on a database's `CommitWorker` threads, never on the libuv pool (#694: a commit
blocked in a write stall or a slow transaction-log write must not take a libuv slot from fs, dns,
crypto or async gets). Until #898 that was one thread per database, and the thread was the
bottleneck: with four workers committing 64-key transactions it ran at 96-100% of a core, about 38%
in optimistic validation and 33% in memtable inserts, and committed 2.1x fewer transactions per
second than concurrent commits. Both stages scale across threads when RocksDB sees concurrent
writers, so the worker now runs up to `commitThreads` threads (default `min(4, cores)`, read at
open). A thread starts only when queued commits outnumber idle threads, so a database that is never
committed to concurrently owns one. Threads are per database rather than a process-wide pool so that
a database in a write stall, or holding commit lock buckets across one, occupies only its own
threads instead of blocking commits to every other database.

Each commit thread runs a commit's transaction-log write and its RocksDB commit back to back; log
writes serialize on the store's write mutex, as legacy libuv commits always did. Routing log-bearing
commits through the ordered `rocksdb-txnlog` lane first (`ROCKSDB_JS_COMMIT_THREAD=2`) was measured
as the alternative: no faster under concurrency, and 13-25% fewer commits per second for a caller
with one commit in flight, which pays an extra thread handoff per commit. That caller is Harper's
replication receiver, which awaits each commit before applying the next.

**Concurrent commits finish in any order.** Their promises resolve out of dispatch order and their
RocksDB sequence numbers do not follow transaction-log order. Legacy libuv commits and concurrent
`commitSync()` callers always behaved this way, so the code that must tolerate it already did, with
one exception, fixed here:

- `TransactionLogStore::commitFinished()` pairs the fully committed log position with the latest
  RocksDB sequence, and a flush uses the latest pair whose sequence it covers as the replay start.
  The pair is only sound if every log position below it has a sequence no greater than it. The
  caller used to read the sequence before taking `dataSetsMutex`; an earlier log position could then
  commit at a later sequence and finish in between, so the pair claimed a replay start past data a
  flush at the smaller sequence did not hold, and crash replay skipped it. The sequence is now read
  through a callback under that mutex, after the position leaves the uncommitted set, when every
  lower position has already returned from `Commit()`.
- The committed-read watermark is the lowest position in the uncommitted set, under the same mutex,
  so it only advances over a contiguous prefix of committed transactions. Every successful commit
  emits `'committed'` on its own completion, whether or not it was the one that moved the watermark
  — with out-of-order completion, a later-dispatched commit can emit `'committed'` while the
  watermark is still pinned on an earlier, not-yet-committed position, so a committed `log.query()`
  does not yet see that transaction's entry.
- Recovery's unclosed-tail discard (AGENTS.md invariant 14) needs only that a transaction's log
  write completes before its own RocksDB commit and that log writes are serialized, which the
  store's write mutex guarantees in every mode.
- Column-family commit claims, VT intent release and coordinated-retry parking were already shared
  with legacy and `commitSync()` commits. Completion delivery takes the originating env's
  `CommitCompletion` mutex, so concurrent threads only serialize per env.
- `finishClose()` drains the log lane before the commit worker; the worker's shutdown runs every
  queued task and joins every started thread.

`test/commit-threads.test.ts` covers the thread limit, lazy start, out-of-order resolution and the
watermark; `test/native/transaction_log_flushed_state_test.cc` covers the flush correlation.

**A commit thread drops a completion only when its env is gone.** `CommitCompletion::dispatch()`
calls the env's TSFN, whose queue is unlimited. For such a TSFN, Node (`Push`) and Bun (`enqueue`)
return only `napi_ok`, `napi_closing` or `napi_invalid_arg`, and the last two mean the TSFN is
closing: we never abort it, and `release()` sets `closed` under the same mutex before it releases,
so only the env's own teardown closes it under a dispatch. That failed call has already consumed our
thread reference, so `dispatch()` forgets the TSFN and `release()` must not release it again
(#1146). Any other status is a runtime contract change: `ROCKSDB_JS_ASSERT` reports it and the
commit takes the same env-gone path.

# Backup table verification

`backups.verify({ verifyTables: true })` (`verifyBackupTables`, `backup_verify_tables.cpp`) must
prove every SST in the backup is readable by _this_ build, not only intact. Blob files are not
covered (RocksDB has no public blob-file reader). Three facts hold it together:

- **`SstFileReader::Open` is not enough on its own.** It decodes the footer (an unsupported
  `format_version` fails there) and the meta blocks, but never a data block, so a table whose
  compressor this build lacks would pass. The walk therefore also decodes the table's
  `compression_name` (`tableCompressionTypes`, both the `format_version >= 7` and the legacy
  encodings) and fails closed on anything it cannot interpret.
- **Physical paths are `backupDir + "/" + relative_filename`.** `BackupFileInfo::directory` is the
  virtual `private/<id>` directory, while `relative_filename` already starts with `shared/`,
  `shared_checksum/`, or `private/<id>/`. Joining the two finds no healthy table. The name comes
  from on-disk metadata, so an absolute or `..` name is rejected, not followed.
- **One reader at a time.** Each reader is destroyed before the next table opens, so descriptor use
  stays flat however many tables a backup holds (`BackupVerifyTables.OpensOneTableAtATime`).

The check describes the backup only at the moment it runs: `verify` takes no lock (invariant 7). A
caller that verifies and then restores holds the shared `.backup.lock` across both calls.

# Backup replay position

A backup that copies transaction logs must never give a store a `txn.state` ahead of its table
files, or a restore skips writes they lack. A position behind them only replays writes they hold,
which replay already tolerates: the live store restarts behind after a crash between a flush and its
`txn.state` write, and the commit ring a flush reads its position from is sampled
(`TransactionLogStore::commitFinished`). So `captureTransactionLogStores` pins each store's
retention and reads its `txn.state` before the listing. Every position it reads was recorded after
its flush installed, so the listing holds those files or their compacted successors.

- **A listing that flushes is preceded by a recorded flush.** `OnFlushCompleted` records a flush's
  position on the flush thread and can run after `Flush()` returns, so a position read before the
  listing would otherwise lag the whole flushed memtable on every backup (the harper#4507 repro).
  The capture flushes, then calls `recordFlushedLogPosition` with the sequence read before that
  flush, as close does. Every commit at or below it is in the flushed memtables, so the recorded
  position is never ahead. A two-phase-commit (`TransactionDB`) listing flushes even with
  `wal_size_for_flush` at its maximum, so it takes this path too. The listing still runs with its
  original options, keeping RocksDB's minimum-needed WAL selection. Like the listing's own flush,
  this one waits out a write stall (invariant 16), with `.backup.lock` held on the directory path.
- **A store registered after the capture is copied without `txn.state`.** The listed files can hold
  its commits, and its live position could already be past them, so it replays from its first
  retained entry.

Only the descriptor's own flushes are recorded. A read-only or secondary view can remain stale even
after the writer stops, while the shared `txn.state` has advanced. Back up on the primary, or stop
the writer including pending flushes and close, open a fresh read-only view, and keep the writer
stopped throughout the backup. Backing up a stale view is documented as unsupported rather than
enforced.

# Pending-wake threadsafe functions stay ref'd

A lock waiter (`withLock()`, or `tryLock(key, onUnlocked)` on a held key) and a coordinated-retry
commit parked on another transaction's write intent are each delivered through a one-shot threadsafe
function, often called from another env's thread. These stay **ref'd** from creation until their
single release (delivery, park timeout, descriptor close, or env teardown). Unref'd, a worker with
no other handle exits with code 0 before its wake arrives (harper#2312), and an uncontended
same-thread `await db.withLock()` never runs its queued call. Each wait has its own TSFN, so the
existing release is the unref; a ref count like `registerCommitCompletion`'s would duplicate it. A
waiter on a lock that is never released therefore keeps its thread alive, like any other pending
I/O, and closing the waiter's own database does not cancel it. A parked commit is bounded by
`ROCKSDB_JS_PARK_TIMEOUT_MS`.

`lockCall`, `onLockCallbackComplete`, and env cleanup dispatch the next waiter through
`dispatchNextLockCallback` with `locksMutex` held. The mutex protects both the TSFN call and
publication of `LockHandle::activeCall`, so cleanup cannot miss a dispatched call or let Node free
its TSFN mid-call. Cleanup first drops the dying env's queued callbacks, then marks its active
completion done and hands the lock to a surviving waiter. This covers both a call still queued on
the env's loop and an async callback whose promise never settles before worker termination.
`napi_closing` means the TSFN must not be released again; that waiter is skipped. `isRunning` and
`activeCall` are read and written only under `locksMutex`.

Completion state and its shared ownership are allocated during enqueue, before a callback is
accepted into the queue. Handoff and delivery only copy existing shared pointers, so allocation
failure cannot strand an accepted queue during completion. The TSFN's context owns a reference until
its finalizer runs; each `.then()` handler owns another reference freed by its finalizer because
only one handler ever runs. The lock retains the active call independently of those JS handlers
until completion or env teardown.

`completed` makes completion exactly-once across direct delivery, promise handlers, and teardown.
Every path that does not hand the callback off completes it, including a call delivered to a dying
env (`env == nullptr`, or a failed `napi_call_function`); on a live env it also rejects the caller,
with the callback's own exception when one is pending. Completion and dispatch act only on the
`LockHandle` the callback was dispatched for, never on whatever the key maps to now: `unlock()` or
the owner's close can erase that lock mid-callback, and a key-only lookup would clear `isRunning`
on, or erase, a newer lock of the same key and break mutual exclusion. Both callback paths clear
pending exceptions, including the notification-only path used by `unlock()` and owner close: Deno
does not report an exception left pending when a TSFN callback returns, so the next waiter's
`napi_call_function` would fail on it and pass the lock on early. Completion releases the lock
before settling the caller's promise because Deno runs the caller's continuation inside the settle
call. Regressions: `test/pending-wake-liveness.test.ts` and `test/lock.test.ts`.

# WriteBufferManager flush policy and arena size

The process-wide `WriteBufferManager` is shared by every database, so two of its defaults are chosen
for many databases and column families, not for one.

- **A stalling manager runs `kFlushLargestAcrossDBs` unless the caller chose a policy.**
  `kFlushOldest` only flushes the database being written (`HandleWriteBufferManagerFlush`). When the
  charged memory sits in other databases' memtables that receive no writes, the writer stalls and
  nothing flushes them; the stall never clears (rocksdb-js#822 class). `kFlushLargestAcrossDBs` runs
  a background sorter that flushes the database holding the most flushable memory whoever is
  writing. Without stalls it measured slower, so the default follows `allowStall`
  (`DBSettings::getWriteBufferManagerFlushPolicy`), and `DBSettings::Config` re-applies it to the
  live manager whenever `allowStall` or the policy changes. `SetFlushPolicy` is safe on a live,
  shared manager in RocksDB 11.12, but it publishes the policy before starting the sorter thread, so
  a failed start restores the previous policy. Because databases here use `atomic_flush`, RocksDB
  picks the flushed column families before it looks at oldest-versus-largest, so `'largest'`
  currently behaves like `'oldest'`. `test/fixtures/fork-wbm-cross-db-stall.mts` builds the wedge on
  purpose. Each idle peer must hold a flushed generation in retained history plus a small mutable
  memtable. With a retention target of 1, flushing a peer's only memtable frees nothing, so a
  fixture without the extra generation stalls under every policy.
- **The arena block is a per-column-family floor on the budget.** Each written column family holds
  one memtable arena block charged to the manager, idle or not. `resolveArenaBlockSize`
  (`db_descriptor.cpp`) scales the automatic size with the attached manager's budget
  (`budget / kArenaBudgetDivisor`, at least `kMinArenaBlockSize`, at most RocksDB's own
  `min(1 MiB, writeBufferSize / 8)`). Above a 128 MiB budget that keeps the floor near
  `touchedFamilies / 2048` of it; below 128 MiB the 64 KiB minimum dominates. It reads the budget of
  the manager the database holds, when the family opens, the same way and for the same reason as
  `resolveMaxWriteBufferSizeToMaintain`. Without a manager the size stays RocksDB's. The minimum
  exists because concurrent memtable inserts take per-core arena shards of `block / 8`. Smaller
  blocks refill shards more often and send more allocations to the shared arena mutex. Both
  constants are named so a benchmark can move them (`benchmark/wbm-flush-policy.mts`).

# SST filters and where their blocks live

`buildColumnFamilyOptions` (`db_descriptor.cpp`) writes a whole-key Bloom filter into every SST
(`bloomFilterBitsPerKey`, default 10, `0` = none). Whole-key only: a `prefix_extractor` would change
which keys `Seek` and range reads visit, so none is set. The options are rebuilt from code on every
open (only compression, and on a writable open the blob settings of the families it does not target,
are restored from OPTIONS), so a database written without filters opens with them and its files gain
filters as compaction rewrites them; every built-in filter policy reads every built-in filter, so
mixed files are fine.

A filter only saves work for a file whose key range contains the key but whose data does not:
RocksDB already skips files by their key bounds. A sequentially loaded database (Harper's YCSB load)
has disjoint ranges across levels, so a present-key get reads exactly one data block with or without
filters; the gain is on absent keys (one data-block read saved per probed file) and on overlapping
files (random-order writes, updates sitting in L0). Measured October 2026 with
`benchmark/sst-filter-get.mts` (random-order 8M keys, 3 L0 files over the last level) and Harper's
YCSB at 2x its 8 GiB budget (17.2M records, 111 MB of index and 21.5 MB of filter):

- **Filter blocks stay with the table reader, beside the index, not in the block cache.** Moving
  index and filter blocks into the cache (`cache_index_and_filter_blocks`, with or without L0
  pinning) added a cache lookup per probed file and took the index's 111 MB out of the data cache:
  YCSB C +1.6% instructions per op and B -3.4%, against +0.3% and -7.5% here. The cost of this
  placement is memory outside `blockCacheSize`: 1.25 bytes per key, beside the index that already
  lives there (6.5 bytes per key in that database). Pinned L0 metadata also has no bound against the
  cache capacity across many column families.
- **Bloom, not Ribbon.** Equal get cost (within 1% instructions); Ribbon's filter is 29% smaller
  (0.36 B/key) but its construction takes ~3x the temporary memory, which no budget accounts for.
- **`optimize_filters_for_hits` stays off.** It drops last-level filters, and absent-key gets
  (Harper's insert existence checks) then cost 73% more instructions.
- Scope follows `writeBufferSize`: the first opener in the process sets every existing family; a
  later open of a live family keeps its table factory. Filter bits do not change read results.

# Close does not wait for compaction

After `DBDescriptor::finishClose()`'s close-time flush succeeds, no close step waits on compaction
progress: compaction is not needed for durability, and waiting for the backlog made a large,
write-heavy database take minutes to close (rocksdb-js#1001). Four things hold it:

- **Cancel, never `WaitForCompact`.** After the flush (and the opt-in `compactOnClose` pass, whose
  `CompactRange()` returns only when its compaction is done), `finishClose()` calls
  `rocksdb::CancelAllBackgroundWork(db, false)`: running compactions see `shutting_down_` between
  keys and abort, and `DB::Close()` unschedules queued ones and waits only for running jobs.
  `DBDeleter` calls `Close()` too. `WaitForCompact` waited for every queued compaction, and for one
  that RocksDB will not schedule it waits forever. `CancelAllBackgroundWork(true)` is also wrong: it
  waits for jobs queued in the process-wide thread pool behind other databases' compactions.
- **Our flush is the only close-time flush.** RocksDB's own shutdown flush (in
  `CancelAllBackgroundWork` and `Close()`, run whenever a `disableWAL` write ever happened) uses
  `allow_write_stall=false`, and with `atomic_flush` it checks every column family for a stall
  before it looks at whether any memtable has data, so even after our flush it can wait for
  compaction to clear a stall. `DBDescriptor::open` sets `avoid_flush_during_shutdown`; in exchange,
  `~DBDescriptor` flushes a descriptor that is released without a successful close-time flush (a
  quarantined close at process exit), which RocksDB's implicit flush used to cover.
- **The flushed log position is written explicitly.**
  `TransactionLogEventListener::OnFlushCompleted` can still be running when `Flush()` returns, is
  skipped once `shutting_down_` is set, and finds no stores after
  `TransactionLogStoreRegistry::Unregister`; a close flush with nothing to write does not wait for
  an earlier flush's listener either. So `DBDescriptor::recordFlushedLogPosition` (writable
  descriptors only, also after the destructor's flush) syncs each store's segments
  (`databaseFlushBegin`, which a flush with nothing to write never triggered) and then records
  `databaseFlushed(latest sequence)`. A clean close therefore records `txn.state` even for log-only
  transactions; a test that simulates a crash after a clean close must remove it.
  `writeFlushedPosition` never moves `txn.state` backward, so a late listener cannot undo it. An
  explicit `flush()` or `flushSync()` records its position too, through
  `DBDescriptor::flushAndRecord` (see
  [an explicit flush reports its position](../transaction_log/DESIGN.md#an-explicit-flush-reports-its-position)).
- **`closeFlushed` makes a retry skip the flush.** Once background work is cancelled, a flush or
  manual compaction fails with `ShutdownInProgress`, so a quarantined close that failed after the
  cancel would wedge its `shutdown()` retry. No write can be admitted after `closing`, so nothing is
  left to flush. It is set only by a successful flush, never by a `destroy()` whose flush failed, so
  a non-destructive retry of that destroy fails instead of reporting a clean close.

`destroy()` flushes too (rocksdb-js#1002). Its files can outlive the call — the deletion fails, or
the process dies first — and with RocksDB's shutdown flush disabled, nothing else persists
`disableWAL` writes. It flushes with `allow_write_stall=true`, because it holds the
`destroyingPaths` gate, and it skips `compactOnClose`. A failed destroy flush does not stop the
deletion (a database with a sticky background error must stay destroyable): `finishClose()` keeps
the error in `closeError`, finishes teardown, and throws it after `db.reset()`. Destroy treats a
completed teardown's error as non-fatal and reports it through `database:closeFailed`. The immediate
flush fires listeners into the transaction-log stores, so `Database::PurgeLogs` takes an operation
guard: the drain at the top of `finishClose()` waits for an admitted `purgeLogs({ destroy: true })`
instead of flushing into the stores it is removing (the crash invariant 16 records for close).

Nothing is logged through the RocksDB info log after `Close()`, which closes that logger.
`test/close-compaction.test.ts` covers close, process exit and worker teardown during a compaction,
`compactOnClose`, the explicit position write, and the retry.

# Synchronous calls register on their own handle

A guarded `Database::*` call (`ACQUIRE_OPERATIONS_LOCK()` in `database.h`) counts itself in its
`DBHandle::operationsInFlight` through `HandleOperationGuard`, and borrows the descriptor the handle
holds instead of copying the `shared_ptr`. Every `worker_threads` env on a path shares one
descriptor, and its counter plus the copy's reference count doubled `getSync()` with four workers on
one database (rocksdb-js#1138). `finishClose()` waits for every attached handle's count
(`waitForHandleOperations()`) and then for the descriptor's, so descriptor work a guarded call
registers before returning is drained too. Four facts make that equivalent to one shared count:

- **Ordering.** The call increments, then reads `closing`. The closer stores `closing` in
  `beginClose()` and only then reads each count. All four are seq_cst, so either the call refuses or
  the drain sees it. On exit the call decrements and then reads `closing` again, notifying only if
  set; if it reads false, its decrement precedes the drain's first read, so no wakeup is lost.
- **Enumeration.** The drain reads `closables` under `txnsMutex`. `DBRegistry::OpenDB` attaches a
  handle there before JS can use it (invariant 28). A handle attached after that read took
  `txnsMutex` after `closing` was stored, so its calls refuse. A handle leaves `closables` only in
  `DBRegistry::CloseDB`, after its own `close()` on its owning thread, or in the closables sweep,
  after this drain.
- **Owner thread.** Guarded calls run only on the handle's owning thread, which is also the only
  thread that resets or reassigns `DBHandle::descriptor` (`DBHandle::close()`,
  `DBRegistry::OpenDB`). So the member keeps the borrowed descriptor alive for the whole call,
  including the exit's `closing` read after the drain has moved on.
- **Re-entrancy.** JavaScript can run inside a guarded call (an options getter, `toJSON`), so
  `Database::Close`, `Database::Open` (of a closing handle) and `Database::Destroy` refuse while the
  handle's count is nonzero; on the owning thread that count can only be a call below this one on
  the stack. Closing or reopening would replace the borrowed descriptor, and destroying would wait
  for the call forever. A call that settles synchronously through a `resolve`/`reject` it was handed
  ends its admission first (`HandleOperationGuard::release()`), except on an admission failure; the
  JS layer passes promise settlers there, which run no JavaScript synchronously.
- **Re-entrant teardown.** A `destroy()` through another handle or a `shutdown()` from such a getter
  would claim the descriptor and wait for the call below it. `DBRegistry::DestroyDB` and
  `RefuseShutdownOnThisThread()` refuse first, before any wait (another thread's teardown can be
  waiting for this call) and before any side effect, when a closable on a descriptor they would
  claim reports `hasOperationOnThisThread()`. Only the owner thread changes a handle's count, so a
  match is a call on this stack and another env's handle never matches. The exit shutdown cannot
  refuse, because `process.exit()` never returns to that call: it marks those entries
  `abandonedAtExit`, closes the rest, and reports them. Later shutdowns, purges and destroys,
  including a worker's cleanup hook after the main thread exits, leave an abandoned entry alone
  instead of waiting. Only the last env's `Teardown()` releases it, when no env is left to resume
  the call. A foreign closer that was already waiting for the call when the process exited still
  waits. A `Transaction::*` call needs no such check: it reads its options before its
  `TransactionOperation`, builds its errors after releasing it, and creates get/getMany async work
  (whose `async_hooks` `init` hook runs JavaScript) before admitting, so it runs no JavaScript while
  admitted. `commit()` still creates its completion while registered (HarperFast/rocksdb-js#1172;
  src/binding/transaction/DESIGN.md, "Synchronous admission").

Iterators, the transaction constructor, backups, checkpoints, commits and column-family reclamation
still use the descriptor's `operationsInFlight` (`OperationGuard`), as does `Transaction::Abort`
while it drains the transaction's async work; other transaction calls register on the transaction
itself. `test/fixtures/fork-sync-operation-destroy.mts` holds calls on two handles open in getters
while a third worker destroys the database, and covers the refusals and the callback case.

# Clear deletes files, then range-deletes what they kept

`DBHandle::clear()` compacts the column family to its last level and calls `DeleteFilesInRange`,
which frees the space at once without writing anything. That call skips every L0 file, the memtable,
and any file a compaction is reading, so it cannot promise an empty family on its own. From RocksDB
11.14 every version install reconciles the oldest snapshot, so the trivial move that ends the manual
compaction can schedule a bottommost-files compaction of the file it just moved; when that
compaction starts first, the clear kept every entry (HarperFast/harper#5223).

So the clear ends with `deleteRemainingKeys()`: one iterator seeks the first and last key and, if
any remain, a single `DeleteRange` from the first key to the last key's bytewise successor covers
them. A family that `DeleteFilesInRange` emptied pays one seek and writes nothing. When the
tombstone was needed, a manual compaction of that range then frees the skipped files' space, after
waiting out the compaction that held them.

- **The tombstone goes to the root database.** `OptimisticTransactionDB` returns `NotSupported` for
  any range deletion, and `TransactionDB` allows one only without concurrency control, because
  transaction conflict checks cannot see range tombstones. A clear never took part in those checks:
  the files it deletes carry no new sequence number either. A transaction that read a cleared key
  can still commit, as before.
- **The tombstone is always logged and synced.** A `disableWAL` handle still writes it to the WAL,
  and the write syncs it: the files it covers are durable, so a tombstone held only in the memtable
  or the page cache would let a crash bring every cleared key back, where `DeleteFilesInRange` was
  durable through the MANIFEST. The sync is paid only when keys remained.
- **The post-pass runs even when `DeleteFilesInRange` fails.** That call can fail after deleting
  some files; the clear still reports its error (the first error wins), but leaves the family empty
  rather than half-cleared.
- **Reclaiming is best effort.** Once the tombstone is written the keys are gone, so a failed or
  cancelled reclaim compaction still returns success and a later compaction frees the space. It
  takes the same cancel token as the clear's first compaction, so a close does not wait it out.
- **Concurrent writes.** A write that finished before `clear()` started is always removed: the
  compaction flushed it, and if its file survived, the iterator sees it. A write that lands after
  the clear resolves always survives. A write racing the clear may go either way, as it did with
  `DeleteFilesInRange` alone: inside the first-to-last range and before the tombstone it is deleted;
  after the tombstone or outside that range it survives.
- **Not the other way round.** Writing the tombstone first and keeping `DeleteFilesInRange` only to
  free space still needs the last key, because bytewise order has no largest key, and it writes a
  tombstone on every clear. It also breaks the cancellation contract: a close that cancels the
  compaction reports "Database closed during clear operation", which today means nothing was
  deleted.
- **Not by stopping the compaction.** `PauseBackgroundWork()` around `DeleteFilesInRange` is
  database-wide: it waits for every running compaction and pauses flushes on every family.
  `AbortCompactions(cf)` is per family, but until `ResumeCompactions(cf)` it rejects every
  `CompactRange()` on that family, so a concurrent `compact()` or `clear()` there would fail as
  paused. Per-family `disable_auto_compactions` persists to the OPTIONS file and cannot stop a
  compaction that already started, which is the failing case. The tombstone needs none of these and
  does not depend on how a RocksDB release schedules compactions.
- **Drop is not affected.** `drop()` of a named family uses `DropColumnFamily`; only `drop()` of the
  default family runs `clear()`, and gets this fix with it. `clear()` is the binding's only
  `DeleteFilesInRange` caller.

# An interrupted creation is finished

RocksDB publishes a new database's `CURRENT` before its first OPTIONS file, so a process killed in
between leaves a directory that lists the default column family and has no OPTIONS file.
`DBDescriptor::open` fails every other database whose OPTIONS file it cannot load, because opening
families that hold data with default options restamps them. It opens this one as a new database, and
RocksDB's own recovery completes the creation in place. Nothing is deleted or recreated.

- **The proof is that nothing durable was written, not that OPTIONS is missing.**
  `isInterruptedCreation` (`core/interrupted_creation.cpp`) requires all of: no OPTIONS file (a
  `.dbtmp` is unpublished); no table or blob file; every WAL a zero-length regular file; no log in
  either transaction-log root (the default one and the caller's `transactionLogsPath`); only the
  default family; and a read-only open reporting sequence 0. The sequence is what excludes a
  database that was written and then cleared, which has no files and an empty WAL. The log roots are
  checked because a commit that only appends log entries uses no sequence: a store directory counts,
  and so do log files in the root itself or in the database directory, where a log named `''` or
  `..` keeps its store. A missing root means no log only when the nearest existing path above it is
  a directory: below a link that does not resolve, it may sit on a volume that is not mounted. Any
  error reading one of them means no, as do a MANIFEST over 1 MiB (it bounds the work, and a
  database nothing was written to has a few hundred bytes) and an empty `transactionLogsPath`, which
  puts stores in the working directory.
- **The decision is made again under RocksDB's `LOCK`.** Without it, another process can finish the
  creation with its own options and write between the check and this open's lock, and this open
  would then reopen that data as a new database. `OpenLockCheck` runs the same check from
  `Env::LockFile` inside `DB::Open`, so the lock is never released between the check and recovery; a
  refusal fails the open with the missing-OPTIONS error. It depends on RocksDB taking `LOCK` through
  `Env::LockFile`, which `OpenLockCheck.RunsWhileTheDatabaseLockIsHeld` pins.
- **Only a writable open finishes it.** A read-only or secondary open of the same directory fails as
  before and writes nothing.
- **Three histories cannot be told apart from a creation that never finished, and also open.** None
  leaves a family whose options apply to data: a database created and never written whose OPTIONS
  files were then removed; one whose only writes used `disableWAL` and were lost with the process
  before a flush; and one whose only history is log-only commits under a `transactionLogsPath` that
  this open does not name, which the database directory does not record.
- **The check reads the database directory only.** The binding sets no `wal_dir`, `db_paths` or
  `cf_paths`; a change that does must pass them to `isInterruptedCreation`, or a WAL holding data
  elsewhere goes unseen.
