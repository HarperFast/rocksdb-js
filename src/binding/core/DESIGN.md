# Verification table

## Slot encoding

A slot is addressed by `hash(dbEpoch, cfId, key) & mask`, so unrelated keys share slots. Lock and
settled-empty values in a shared slot only cause misses, but a version must identify its key: a
producer that stamps one version per transaction gives every key in it the same version, so a plain
version left in a shared slot by key B would answer FRESH for key A after A was rewritten: a stale
read.

`VerificationTable::slotRefFor()` therefore returns the slot together with a 63-bit tag taken from
the same hash (`h >> 1`; keys sharing a slot share only its index bits, leaving 47 independent bits
at 128K slots), and every version that is compared with or stored into a slot goes through
`vtEncodeVersion(version, tag)` (`version ^ tag`, bit 63 kept clear). Callers hold a `VtSlotRef` on
every verify and populate path; the bare-pointer primitives are named `*Encoded` so a plain version
is not passed to them by mistake. Lock and settle operations work on `slotFor()`'s bare pointer
because they never compare versions. An encoding of 0 is unpublishable and never matches.

`test/verification-table-collision.test.ts` reproduces the stale read with a 16-slot table, and
`test/native/verification_table_test.cc` covers the encoding directly.

## Who may publish

A slot may hold a version only while every write of its key invalidates the slot. Three rules keep
it:

- **Only an opted-in handle publishes from a read.** Writes lock a slot only through a
  `verificationTable: true` handle, so `vtPopulateIfSettled()` and the async get's
  `AsyncGetState::vtPublish` refuse to publish through any other handle. The explicit
  `populateVersion()` primitive is not gated; its caller owns that contract.
- **An abandoned transaction's reads bypass the table.** Its staged writes stay readable, but its
  intents are gone and its writer counts no longer hold an opt-in off, so a read could publish a
  version that never commits, or answer FRESH over its own staged write
  (`TransactionHandle::readsBypassVerificationTable()`). Async reads recheck in their JS completion
  before `resolveGetResult()`, because abandonment can happen after queueing or worker execution.
- **The table exists before an opted-in handle can write.** Writers never create it:
  `TransactionHandle::lockVTSlot()` and `Database::PutSync` record no write intent when it is
  absent, and a read that created it later could publish the committed version that an earlier
  staged write's commit never invalidates. `Database::Open` creates it for an opted-in handle
  (`test/fixtures/fork-vt-cold-populate.mts`, `staged-write`).

## Wake registrations

A coordinated-retry park registers a callback on the conflicting holder's `LockTracker`, and the
park can end without that holder releasing: by timeout, by its env exiting, or by its database
closing. `addWakeCallback()` therefore returns a `LockTracker::WakeRegistration` that the park's
`ParkTimeoutRegistry` entry owns and cancels as it ends, so the callbacks registered on a lock are
the parks still waiting on it. `test/fixtures/fork-park-wake-registration.mts` covers each ending;
`test/native/verification_table_test.cc` covers the list itself.

- **The registration holds its list, never the tracker.** The park releases its tracker reference
  right after registering, and dropping one is `unrefTracker()`, which takes the global
  `writerMutex_` that `wake()` already runs under. The list is a separate `shared_ptr` allocation
  that outlives the tracker while any registration holds it, so a registration's iterator stays
  valid until it lets go: only its own `cancel()` erases its node.
- **It is created by the first registration, not with the tracker.** `lockSlotForWrite()` installs a
  tracker under `writerMutex_` on every transactional write; only contended locks get a list.
- **Cancelling cannot recall a claimed callback.** `wake()` marks the list drained under its mutex,
  then runs the callbacks in place, unlocked; once drained, nothing else modifies the list. A cancel
  that loses that race leaves its node alone and the callback runs anyway, which is why the park's
  closure keeps its weak references and exactly-once gate.
- **`wake()` does not allocate.** Callers hold `writerMutex_`, and `releaseWriteIntent()` runs after
  the releasing transaction's commit has landed, so a throw there has no recovery. Running the
  callbacks in place is what avoids a second container (an empty `std::list` allocates a sentinel on
  MSVC).
- **Lock order:** `wakeCallbacksMutex -> WakeList::mutex` when adding, and the registry's mutex
  `-> WakeList::mutex` when a park cancels. Nothing is called while a list mutex is held, so it is a
  leaf.
- **A park cancels before it resolves.** `ParkTimeoutRegistry::resolve()` cancels before calling the
  TSFN, so JavaScript that observes a park's result never sees it still registered.

## Participation is per column family

Slots are keyed by database epoch and column family, not by handle, and outlive the handle that
seeded them. Every write path checks its own handle's `enableVerificationTable`, so that flag must
agree across every handle on a column family once any of them participates. `DBRegistry::OpenDB`
keeps it on `ColumnFamilyDescriptor`:

- **A later handle inherits participation.** Once a `verificationTable: true` handle attaches, every
  handle that attaches to that generation participates, for as long as the generation lives in that
  descriptor, because a slot it seeded can still be trusted after it closes. A handle that left the
  option unset joins silently.
- **An explicit opt-out ends participation once no handle participates.** A
  `verificationTable: false` handle (`DBOptions::verificationTableExplicit`) is refused with
  `ERR_VERIFICATION_TABLE_CONFLICT` while `verifyingHandles` is nonzero, since its writes would skip
  slots those handles trust. With none attached, it opens and clears the column family's flag, so
  later handles that leave the option unset do not participate either. The slots the earlier
  participants seeded stay in the table; a later opt-in is an ordinary one and passes the checks
  below, which settle them once the opt-out handle has detached.
- **Opting in fails while a non-participating writer may exist.** A write staged without the option
  holds no write intent, so a slot seeded after the switch would survive its commit. The open is
  refused with `ERR_VERIFICATION_TABLE_CONFLICT` while a non-participating handle is attached
  (`nonVerifyingHandles`), or while a transaction still holds a write staged through one on this
  column family (`nonVerifyingWriters`). Each transaction counts once per family
  (`TransactionHandle::nonVerifyingWriters`, default family included) and, once a write is staged,
  releases only when its RocksDB transaction is deleted (a first write that fails gives its count
  straight back): `resetTransaction()`, or the `close()` that wins the `closed` gate, after its
  async-work drain; a later `close()` waits for that one (`closeProgress`), and a GC orphan close
  runs the same body. A commit still running therefore keeps the count, and so does a transaction
  that is closing on another thread. The one earlier release is `abandonStagedWrites()`:
  `abandonWrites()`, a write refused for a dropped family, or a commit refused at admission for one
  sets `writesAbandoned`, which bars every later write and commit, so the staged writes can never
  land. It runs only where `close()` and `resetTransaction()` are excluded (an admitted call, or the
  commit's registered async work); an abort that defers to a teardown close leaves the release to
  it. Retryable `IsBusy` / `IsTryAgain` conflicts call `resetTransaction()`, discarding the staged
  writes and releasing their counts; the caller must re-run the transaction body. Other commit
  failures that retain the staged writes keep their counts until reset, close or abandonment.
  Staging through a handle is sequenced before that handle's `close()` on its owner thread, so
  `OpenDB` reads the handle count first and the writer count second. The count
  (`NonVerifyingWriterCount`) is its own allocation and doubles as its reference count: holding the
  `ColumnFamilyDescriptor` instead would let a transaction outliving its database destroy the
  column-family handle after it. Activity on other column families never blocks the switch. Once a
  non-participating handle has detached (`nonVerifyingHandleDetached`), the switch also settles
  every slot, since that handle could seed a slot (`populateVersion()`) that its own writes left
  stale.

`test/verification-table.test.ts` (`participation is per column family`) covers both.

## Record compaction filter

`record_compaction_filter.{h,cpp}` removes the records another addon's `removable_after` function
reports due during compaction. The user-facing contract, including what the provider must guarantee,
is `docs/compaction-filter.md`; these are the constraints the code cannot state.

- **The decision is a foreign function called with no JS environment.** `compactionFilter.native` is
  a `rocksdb_js_record_filter_v1*` (`include/rocksdb_js_record_filter.h`; a provider keeps its own
  copy of the same declarations) carried in a type-tagged external; `openDatabase` checks the tag
  and `recordFilterRejection()`. `RecordCompactionRules` copies `removable_after` and `ctx` at that
  open and keeps the struct pointer only as the filter's identity, so no compaction reads the
  struct. A compaction can outlive every handle and the env that passed the filter, and Node unloads
  an addon when the last env that loaded it exits, so `DBRegistry::OpenDB` pins the module
  containing the function (`pinRecordFilterModule()`) as its last fallible step before it publishes
  a filter. An open that is refused or fails therefore pins nothing. `ctx` is opaque, so memory it
  points to in another module is the provider's to keep.
- **The provider returns a time and never sees the cutoff.** `FilterV3` removes only when the result
  is finite and less than the compaction's cutoff, so the comparison that protects snapshots is
  ours. A callback that took the cutoff and returned keep/remove would make every provider repeat
  that comparison correctly.
- **A filter's identity is its struct address** (`RecordCompactionRules::operator==`), which is what
  the open-conflict check compares; a null `native` is the empty rules that remove nothing.
- **The cutoff is bounded by the oldest snapshot.** RocksDB calls a filter on the newest version of
  a key with no sequence number and ignores snapshots, so no filter can tell which snapshots see a
  value, and none can exclude a snapshot taken after its compaction started.
  `resolveCompactionCutoffMs()` uses `min(now, oldest snapshot time)`, with the clock read before
  the snapshot list in `CreateCompactionFilter`: a snapshot the read misses was registered after
  `now`, though RocksDB sampled its recorded time before registering it. A removed value had
  therefore already expired when every snapshot that can read the output was taken, provided the
  wall clock did not step backward in between and the provider did not change the rule values behind
  `ctx`: a change can make a value's time earlier, and it does not recall an answer a running
  compaction already has. `rocksdb.oldest-snapshot-time` is 0 both for "no snapshot" and for a
  snapshot whose clock read failed, so 0 is trusted only with `rocksdb.num-snapshots` at 0;
  otherwise the compaction runs unfiltered.
- **The factory holds the root `DB*` and nothing of ours.** `CreateCompactionFilter` runs on
  compaction threads that `finishClose()` waits for, so a `DBDescriptor` reference there would skip
  a last-handle purge (AGENTS invariant 6, the listener case). The root DB outlives its own
  compaction threads. The pointer is published after `DB::Open` returns; a compaction that starts
  earlier, or before a column family's rules are set, gets no filter.
- **One factory per database, installed at `DB::Open`.** `compaction_filter_factory` is immutable
  and RocksDB opens every existing family in the first open, so the factory goes into the base
  column-family options when that open carries `compactionFilter`, and rules are kept in it per
  column-family id. A non-null factory makes `Compaction::IsTrivialMove` refuse trivial moves in
  manual compactions, which is why it is not installed unconditionally. It also changes two defaults
  that `DBDescriptor` turns back off: `periodic_compaction_seconds` becomes 30 days for every family
  (set to 0 in `open`), and `kIfHaveCompactionFilter` rewrites the bottommost level (`compactRange`
  passes `kSkip` unless it is a caller's own compaction of a family with rules).
- **Rules are published as `DBRegistry::OpenDB`'s last step**, past its last throw, so a failed
  native open never changes what a compaction removes. `reserveRules()` allocates before the handle
  attaches so that step cannot throw, under `columnsMutex` and only for a family still registered,
  because `retireColumnFamily` forgets a dropped family's rules under the same mutex. Rules that
  remove something can change only while no handle has the column family open; each subcompaction
  copies its rules and fixes its cutoff when RocksDB creates its filter. That is the registered
  filter (`RecordCompactionRules`); the values a provider keeps behind `ctx` are its own and can
  change at any time, with no fence from us.
- **A removal is a write with no write intent**, so it breaks "every write of a key invalidates its
  slot" (Who may publish). The listener therefore sweeps the table (`settleAllSlots()`) in
  `OnCompactionCompleted`, which runs after the output is visible, when a job of that family removed
  something. A filter is given no job id, so the removal is attributed through the thread: RocksDB
  runs a subcompaction's filter calls between `OnSubcompactionBegin` and `OnSubcompactionCompleted`
  on one thread (`CompactionJob::ProcessLocalKeyValueCompaction`), and the completed callback
  carries the job id that `OnCompactionCompleted` later reports. Re-check that on a RocksDB upgrade.
  If recording a job id throws, `attributionLost` latches and every later successful job of that
  database sweeps until its factory is destroyed: it sweeps too often, never too seldom. RocksDB
  skips the callbacks during shutdown, when the database's slots stop matching anyway (a reopen has
  a new `vtEpoch`).

`test/native/record_compaction_filter_test.cc` covers the dispatch to `removable_after`, the
comparison and the cutoff; `test/compaction-filter.test.ts` covers the option checks, the open
rules, real compactions under a snapshot and a provider loaded only by a worker that has exited,
against the provider addons in `test/fixtures/record-filter-provider/` (built by
`test/global-setup.ts`).
