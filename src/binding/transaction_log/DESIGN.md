# Transaction-log mapping capacity

A reader's external buffer has a fixed length. `TransactionLogFile::getMemoryMap()` records the
smallest exposed capacity under `fileMutex`; `writeEntriesV1()` refuses a batch whose end would
exceed it. The store rotates on no progress, preserving each complete transaction in one segment.
The capacity remains recorded after readers release their views.

`writeEntries()` holds `fileMutex` through lazy open, header creation, and the first append, so
readers cannot force repeated rotations before an oversized first batch lands. Recovered header-only
segments remain readable; an oversized batch rotates away if their capacity was already exposed.

Internal index maps may be replaced before the first reader handout. After exposure, an active map
remains pinned so the POSIX writer continues extending its file overlay. Windows releases an
undersized internal view before extending the file for a reader's first full-capacity mapping. A
requested capacity is always raised to the written extent under the file lock. `Database::Open`
rejects `transactionLogMaxSize: 0`: an unbounded segment would outgrow every fixed capacity, so
preserving it needs reader remapping or, on Windows, pre-extending the file to the reservation.
Internal callers that pass `0` get the default limit from the store constructor.

The JS reader needs no remapping; its filtered-entry transition still refreshes the final extent
before leaving a rotated segment, and traversal skips empty retired segments.

# Retention and the sequence witness

Retention deletes any segment that is old enough and lies wholly at or before `txn.state`'s flushed
position, including the segment `txn.state` names and the writer's current segment. `doPurge()`
retires the current segment from the writer (`retireCurrentSequenceLocked()`) before unlinking it,
so a refused unlink leaves an ordinary frozen segment; the next append creates the next segment
lazily, as after any rotation.

Once every segment can go, `txn.state` is the only durable record of the highest sequence used.
Three rules keep it a sound witness:

- `load()` never appends behind it: with the named segment gone, the writer starts at that
  sequence + 1, or at the sequence itself when the offset is 0 (a rotation published before the
  segment was written). Appending lower would land before the position a replay starts from.
- `writeFlushedPosition()` never moves it back, since flush jobs can complete out of order.
- Purge syncs it, and its directory, before unlinking the highest registered segment
  (`syncFlushedStateForPurge()`), and keeps that segment if the sync fails. Deleting any lower
  segment leaves a higher file as the record, so only emptying a store pays the fsync, under
  `writeMutex`. A filesystem that rejects directory fsync keeps that last segment, as before this
  rule. The record stays an 8-byte in-place overwrite at offset 0, inside one sector, so the flush
  path takes no extra fsync.

A backup pins retention and captures `txn.state` before it lists its table files
(`captureTransactionLogStores`). The pin holds off ordinary purges until the segments are copied: a
purge reads a newer flushed position and could delete entries the captured one still needs replayed.
A stalled backup stream therefore suspends retention for its store until the stream ends. A store
first registered after the capture is copied without `txn.state`, so a restore replays it from its
first retained entry.

# Conditional close

`tryClose()` (the only caller is `purgeLogs({ destroy: true })`) may set `isClosing` only when no
transaction is bound-but-unwritten (`pendingTransactionCount`) or written-but-uncommitted (a
non-sentinel uncommitted position). The two are read in separate critical sections — the count under
`transactionBindMutex`, the positions under `writeMutex` + `dataSetsMutex` — and a transaction hands
off from one to the other inside `writeBatch()`, so one that binds and writes between the reads is
in neither. `transactionBindGeneration` closes that gap: every bind goes through
`tryBindTransaction()`, which bumps it, and the latch refuses if it moved since the count was read.
A bind that is later abandoned also refuses that attempt; the store stays registered and the next
destroy closes it.

Two tighter alternatives are deliberately not used. Holding `transactionBindMutex` while waiting for
`writeMutex` would make JS-thread binds wait on retention's file I/O. Try-locking
`writeMutex`/`dataSetsMutex` under it would refuse to destroy an idle store whenever a reader, a
flush callback, a backup snapshot or a stats call holds `dataSetsMutex`.

# A failed sync freezes the flushed state

`databaseFlushBegin()` syncs every segment before RocksDB flushes, and `txn.state` then records how
far the log is covered by flushed data. If any segment sync fails, the store latches `logSyncFailed`
and `txn.state` stops advancing for the life of that store instance, reported once through
`log.warn`. A later successful sync does not clear it: after a failed `fsync` the kernel may mark
the dirty pages clean, so a later success proves nothing about the bytes it lost. The latch is per
instance, not persisted: an in-process close and reopen builds a fresh store whose new file
descriptors no longer report the earlier error, so the first sync after a reopen can advance
`txn.state` again. Holding `txn.state` back has three costs: a longer replay on restart, retention
that cannot purge past it, and a lower position for `recoverTail()` to protect (invariant 14), so a
crash after the failed sync can discard an unclosed batch's surviving prefix that a later completed
flush already put in SST. Advancing it instead could let a restart skip log entries that were never
durable.

# Exact-start lookups

`query({ start, exactStart: true })` returns everything from the first entry whose timestamp equals
`start`. Timestamps are not ordered (`setTimestamp()` adopts origin and replay timestamps), so a
larger timestamp ends nothing. The running-maximum index gives only a lower bound, and a miss used
to scan to end-of-log.

A query bounded by `until` takes the stop-to-tail jump only when `mayJumpTo()` proves its target
does not pass the other iterator's unread physical position. A span proven timestamp-safe can still
cross that boundary. A refusal holds for the rest of the pull, because the bound cannot move until
the next pull, which retries.

`TransactionLogStore::findPositionByTimestamp(timestamp, &span)` also returns a span `[stop, tail)`
that holds no entry with a timestamp at or below `start`; the reader jumps over it once. Per
segment, the index walk keeps two scalars for entries below the running maximum: their minimum
timestamp and the end of the last one. The last possible candidate in a segment is then the later of
the next maximum key above `start` and, when that minimum is at or below `start`, the last such
entry. That gives the same yes/no answer per segment as a full suffix-minimum index. Precision is
lost only inside the one segment holding the newest candidate. Memory stays constant per segment,
where a suffix-minimum stack grows with every entry below a high outlier.

`tail` is the newest examined byte and moves down to anything the scan must still see. Keep these,
each covered by a test:

- **Live tail.** `tail` names the newest _visited_ segment's indexed extent, never
  `currentSequenceNumber`, which can name a segment not yet created. A match appended later lands
  past it.
- **Batch boundary.** `tail` is always the start of a batch: the end of a complete walk is the
  written extent, which `writeEntriesV1` advances only by whole batches, and an incomplete walk or a
  framing break falls back to the end of the last indexed entry carrying
  `TRANSACTION_LOG_ENTRY_LAST_FLAG`. A reader that jumps therefore reads the first entry of the next
  batch, and its flags, before any other entry of it. Logs written before batches were kept within
  one segment can hold a batch split across a rotation, and a segment with no flagged entry falls
  back to its header; there the jump lands where a sequential reader crossing the rotation would, at
  a segment start.
- **Unindexed suffix, framing break, missing sequence.** `tail` stops below each, so the reader
  still raises `CorruptFrameError` and `TransactionLogGapError` as before.
- **Purge after positioning.** A jump into another segment maps the tail, then re-checks
  `TransactionLogStore::segmentRemovals` (process-wide, bumped and read under `dataSetsMutex`). If
  it moved, the reader scans and reports the gap. A start that is already past the stop jumps inside
  `query()`, so a purge after `query()` returns is ordered after that jump.

The first lookup in a process still indexes every segment from the newest down to the start. The
index then persists per segment, so later lookups pay only the walk.

# Iterator handoff

`query({ until })` stops before parsing or filtering any frame at or past the other iterator's
unread segment and offset. `done` proves the reader reached that cursor; `endOfReadable` throws if
readable input ends short of it. Timestamps cannot express that boundary because commits can arrive
with older timestamps.

The bound is not compared per frame. A cursor moves only through its own `next()`, `peek()` or
`close()`, and a pull runs none of those on the iterator bounding it (nothing enforces that against
a subclass overriding an internal method to advance another iterator; doing so is unsupported), so
`next()` turns the bound into one local limit (`scanEnd`): `size`, or the bound's offset when that
is nearer in the current segment. It recomputes the limit on entry and after any change to `size` or
the segment. The corruption bound (`limit`) is a second per-pull local, recomputed at the same
points, and it and `corruptFrame()` read the unclamped `size`: a frame straddling the bound is read
whole, and clamping would report it as corrupt and cap the resync search at the bound. `reached`
true implies `position >= scanEnd`, so an empty scan falls through to `endOfReadable`, which reports
`done`.

A bound must come from the same logical log, which `TransactionLog.equals()` decides natively:
`TransactionLogHandle` copies the database's resolved `identityPath` at construction, and `equals()`
compares it and the log name. Display paths are not identities: separate databases can use the same
relative spelling under different working directories, and an expired store reports no display path.
The copy is what keeps the answer stable after either database closes, since the handle's `DBHandle`
and store are weak references. Instances carry an N-API type tag, so `equals()` answers `false` for
an object another class wrapped instead of unwrapping a pointer of the wrong type. The reader
captures `TransactionLog.prototype.equals` at module load, so a subclass overriding `equals()`
cannot vouch for a foreign bound. Equality names the logical log, not its generation: a log
destroyed and recreated under the same name compares equal (HarperFast/rocksdb-js#1023).

The end of segment S and the header of S+1 are the same frontier, even when rotation has not created
S+1 yet. The reader checks that equivalence before probing a successor, and only after covering S's
append-owned extent, not merely its committed watermark: a committed reader must still refuse
catch-up past a pending uncommitted suffix. Missing intervening sequence numbers cannot be treated
as adjacent frontiers.

A cursor used as a bound must be the position the reader will resume from. An unmappable starting
segment retains its original sequence and offset; `startUnmapped` retries that mapping before
advancing, preserving the positioned offset when it becomes readable. If it is gone, `startMissing`
probes successors from below its sequence for the existing gap report, while leaving the advertised
cursor fixed until a successor maps.

The private `LogIterator` brand validates bounds without a per-query registry insertion. Its
comparison uses the start of a cached `peek()` frame rather than the advanced parsing cursor,
including when filtering crossed segments before finding that frame. `peek()` caches only yielded
entries, so reaching the current tail does not end future reads. `close()` clears iterator-private
references and removes its bound; it does not implement `return()`, preserving resumption after a
`for...of` break.

# Aborted batches

`TRANSACTION_LOG_ENTRY_ABORTED_FLAG` (0x02) on a batch's first entry marks a transaction that did
not commit. The flag is only on the first entry, so the reader has to find batch starts: an entry
starts a transaction after an entry carrying `LAST_FLAG`, at a timestamp change (every entry of a
batch carries the batch's timestamp, which recovery also relies on), or when it carries the abort
flag itself. An aborted transaction is skipped until the next start, and the state resets at every
segment boundary and corrupt-frame resync. So a legacy run that never closed cannot expose an
aborted batch, and an aborted batch that lost its last entry hides at most a following batch with
the same timestamp in the same segment, which takes corruption plus a reused origin key. A reader
that enters an aborted batch past its first entry, or resyncs inside one (the decision is not
carried across a resync), reads the rest as live, like the rest of any transaction torn by
corruption; on an uncorrupted log no query resyncs there, and none starts there (see "Positioned
starts"). The validators use the same start rule minus the abort flag itself, and report the flag on
an entry that does not otherwise start a transaction. The flag is written only with
`transactionLogAbortMarkers` on (see "Abort markers"), so a reader from before it was read is never
handed one by default (HarperFast/harper#3253).

# Positioned starts

`query({ startPosition })` parses from the caller's offset without proving it is an entry boundary:
the position must be one this log issued (an iterator's `position`, or a position from
`getLastCommitted()` or `getStats()`), and anything else is undefined. Both consumers only pass
positions they read from this API. Proving a boundary means walking frames from the segment header,
the only anchor a segment has: 0.4 to 4.4 ms per start on the JS thread for a full 16 MB segment,
plus deferred state for segments that do not map at query time. Only O(1) checks remain: an offset
inside the file header, an offset past a retired segment's extent (at `query()` when it maps, else
at the first pull), an offset past the header of a segment that was never written, and a sequence
more than one past the written head (the last segment with bytes: a rotation publishes the next
sequence before creating it).

A start inside a batch, an iterator's `position` after an entry without `endTxn`, begins with a
fresh batch state, so the first entry read is treated as a transaction start. That is correct for
every position a committed read issues: it returns only entries of batches that are not aborted,
whose abort markers are synced before the watermark passes them ("Abort markers"). A position a
`readUncommitted` read issued inside a batch that is later aborted reads the rest of that batch as
live.

A position is crash-durable only up to the last log sync. Appends are synced before a RocksDB flush
(`databaseFlushBegin()`), not at commit, so after an OS crash or power loss a segment can come back
shorter than a position a reader already returned, and the writer appends over that offset again.
The log cannot tell such a position from a good one, so a consumer that keeps positions across a
restart verifies the entry it reads there (Harper saves the transaction's timestamp with each
cursor). `load()` seeds the replay watermark no further than the flushed segment's size, where its
next append lands: `txn.state` can record a log-only commit appended after the sync (it has no
RocksDB sequence of its own), and a watermark seeded past the surviving bytes publishes the first
batch written over them before it commits. The cap is the segment's size, not its last complete
transaction, because a flushed batch can have lost its flag (invariant 14).

A start segment that does not map is classified by the committed watermark's sequence:

- **It still has bytes:** the reader waits for the first pull that maps it, as for any unmappable
  start.
- **Missing below the watermark:** it was purged, since purge moves the watermark past what it
  removes. The first pull raises `TransactionLogGapError` counting it (`gapFloor` one lower). When
  no segment is registered after it yet (a purge that retired the current segment), the error names
  the watermark's segment as the resume point and the iterator waits there: reporting `done` until a
  successor appears would read as caught up.
- **Missing at or above the watermark:** nothing was written there, so only offset 0 or the header
  is valid. One sequence past the written head is the frontier a rotation publishes before creating
  the next segment, and a restart can leave the writer on the head until it writes, so it waits;
  anything further is rejected. The watermark's own segment can also be one that was removed: after
  a restart that seeds the watermark from `txn.state` when that segment is gone and no later one
  holds a complete transaction, or while an uncommitted batch's key is the removed segment's end. A
  start past its header is then rejected with `RangeError`, which the README tells consumers to
  treat as a gap.

The end of a segment and the next segment's header are the same frontier, but an entry's position
stays `{ sequence, end }` because the successor's number is not known when the entry is read. Once
that segment is purged, the position reports a gap even though nothing after it was lost.

# Abort markers

A batch is written before its RocksDB commit, so a transaction that logged and then does not commit
leaves a batch that would replay as committed. With `transactionLogAbortMarkers` on,
`TransactionHandle::close()` of a handle that logged and did not commit calls
`TransactionLogStore::cancelBatch()`: it sets the flag on the batch's first entry (`writeBatch()`
reports that address; the watermark key `committedPosition` is not it), syncs, and only then
releases the watermark position. Every path that ends a transaction reaches `close()`: `abort()`,
orphan collection, a worker's env-cleanup hook (`CloseTransactionsByEnv`, which runs before
`ReleaseParkTimeoutsByEnv`), and `finishClose()`'s sweep. Whether a batch is marked is decided by
the flag as it was when the attempt that logged it began (`cancelOnAbort`), so turning the flag on
or off never changes how an earlier batch ends. The mark and its sync run on whichever thread closes
the handle: the JS thread in `abort()` or a GC finalizer for an orphan, a teardown thread otherwise.
Only a handle that logged and did not commit pays it.

- **One bit.** The marker is written as `current | 0x02` from the byte as it stands, through a
  separate non-appending descriptor (Linux `pwrite` ignores the offset on the `O_APPEND` one) or, on
  Windows, a second handle with explicit offsets, which shares the cache manager's pages with
  readers' views as appends already do. Nothing else is written. Every mix of old and new bits reads
  as the old state or the new state, and `0x03` cannot come from a torn `0x01 → 0x03` write without
  bit `0x01` changing, which neither value does. The residual risk is a sector made unreadable by
  power loss during the rewrite, the exposure an append that starts mid-sector already has for the
  committed entries sharing it.
- **Durable before acknowledged.** The marker advances the file's `mutationGeneration`;
  `syncThrough()` syncs unless a sync since then already covered it. Syncs serialize on `syncMutex`,
  so aborts waiting at the same moment share one sync. A retry rewrites the byte even when it
  already reads as set: after a failed `fsync` the kernel may have marked the page clean without
  writing it, so only a fresh write and a fresh sync make it durable. `flush()` compares the
  generation as well as the size, so `databaseFlushBegin()` covers a marker that did not grow the
  file, including on a segment whose descriptor is closed.
- **Fail closed.** A failed marker sync also latches the store's `logSyncFailed` (see "A failed sync
  freezes the flushed state"): the kernel reports a writeback error once, so this sync may have
  taken the report for appended pages too. A marker or sync that fails leaves the batch a failed
  cancellation: its position stays pinned, so committed readers and the flushed state stay behind it
  and retention cannot purge its segment, and `writeBatch()` refuses new batches while one is
  unresolved. It is retried before every append, every `databaseFlushBegin()` and store close. An
  ordinary pending batch, including one parked on a write intent, never blocks appends.
  `cancelBatch()` is `noexcept`; a failed cancellation that cannot even be recorded refuses appends
  for the life of the store.
- **Backups.** Once a store has logged a batch with markers on, `snapshotForBackup()` captures the
  segment sizes and the unresolved positions of batches logged with markers on
  (`cancellablePositions`; a batch logged with them off resolves as before and is not waited for)
  under `writeMutex` and `dataSetsMutex` (so no batch is mid-append, its bytes counted while its
  position still equals the `nextLogPosition` sentinel) and waits for each to commit or be marked,
  bounded by `ROCKSDB_JS_BACKUP_UNRESOLVED_WAIT_MS`. A copy taken earlier could hold a batch later
  marked in the live log only, and a restore would replay it. The wait gives up as soon as the
  database or the backup's handle starts closing: those batches are resolved by the transaction
  closes that come after the backup's operation drains, so waiting would only stall the close for
  the full bound.
- **Not undone.** A same-process committed reader never sees an unresolved or aborted batch. A
  `readUncommitted` reader, or a follower in another process, can read a batch before it is
  resolved. A crash between the log write and the commit or abort leaves the batch unmarked, and
  replay redoes it.

# Reader mappings are SharedArrayBuffers

`createMemoryMapBuffer()` (`transaction_log.cpp`) hands a mapping to JS as a `Buffer` over an
external `SharedArrayBuffer` when the runtime exports `node_api_create_external_sharedarraybuffer`
(Node 24.16+; on Windows from the executable, `libnode.dll` or `node.dll`), and falls back to
`napi_create_external_buffer` elsewhere. `supportsSharedTransactionLogMaps()` reports whether the
shared path is available (the API is exported and the addon could be pinned); an individual mapping
still falls back to an external `Buffer` if creating its shared buffer fails. V8 counts an external
`ArrayBuffer`'s bytes toward its external-memory limit (`BackingStore::PerIsolateAccountingLength()`
returns 0 only for shared and empty-deleter stores). From V8 15 (Node 27), once retained external
bytes pass about twice the heap limit, every further external allocation forces a full mark-compact
that cannot free them: holding 32 GB of 16 MiB maps cost 3,324 full GCs (370 s) with a 1.5 GB live
heap, against none for the shared path. A mapping costs address space, not heap, so it is kept out
of that budget.

Consequences of the shared backing store:

- The finalizer runs when the last backing-store reference drops, on whichever thread drops it, not
  on the JS thread. It may only release its `SharedFinalizeHint` reference, whose last release drops
  a `MemoryMap` reference; the `MemoryMap` destructor unmaps and decrements an atomic.
- A failed create may have run the finalizer, may run it later, or may never have registered it, so
  the creator and finalizer share the hint (`core/finalize_hint.h`) and a failed creator releases
  the mapping itself. When the finalizer was never registered, the empty hint stays allocated. Every
  create attempt needs its own hint: the external-`Buffer` fallback cannot reuse one whose shared
  create failed.
- The finalizer can run after the addon is unloaded. Node closes a worker's addons in its
  environment teardown, before the isolate's remaining backing stores are released, and a store
  shared to another thread can outlive the worker entirely. `pinAddon()` therefore pins the module
  (`GET_MODULE_HANDLE_EX_FLAG_PIN`, `RTLD_NODELETE`) before the shared path is first used, and the
  fallback is taken if pinning fails.
- Nothing pressures GC to release a dropped mapping; it is unmapped when ordinary JS allocation
  triggers a collection. A worker that drops mappings and then goes idle keeps them mapped.
- `buffer.buffer` is a `SharedArrayBuffer`: `instanceof ArrayBuffer` is false, `new Blob([buffer])`
  throws from Node 27, and `structuredClone`/`postMessage` share the mapping instead of copying it.

The function is looked up at runtime (`dlsym`/`GetProcAddress`), not linked, so one binary still
loads on Node 22, Bun and Deno: a link-time import of a missing export fails the Windows DLL load,
and elsewhere aborts on first call.

# Purge watermark

`<store>/txn.purged` holds the store's purge watermark `W`, at or above every entry key of every
segment the store deleted, plus a `known` flag and a sequence `T`. `log.getPurgeWatermark()` reports
`W` only while `known`.

- **Durable before unlink.** `doPurge()` first chooses every segment it will delete and resolves
  each one's largest key, then persists `max(W, those keys)` and
  `T = max(T, lowest retained sequence after the purge − 1)`, and only then unlinks. A failed write
  deletes and forgets nothing. A failed unlink, or a crash after the write, leaves survivors at or
  below `T` that `W` already covers, so the record never needs correcting afterwards.
- **Largest key, proven.** A segment this process created tracks it on append (`appendMaxExact`).
  Any other segment is read with `scanMaxEntryTimestamp()`, the timestamp-floor scanner, which
  proves it saw every durable key. The query index (`positionByTimestampIndex`) cannot prove that:
  it is lazy, covers a prefix, includes the header's timestamp slot, and can stop at a zero word
  that hides a later frame. A segment the scanner reports as corrupt is still purged and makes the
  store unknown, so corruption cannot stall retention. An I/O error, or the per-run scan budget
  running out, keeps the segment for a later run. `scanPurgeCandidates()` reads them before the
  purge takes `writeMutex`, the idle current segment included; a current segment's result is kept
  only while its `size` is unchanged, since appends only grow it.
- **Two slots, a sector apart.** Each write goes to the slot that does not hold the current record,
  then syncs, so a torn write leaves the previous record valid. A purge needs no directory
  operation. Both slots unreadable reads as unknown.
- **Baseline rule (`loadPurgeRecord()`).** The watermark is known only when a valid record says
  known and every sequence in `(T, writer's next sequence)` is still on disk. When the writer's next
  sequence is `T` itself (a purge chose the current segment and stopped before its unlink), load
  retires that segment first, as it does for a segment `txn.state` names, so no key lands in a
  sequence the record covers. That check catches an older release's retention (it deletes segments
  without updating the record) and a reused sequence space. A partial directory listing
  (`discoveryIncomplete`) or an unreadable record proves nothing either way, so that open reports
  unknown without persisting it. Every write takes a generation above the newest on disk and keeps
  the disk's watermark when it is higher (`writePurgeRecord()`), so a store whose in-memory record
  is behind cannot overwrite the newer slot. The exception is a retry of the store's own write whose
  sync failed: that write may never reach the disk, so the retry rewrites its slot and leaves the
  last durable one alone. A store without a record is unknown even when its directory is empty: only
  `ResolveStore` creating the directory (`initializeNewPurgeRecord()`) proves a store is new, and
  only a caller's baseline can make it known (see "Purge baseline"). The check cannot detect files
  removed outside rocksdb-js, nor an older release reusing sequences at or below `T` after
  `txn.state` was removed. The documented downgrade procedure therefore removes `txn.purged` as
  well.
- **Destroy** durably marks the record unknown (`invalidatePurgeRecord()`, which writes one where
  none exists) before its purge, its close and the directory removal, which deletes everything but
  the record in no fixed order, can stop part-way, and removes unflushed segments the record never
  covered. If that write fails, the store stays open and registered with every file. A store
  recreated under the same name after the directory is gone starts a new history at 0; one that
  outlived the destroy, or was recreated before it finished, keeps the unknown record.
- **Backups** capture the record under the same lock as the segment list. A segment that vanishes
  before it is copied (only a destroy or an out-of-band delete can, since the retention pin holds
  purges off) makes the backed-up record unknown (`backupInlineContents()`).
- **Read-only opens** re-read the record on each call and combine it with their own load-time check,
  since a writer in another process may purge after they open. A generation lower than one already
  read, or a damaged other slot, can mean a newer record was lost after its purge ran, so either
  reads as unknown.
- Close and rotation never delete segments (`doClose()` empties `sequenceFiles` before its
  `doPurge()` call), so `doPurge()` is the only path the record has to cover.

# Purge baseline

A store created before the record has deletions nothing recorded, so only a caller can bound them.
The record's `tracked` flag says every deletion since the record began is folded into `W`; `known`
implies it. `setPurgeBaseline(B)` makes a tracked, unknown record known at `max(W, B)`.

- **Where a record begins.** The first writable open of a store with no record (`loadPurgeRecord()`,
  complete listing) writes it tracked with `T` one below the lowest registered sequence, or the
  writer's, so everything at or below `T` predates it. The continuity check then runs as for a known
  record: an interior hole refuses tracking at once. A read-only open writes nothing and vouches
  only for a record it opened with.
- **Losing it.** Every path that loses coverage calls `TransactionLogPurgeRecord::loseCoverage()`,
  clearing both flags, and a merge with a newer disk record ANDs both. Nothing sets `tracked` again
  except a new record.
- **Adoption** holds `writeMutex` and `dataSetsMutex`, so no purge lands between the read and the
  write, refuses a store already closing, and writes the flag and the value into one slot: a torn
  write leaves the previous, unknown slot. The value holds from the moment the slot is written, so a
  follower reading an unsynced adoption sees a correct bound, and a later write that reuses the
  failed slot only returns the record to unknown.
- **Encoding.** `0x02` is written only without `0x01`, so 2.14.0 still reads known records and
  rejects a tracked-only slot (unknown); its own rewrite carries no `tracked` bit. After adoption
  the older slot still holds the tracked-only record, which 2.14.0 treats as a damaged slot: its
  writable open rewrites it, and its read-only or secondary open reports unknown until the next
  record write here replaces that slot. An unknown record 2.14.0 wrote is never adoptable: it cannot
  say why it is unknown.
- **No silent restart.** An absent record reads as a store that predates the record, so a record
  must not vanish while its store lives: `createRecordFile()` removes a new record whose directory
  sync failed, `removeTransactionLogStoreDirectory()` deletes it last (and puts back an unknown one
  if the directory still outlives it; behind a symlink or junction it removes only the store's own
  regular files, then the link), and a destroy's own purge keeps it (`keepRecord`), since a bound
  transaction can keep the store alive past the destroy. The registry erases a destroyed store and
  removes its directory under `storesMutex`, so a `useLog()` cannot build a store over a directory
  that is then deleted under it. A `useLog()` from another thread that replaces the closing store
  before the destroy erases it inherits that record too: telling a destroyed closing store from one
  closing with its database, and clearing its directory on the open path while its files may still
  be closing, would cost more than a log that stays unknown. Such a store stays unknown until a
  later destroy removes it. Removing it by hand (the documented downgrade step) or losing its name
  on a filesystem without directory sync starts a new record, and a baseline for it has to cover
  everything deleted before it, including what an earlier watermark covered.

# Last committed transaction

`getLastCommitted().transaction` (also `getStats().lastCommittedTransaction`) names the last batch a
committed read returns before `lastCommittedPosition`. A batch's watermark key is not its address
(see "Abort markers"), and commits finish out of write order, so the head alone cannot name it. Each
entry of `uncommittedTransactionPositions` therefore carries its own batch, set by `writeBatch()`
once the append completed, and the last readable batch released between it and the next entry.
`positionErase()` is the only release: it hands the later of those to the preceding entry, or
publishes it as `lastCommittedBatch` when the entry was the head. So the published batch is never
past the head, and a pinned head costs one candidate per pending key however many batches commit
behind it.

A batch marked aborted is released as unreadable (`commitAborted(position, marked)`), from both
`cancelBatch()` and `retryFailedCancellations()`, and still hands on what was released after it. A
batch released without a marker stays readable, because a reader returns it. The batch is reported
only while its segment is registered: a purge can remove that segment while the head stays past it.
Nothing is recovered at open, since the seeded head is not always a boundary the recovery scan
proved (see "Positioned starts").

Readers take no lock. Every change to the head, to `lastCommittedBatch` or to the registered
segments happens under `dataSetsMutex` and ends in `publishLastCommittedLocked()`, which writes the
head and the batch (when it is before the head and its segment is registered) into `lastCommitted`.
That cell has two slots of atomic fields, each with a version that is odd while it is being written,
and an index of the slot readers use. A publication writes the other slot and then moves the index,
and returns early when the value is the one last published (a commit behind a pinned head).
`getLastCommitted()` reads the indexed slot between two equal even versions, so its two parts are
from one publication, and then checks the index has not moved. Without that check a reader that
picked a slot before two publications could return the second one from its refilled slot before the
index moved to it, and the next read, still directed at the first, would go backwards. It never
waits on `dataSetsMutex`, which writers and `collectStats()` hold, or on a per-file lock, and a
publisher paused part-way cannot hold it up: the slot being written is not the indexed one. It
repeats when a publication moved the index during the read, so the number of repeats has no bound
under publications that keep landing inside reads; each is a few atomic loads against a commit's log
write. `collectStats()` reports the same published value. The one lock a reader can take is on a
store whose head nothing has seeded: that call seeds it like `getLastCommittedPosition()` does,
under `flushedStateMutex` and then `dataSetsMutex`. A handle whose store was released or is closing
gets `undefined` rather than resolving a replacement, like `getPurgeWatermark()`.

A key must belong to one batch for this, and for the head itself: a `writeBatch()` that fails before
any of its entries land gives its key up and zeroes the caller's position, because the tail it was
handed is the next append's key too, and the failed transaction's close would otherwise release that
append.

# Per-log policy

Retention, segment size and age rotation are one database open option each, and the registry entry
keeps the first opener's values for every store on the path. `transactionLogOptions` lets a log
carry its own. Each store directory can hold a `txn.policy` record with the three resolved settings
(`TransactionLogPolicy`): 32 bytes, with a token, a version and a checksum, written to a temporary
name, synced, renamed over the record, and the directory synced. All three are stored even when an
entry named one, so a later change to the database options cannot reach a recorded log through a
field the caller never set.

`resolveTransactionLogPolicy()` (Node-free, GoogleTest-covered) is the only place that decides what
a store runs with, from the record's state, the opener's entry and the opener's database options:

| Record     | No entry                 | Entry                                                           | `null`             |
| ---------- | ------------------------ | --------------------------------------------------------------- | ------------------ |
| absent     | database options         | entry over database options; write                              | sync the directory |
| valid      | the record               | entry over the record; write if it changed, else sync directory | remove             |
| unreadable | database options, _hold_ | all three fields: write; fewer: the open fails                  | remove             |

"Sync the directory" is `Action::Confirm`: the entry asks for what is already on disk, which is also
what an open that changed the record and then failed its directory sync leaves behind. The retry
must not succeed without that sync, so the open fails for as long as the sync does.

An entry answers to the database options of the open that gave it
(`TransactionLogPolicyRequest::databasePolicy`), not the registry entry's, which are the first
registrant's: for the fields it leaves out, for what a `null` returns the log to, and for whether
retention is off (the hold below). A record made from the first registrant's values would outlast
the process with a retention the opener never asked for, and a clear resolved against them lets that
open's retention run delete what its own retention keeps. For a loaded log with no record, whose
settings cannot change, an entry that leaves out a field its open sets differently is refused (a
`null` leaves out all three), and so is a second entry for a log not yet created that leaves the
same field to different database options. Two `null`s for a log not yet created agree whatever their
opens' options, and the log is created with the first one's, retention excepted: entries that agree
can come from one open with retention off and one with it on, when a retention is named or both are
`null`, and `TransactionLogPolicyRequest::adopt()` keeps the off whichever open came first. A log
whose entries name a retention is then created held, and a log both opens clear is created with
retention off. A log with no entry still runs with the first registrant's options, as on `main`.

The merged triple is validated, not the entry: `maxAgeThreshold` 0.9 is valid alone and invalid over
a recorded 2 ms retention. Validation uses `transactionLogRotationInterval()`, the same arithmetic
`writeBatch()` rotates by, after the threshold has been narrowed to the `float` the store keeps, so
a value that passes cannot rotate on every append. The database-level options are not validated that
way, so `writeBatch()` itself skips age rotation when the interval is zero: with retention off (an
unrecorded or cleared log under a `'0ms'` opener, #1079), with a threshold of 1, or with a retention
of a few milliseconds. A fresh segment already meets a zero interval, so rotating by it would never
write.

**Hold.** A store whose `retentionHold` is set deletes nothing by age, at load or in `doPurge()`,
and still cuts segments by its policy. Three cases set it: the record is unreadable, where falling
back to the database retention could delete history the lost record kept; the record is valid while
the opener's database retention is off (`'0ms'`), where the opener asked for no automatic deletion;
and a read-only or secondary load of a log that a writer's kept entry names, since that load cannot
apply the entry and the writer's `purgeLogs()` reaches the store. A purge with `before` still runs
under a hold. `PurgeOptions::suppressAge` extends the second case to a handle that did not load the
stores: `Database::PurgeLogs` sets it from its own handle's retention.

**When records are written.** Only by a writable open, after RocksDB holds the database `LOCK`, so
two processes cannot interleave record writes:

- `AdmitPolicies()` runs between `Register()` and `DiscoverStores()` on a cold open, and from
  `DBRegistry::OpenDB` when a later handle joins an open descriptor. Under `storesMutex` it checks
  every entry before it changes anything. For a resident store an entry must equal the values in
  force; a store's settings never change while it is open, because `writeBatch()` and `doPurge()`
  read them without a lock. For a log not resident, the entry is validated against the on-disk
  record and kept in the entry's `requestedPolicies`. An entry for a store that a read-only or
  secondary open loaded is refused, as `useLog()` refuses a writer adopting that store: skipping it
  would report an open whose entry was neither recorded nor kept. So is any entry when the log root
  is empty (discovery skips it while `useLog()` still creates logs), and an entry for a directory
  that cannot be inspected, where a `null` or a whole entry would pass over a record it never read.
- A resident store whose entry equals values nothing recorded yet gets a record, so the entry
  protects the log from a later open that leaves it out. On a cold open
  (`TransactionLogPolicyAdmission::KeepForDiscovery`) the `DiscoverStores()` call that follows
  writes it with its own records; a handle joining an open descriptor (`Record`) has no discovery,
  so admission stages and publishes its records itself. The store's `policyRecorded` follows the
  file: a publish that renamed the record and then failed to sync the directory still sets it.
- An entry that asks for what is already on disk (a matching record, or `null` with no record)
  resolves to `Action::Confirm`, which syncs the log's directory and fails the open when that fails.
  The record's rename or removal is visible before its directory sync, so an open that failed at the
  sync leaves exactly that state, and a retry that took it as settled would report success for a
  change a crash can still undo. The cost is one directory sync per named log on a cold writable
  open; a log no entry names is not synced. A resident store carries the same fact as
  `policyRecordSynced`: set when the open that loaded or created it applied an entry, or when a
  later handle published or confirmed its record, and clear for a store loaded by an open that left
  the log out, whose record may be one an earlier open failed to sync. A handle that names such a
  log, with settings equal to its record or `null` for a log with none, syncs the directory once
  before it is admitted; `AdmitPolicies()` does that on a cold open as well, since a `null` for a
  resident log is not kept for discovery. A sync covers the state it saw, so a publish that put a
  record in place and then failed clears the flag an earlier confirmation of "no record" had set.
- The sync uses `syncDirectory(…, allowUnsupported=true)`, as the purge watermark does: a filesystem
  that cannot sync a directory, and Windows, acknowledge a record change that a power loss can still
  undo, after which an open that leaves the log out runs with the older record or the database
  retention. The README states this and tells a caller who needs the guarantee to give the entry,
  with every setting it must keep, on every open. Refusing the open there instead would make the
  option unusable on those filesystems, and would still leave Windows uncovered.
- `DiscoverStores()` resolves every directory, applies every record write and removal, and only then
  loads the stores. `load()` runs retention, so a record write that failed after it would leave an
  open that both failed and deleted files. The writes are staged first: every new record, for
  discovered and resident logs alike, is written and synced to its temporary file before any record
  is replaced, so a write that runs out of space or permission leaves every log's record as it was.
  Publishing is a rename per log and is not atomic across logs; a failure or a crash between two
  renames leaves the earlier ones applied, each a change that open asked for, and the README tells
  the caller to repeat the open. Making the set atomic would take a journal that every later open
  has to recover.
- Two listed names that are one directory (a link) are each resolved on their own, so an entry for
  one would replace the record the other was resolved from and then purges by. A writable open with
  entries identifies each listed directory by device and inode (its canonical path on Windows) and
  refuses when a name with an entry shares its directory, or when a directory cannot be identified
  or the log root cannot be listed. A handle joining an open descriptor makes the same check before
  it records a resident log.
- `ResolveStore()` applies a kept entry when a log is first used. Kept entries live as long as the
  registry entry, so a log destroyed and recreated under the same open gets its entry again.

`requestedPolicies` holds, per log, the union of the entries the opens of this registry entry gave
it. An entry for a resident log, recorded or not, is kept too, so a destroy and recreate under the
same open gives the new log its entries again. Two entries for one log must agree on every setting
both name, and each adds the settings the other leaves out; replacing one by the other would drop
those. Entries are published only after every record write of that admission succeeded, so an open
refused by a failed write leaves none, and a cold open whose discovery or timestamp-floor seed then
throws restores what was kept before it (`RetractPolicies()`), since another handle can keep the
registry entry alive. An entry that opens an existing directory under another spelling (a
case-insensitive volume) is refused: discovery and the store map go by the directory's own name, so
it would be accepted and then missed before that log's retention ran. `ResolveStore()` repeats the
check at first use for a name with a kept entry, because two entries that differ only by case can
both be admitted while neither directory exists, and the second one's first use would otherwise
replace the first log's record. On a descriptor that is already open, `OpenDB` runs the admission
once with `checkOnly` before it can create a column family and again after its last check, so an
entry that conflicts with a resident log or a kept entry leaves no column family behind. That second
run can still refuse the open after the family exists, when a record write fails or another thread's
first use created the log with different values in between; the family it leaves is empty and the
same open creates it on a retry.

The registry entry's config is the first registrant's, which can be a read-only handle that loaded
nothing. `DiscoverStores()` therefore also takes the opening handle's own retention-off flag and
holds every log whose resolved retention is not zero when it is set. A log that open clears needs no
hold: it runs with that open's own options, whose retention is zero.

A read-only or secondary load uses the record and never an entry: it writes nothing into what may be
another process's log tree (invariant 19).

A record change is a rename or an unlink followed by a directory sync. If the sync fails the open
throws, but the change is already visible to the next open, and either state is one the caller had
or asked for. Directory sync is a no-op on Windows, where the record's name is as durable as the
filesystem's own metadata journal makes it, like the purge record's.

The record survives what the purge record survives: `removeTransactionLogStoreDirectory()` with
`keepRecord` keeps both, since a store a transaction is still bound to stays registered with its
settings; a full destroy removes it after the segments, just before the purge record, so a destroy
that stops part-way does not leave segments on the database retention. A backup snapshot carries it
as an inline entry: the encoded policy when the record is valid, and a fixed invalid image when it
is unreadable (never the file's bytes, which may sit behind a link or a FIFO), so a restore neither
loses a retention nor gains one.

A release without this record ignores it and purges by its own database retention. That is why the
README tells callers to upgrade every writer first, and to give an older release a database
retention that covers the record's (or none, for a record above the 49.7 days that release can hold)
before it opens the database. Clearing a record first would apply the database retention on that
same open.

# An explicit flush reports its position

`txn.state` advances from RocksDB's flush callbacks (`databaseFlushBegin()`, `databaseFlushed()`),
and RocksDB runs neither for a flush with no memtable to write. A log whose transactions add entries
and write nothing to the database therefore never moved its flushed position, and retention never
deleted its segments. Close already reported the position itself
(`DBDescriptor::recordFlushedLogPosition`); `flush()` and `flushSync()` now do too, through
`DBDescriptor::flushAndRecord()`.

`flushAndRecord()` reads `GetLatestSequenceNumber()` before the flush and passes it to every store's
`explicitFlushCompleted()` after the flush succeeds. Every commit at or below that sequence was in a
memtable the flush waited for, so selecting ring positions at or below it reports only entries whose
database writes are on disk. A commit with no database write takes no sequence of its own and is
recorded in the ring with the sequence the database already had, which is how it becomes reportable.

`recordFlushedPosition()` is shared with the callback path and orders three steps:

1. Select the position from the commit ring.
2. Sync the segments if anything was appended since the last completed sync walk.
3. Publish the position, unless a sync has failed (see "A failed sync freezes the flushed state").

The order matters because of that same log-only commit. `databaseFlushBegin()` syncs before RocksDB
writes; an entry appended after that sync can still share the flush's sequence, and the callback
would have published a position past bytes that were never synced. Selecting first means every byte
before the position was appended before the sync in step 2 began.

`unsyncedAppends` makes step 2 cheap: `writeBatch()` sets it after a successful append (and after
any failure whose extent is unknown), and `syncSegments()` takes it (an `acq_rel` exchange) before
it syncs, under `syncWalkMutex`, so an append that lands during a walk is left for the next one. An
append that finds the flag set leaves it, so a run of commits between two flushes writes the shared
cache line once. That is sound because of two locks the walk and the append already share, not
because of the flag's own ordering. `flushSyncHeld()` reads a segment's size under the `fileMutex`
the append held while it wrote, so a walk either sees the append's bytes or ran before the append
could read the flag, which it then finds clear. A segment the append rotated to is registered under
`dataSetsMutex`, which the walk takes for its snapshot after it took the flag, so the same holds for
a segment the snapshot missed. A walk that fails, or that throws before it synced anything, sets the
flag again. Once a sync has failed the position is frozen, but each report still runs the walk, so
entries appended afterwards are synced. On the callback path the completion syncs again only when
something was appended between begin and completion: never on an idle database, and once per
memtable flush, on RocksDB's flush thread, under sustained writes.

A walk also syncs the store directory when its snapshot holds a segment, with its file created,
newer than the last one it synced the directory for (`directorySyncedThrough`, 0 at load). Syncing a
segment makes its bytes durable and not its name, so without this a flush could report a position in
a segment a power loss removes whole. A segment is registered before its first write creates the
file, so the mark advances only to a segment whose file exists; a file whose status cannot be read
counts as a failed sync, as does a directory that cannot be synced unless a destroy removed it
meanwhile. Either freezes the position like a failed segment sync.

What the walk cannot open is not a failed sync: a directory, or a closed segment it reopens to sync
(one a load inherited past the flushed position). The latch exists because a failed `fsync` can
consume the kernel's error report, so a later success proves nothing; an `open()` that fails synced
nothing and consumed nothing, whatever its errno (`EMFILE`, `ENFILE` and `ENOMEM` are the ones that
pass by themselves). `syncSegments()` then sets `unsyncedAppends` again and returns what it could
not open, `recordFlushedPosition()` publishes nothing and warns once, and the next walk retries.
Latching there would stop retention until reopen over a descriptor shortage that passes. A segment's
status needs no descriptor, so a status that cannot be read still latches.

The directories above a store are synced where they are created: `ResolveStore()` syncs the parent
of a store directory it creates and of every directory that had to be created above it, before the
store exists. A sync that fails removes what was created and fails the log's creation. Leaving the
obligation on the new store instead would lose it with the process, and until then another log under
the same root, which found the root already there, would publish positions the root's own name does
not back. A loaded store's first directory sync also syncs its parent once
(`parentDirectorySynced`), for a directory created by a release that did not. Both that sync and the
creation of a log under an existing root also sync the root's own name into its parent, for a root
whose creation an earlier process was killed in: nothing on disk says which case this is. A sync
that fails there is a failure like any other (the creation throws, the walk freezes the position). A
parent the process may not open (`EACCES`/`EPERM` in `syncDirectory()`'s `openErrno`) is not: a root
this process did not create can sit in a directory it has no read access to, and freezing retention
for every log there would turn a layout that works on `main` into one that never purges. A
filesystem with no directory `fsync` (`EINVAL`, `ENOTSUP`, `EOPNOTSUPP`, as some network and FUSE
mounts answer) is not a failure either, at any of these syncs: every one passes `allowUnsupported`,
so a log on such a mount creates, reports and purges as it does on `main`. That set is the one
`main` already tolerates where it publishes a purge watermark, and it is deliberately not widened:
the same helper decides whether a record's rename counts as durable. (`ENOSYS` is not in it. Linux
turns a FUSE server's missing `fsyncdir` into success in the kernel, so it does not reach here.) The
README states both limits, and that Windows has no directory sync.

The obligation stops at the log root's entry in its parent. A process that creates the root's
missing parents syncs each one it made, but a later open cannot tell which directories above that an
earlier, killed process created, so it does not sync them, and `main` syncs none of them for any
log. That is a stated limit, not a failure, and it gets no sync or latch code here (#1265).

A writable load of a store that has segments starts with the flag set, and marks every segment at or
after the recorded flushed position as needing a sync (`TransactionLogFile::requireSync()`, the
reopen-for-sync path an abort marker on a closed segment already uses). An earlier process may have
been killed after appending and before any sync, and this process is about to publish positions past
those bytes, so its first walk syncs them and the directory instead of finding nothing to do.
Everything before the recorded position was synced before that position was published, which bounds
the work to the segments no flush covered: usually the last one or two, and every segment once for a
log whose position was never reported (a log-only log written by a release before this one).

An explicit flush is frequent in callers that flush on a timer. With the selected position already
written and nothing appended, `explicitFlushCompleted()` does no `fsync` and does not read
`txn.state`: it scans the ring, then takes `syncWalkMutex` and finds the flag clear. It takes that
mutex on purpose. A walk on another thread (a RocksDB flush callback) clears the flag before its
`fsync` returns, so returning on the flag alone would let a flush resolve ahead of the sync that
covers an entry committed before it; an idle flush therefore waits behind a walk in progress. The
callback path keeps verifying the pathname (invariant 31), so a `txn.state` removed underneath an
idle store is restored by the next RocksDB flush, not by an idle explicit one. When entries were
appended but no newer position is selectable (the ring keeps a sample of commits, not all of them),
the walk still syncs: that is what makes "a log-only commit is synced by the next explicit flush"
true.

Measured on an M-series laptop (APFS, where a sync is `F_FULLFSYNC`):

| Path                                                     | This change              | Without it                          |
| -------------------------------------------------------- | ------------------------ | ----------------------------------- |
| Synchronous log-only commit, flag code in / compiled out | 6.54 µs min, 6.61 median | 6.48 µs min, 6.57 median            |
| Async commit, no flush                                   | 8.41 µs                  |                                     |
| Async commit, `flush()` every 100 ms                     | 9.27 µs                  |                                     |
| Async commit, `flush()` back to back (5503 flushes)      | 252 µs                   | no sync, nothing reported           |
| Idle `flushSync()`, 10 logs of 100 segments              | 11 µs                    | 3.4 µs on `main`                    |
| `flushSync()` after one log-only commit                  | 5.5 ms (one sync)        | 10.5 µs on `main`, nothing reported |

The commit rows are 7 runs of 300,000 commits; the difference is inside run-to-run noise. The
back-to-back row is the cost of the sync itself: appends to a segment wait behind its sync, the same
wait a RocksDB flush's begin sync already imposes. Not in the table, because it is unchanged from
`main`: a RocksDB flush's begin walk visits every segment of every log and takes each one's
`fileMutex` to find it clean.

A failure while reporting is logged through `log.warn` and never becomes the caller's flush failure:
the flush itself succeeded.
