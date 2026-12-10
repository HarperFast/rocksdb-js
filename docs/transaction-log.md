# Transaction Log File Format

## Overview

The transaction log system provides an append-only, binary log format for recording database
transactions. The format is designed for:

- **Durability**: Fixed size index entries for fast traversal using binary search
- **Portability**: Big-endian encoding for platform independence
- **Efficiency**: Entry metadata and data are written to separate files
- **Scalability**: Automatic log file rotation

## File Structure

Each transaction log store consists of one or more transaction log sequence files. These sequence
log files have a `.txnlog` extension and are rotated based on a configurable maximum size (default:
16MB).

### Naming Convention

Log files follow the pattern: `{name}.{sequenceNumber}.txnlog`

- `name`: The log store name
- `sequenceNumber`: Sequential integer starting from 1
- Example: `mylog.1.txnlog`, `mylog.2.txnlog`

## Binary Format Specification

```
+---------------------+
+ File Header         | 13 bytes
+---------------------+
+ Transaction Header  | 13 bytes
+---------------------+
+ Transaction Data    | variable
+---------------------+
+ Transaction Header  | 13 bytes
+---------------------+
+ Transaction Data    | variable
+---------------------+
| ...                 |
+---------------------+
```

### File Header (13 bytes)

```
| Offset | Size | Type    | Field      | Description            |
|--------|------|---------|------------|------------------------|
| 0      | 4    | uint32  | token      | Transaction log token  |
| 4      | 1    | uint8   | version    | Format version         |
| 5      | 8    | double  | timestamp  | The latest timestamp   |
```

#### `token`

The token is used to validate that the file is indeed a transaction log.

#### `version`

The transaction log file format version. Currently, version `1` is the latest. Opening a database
whose newest transaction-log segments include one with a higher version (written by a newer release)
fails with an error naming the segment, rather than skipping it, and this release never appends
after such a segment. A malformed or unreadable segment is still skipped.

#### `timestamp`

The timestamp of the most recent transaction log batch that has been written.

### Transaction Header (13 bytes)

| Offset | Size | Type   | Field     | Description                   |
| ------ | ---- | ------ | --------- | ----------------------------- |
| 0      | 8    | double | timestamp | Timestamp transaction created |
| 8      | 4    | uint32 | entrySize | Size of the entry data        |
| 12     | 1    | uint8  | flags     | Transaction flags             |

#### `timestamp`

The timestamp the associated transaction was created.

#### `entrySize`

The size of the data entry directly following the transaction header.

#### `flags`

Transaction entry related flags.

| Flag                                 | Value  | Description                                                                                         |
| ------------------------------------ | ------ | --------------------------------------------------------------------------------------------------- |
| `TRANSACTION_LOG_ENTRY_LAST_FLAG`    | `0x01` | Indicates the last entry for a transaction                                                          |
| `TRANSACTION_LOG_ENTRY_ABORTED_FLAG` | `0x02` | On a transaction's first entry: the transaction did not commit, and readers skip all of its entries |

## Encoding Details

### Endianness

All multi-byte numeric values are stored in **big-endian** (network byte order) format:

- **uint64**: Most significant byte first
- **uint32**: Most significant byte first
- **uint16**: Most significant byte first

This ensures the format is portable across different CPU architectures.

### Timestamps

All timestamps are stored as 64-bit doubles representing milliseconds since the Unix epoch (January
1, 1970 00:00:00 UTC).

## Transaction Buffering

The transaction log system buffers multiple log entries before committing them when the associated
transaction is committed.

```javascript
const log = db.useLog('example');
await db.transaction((txn) => {
	log.addEntry(Buffer.from('some data'), txn.id);
	log.addEntry(Buffer.from('some more data'), txn.id);
});
```

### Buffering Behavior

- Log entries are buffered in memory per transaction ID
- Multiple transactions can be buffered concurrently
- Buffered log entries are NOT written to disk until right before the transaction is committed
- If the transaction log handle is garbage collected, buffered (uncommitted) log entries are lost
- Calling `addEntry()` with an unknown transaction ID throws an error

## Usage Examples

### Basic Usage

```javascript
import { RocksDatabase } from 'rocksdb-js';

const db = RocksDatabase.open('/tmp/mydb');
const log = db.useLog('example');

await db.transaction((txn) => {
	log.addEntry(Buffer.from('some data'), txn.id);
});
```

### Manual Transaction

```javascript
import { RocksDatabase, Transaction } from 'rocksdb-js';

const db = RocksDatabase.open('/tmp/mydb');
const log = db.useLog('example');
const txn = new Transaction(db);

log.add(Buffer.from('some data'), txn.id);
await txn.commit();
```

### Multi-Entry Transaction

```javascript
const log1 = db.useLog('log1');
const log2 = db.useLog('log2');

await db.transaction((txn) => {
	log1.addEntry(Buffer.from('some data'), txn.id);
	log1.addEntry(Buffer.from('some more data'), txn.id);

	log2.addEntry(Buffer.from('some data'), txn.id);
});
```

### Transaction Scoped Log

```javascript
await db.transaction((txn) => {
	const log = txn.useLog('log1');
	log.addEntry(Buffer.from('some data'));
	log.addEntry(Buffer.from('some more data'));
});
```

## Implementation Notes

### Memory Management

- Transaction buffering is managed by the `TransactionLogHandle`, not the `TransactionLogStore`
- When a JavaScript `TransactionLog` object is garbage collected, its handle is destroyed and all
  buffered transaction data is automatically freed
- The `TransactionLogStore` is long-lived and does not hold transaction buffers

### Thread Safety

- All log operations are thread-safe
- Multiple worker threads can write to the same log store simultaneously
- Transactions are bound to a single worker thread

### File Rotation

- Log files are automatically rotated when either the index or data file reaches their configured
  maximum sizes
- Rotation happens on the next write after the size limit is exceeded
- Old log files can be automatically purged based on retention policy. A file is purgeable once it
  is past the cutoff and lies entirely at or before the flushed position recorded in `txn.state`.
  That includes the file `txn.state` names and the file currently being appended to, so an idle
  store whose entries are all flushed ends up with no log files at all. The next write starts a new,
  higher sequence; `txn.state` stays behind as the record of the highest sequence used, and a
  restart appends past it. Before deleting a store's last file, retention syncs `txn.state` and its
  directory; on a filesystem that rejects a directory fsync it keeps that file and warns once.
- `txn.state` is rewritten in place (8 bytes at offset 0, not synced on each flush). Retention
  relies on storage writing that range atomically: a power loss that tears it into a mix of old and
  new bytes can name a later position than was flushed, and retention would then treat unflushed
  entries below it as flushed.
- A reader that starts from the last flushed position, or one already inside a purged file,
  continues at the next retained sequence after that position (or at the next write when nothing is
  retained).
- Downgrading to a release without this rule after a store's last file was purged is unsafe: older
  releases restart an empty store at sequence 1, below the flushed position, so a replay from
  `txn.state` skips the new writes and retention treats them as flushed. Remove the store's
  `txn.state` and `txn.purged` before downgrading. After upgrading again the store starts a new
  record, so its purge watermark is unknown until it is given a baseline that also covers what the
  removed record did.

### Purge Watermark

Each store keeps `txn.purged`, the record behind `log.getPurgeWatermark()`: an upper bound on every
entry key in every file the store deleted. Keys are not ordered within or across files (see below),
so neither file age nor the keys still in the log bound what a purge removed; only the deleted files
themselves did, and they are gone.

- Every purge (`db.purgeLogs()` and the retention that runs when a database opens) raises the record
  to the largest key of each file it is about to delete and syncs it before the first file is
  deleted. A crash in between leaves the record above the files that survived, never below a file
  that was deleted. A record that cannot be written stops the purge and warns through `log.warn`.
  Closing a database and rotating a file delete nothing.
- The largest key of a file this process wrote is tracked as entries are appended. A file written by
  an earlier process is read once, before deletion, by the same scan that
  [the timestamp floor](#the-timestamp-floor-at-open) uses; one purge run spends at most 2 seconds
  on these reads (`ROCKSDB_JS_PURGE_SCAN_MS`, read once per process), and files it could not read
  wait for the next run. A deployment whose files take longer than that to read raises the budget. A
  file whose keys cannot be proven because it is corrupt is still deleted, and the watermark becomes
  unknown.
- The record is reported as known only when every file deletion in the store's history was recorded
  this way. A store whose files an older release deleted after the record was written (detected when
  a sequence after the record's is missing), or whose record cannot be read, reports unknown
  permanently. Files deleted outside rocksdb-js cannot be detected in general.
- A store created before 2.14 has no record. The first writable open starts one at its oldest
  surviving file and records every deletion from then on; it stays unknown until the application
  supplies a bound on what was deleted earlier with `log.setPurgeBaseline()`. That is refused once a
  deletion since the record began went unrecorded, for a hole in the files at the first open, and
  for a record 2.14.0 wrote, since it cannot say why it is unknown.
- `purgeLogs({ destroy: true })` marks the record unknown before it deletes anything, and leaves the
  store open, with its files, if it cannot. A log recreated under the same name after the destroy
  finishes starts a new history; one kept open by a bound transaction, or recreated while the
  destroy runs, keeps the unknown record until a later destroy.
- Backups capture the record with the files they copy, so a restored store keeps its watermark.

### Error Handling

- Write failures throw exceptions
- Commit with unknown transaction ID throws an error
- Invalid data is detected during read operations

### Validation

A store directory can be validated offline with `validateTransactionLogStore(path, options?)`: it
checks every log file's header (token, version) and entry framing using the same scan as open-time
crash recovery, plus file-name/sequence continuity and the `txn.state` side file. A torn tail,
sequence gap, or implausible `txn.state` position is a warning by default (a torn tail is
recoverable — open-time recovery truncates it losslessly) and an error with `{ strict: true }`,
which `backups.verify()` uses for backup snapshots since an intact snapshot can have none of them.
The CLI exposes the same check as `verify-logs [name]`.

## Reading The Transaction Log

Log entries are not in timestamp order. A transaction claims its timestamp from the process-wide
monotonic clock when it is constructed but is appended when it commits, so under concurrency a later
entry can carry a smaller timestamp; an entry that adopted an origin timestamp with
`txn.setTimestamp()` carries that origin's clock instead. Timestamps are not unique: the monotonic
clock never issues the same value twice within a process, but a restart after the wall clock moved
backwards can reissue one unless the floor below is seeded, and `txn.setTimestamp()` can assign any
value — including one already in the log — to as many transactions as the caller likes.
Deduplicating on the timestamp alone is therefore never safe; a consumer that needs identity has to
supply it (Harper pairs the timestamp with the originating node).

When reading the transaction log file, each transaction entry header must be read and indexed. The
index records only the entries whose timestamp is greater than every earlier one in the file — a
running maxima — and a query seeks to the lower bound of that index, which is guaranteed to sit at
or before every entry in the requested range. Reading forward from there and filtering is what makes
range queries correct on an unordered file.

## The Timestamp Floor At Open

A transaction's timestamp is the key of the batch it is written under, so it has to stay unique
within the log it is written to. The process clock (`db.getMonotonicTimestamp()`) guarantees that
only within one process: a new process reads the wall clock again, so a backward step between runs
can reissue a key that is already durable in the log.

Opening with the `timestampFloorLog` option names the log whose keys this process originates. Every
segment of that store is then walked once, after open-time recovery has decided which bytes are
still durable, and the process clock is raised above the largest key found — before the database
handle is returned, so no transaction can be constructed below it. Keys are not ordered within or
across segments, and a segment header records the store's latest timestamp only as of that segment's
creation, so there is no shortcut: every segment is read.

Retention can purge every segment of the named log. The walk then finds no keys and leaves the clock
alone, so a backward step after restart can reissue a key that was only in purged segments. With
age-based retention alone that needs a backward step at least as large as the retention period; a
`purgeLogs({ before })` cutoff closer to now shrinks it to the time since that cutoff. A caller that
needs the guarantee past retention persists its own floor — the largest key it has issued, or any
bound it has advertised — and restores it with `raiseTimestampFloor()` before the process starts a
transaction. That call only raises the in-memory clock; persisting the value is the caller's job.

Name only a log this process originates. A log a replication receiver writes under an adopted origin
timestamp is keyed by another node's clock, and seeding from it would ratchet this process's clock
to the fastest of those nodes at each restart. Native code cannot tell the two kinds of log apart,
which is why the caller names it and why an unset option leaves the clock alone.

The walk is the cost of the guarantee, and it is paid on the calling thread before `open()` returns.
It reads entry headers through a shared 64 KiB window and seeks past payloads, so it scales with the
number of entries in the named log rather than its size. Measured on Linux with a warm page cache,
against the same database opened without the option:

| Named log                         | Added open time (median) |
| --------------------------------- | ------------------------ |
| 25,000 entries, 99 MB, 7 segments | ~31 ms                   |
| 250,000 entries, 19 MB            | ~273 ms                  |

Roughly a millisecond per thousand entries. There is a second term on Windows only. A segment there
is pre-extended to `transactionLogMaxSize` when it is mapped and keeps that physical size for life —
rotation does not truncate it — so a segment's bytes past its last entry are zero padding, and the
walk has to read that padding to prove nothing durable hides in it (see fail closed, below). So on
Windows the walk also scales with `segments x transactionLogMaxSize`. Measured on Linux against
deliberately Windows-shaped segments, 80 MiB of padding across 5 segments added ~148 ms to the open
with a warm page cache; a cold cache or slower storage is proportionally worse, and this has not
been measured on Windows itself. Size the budget below with that in mind before enabling the option
on a Windows deployment with a long retention window.

Retention bounds a log's age, not its entry count, so the walk is bounded directly instead:
`ROCKSDB_JS_TIMESTAMP_FLOOR_SCAN_MS` (default `2000`) caps it, newest segment first, and a walk that
runs out of budget rejects an open that names the log. The rejection reports the segments and bytes
the walk covered, so the budget can be sized from what the store actually costs. The deadline is
checked before each physical read; sequential headers share a 64 KiB window, so the small amount of
already-buffered header parsing can finish after the deadline but one large segment cannot run
unbounded. The value is honored literally between `0` (scan nothing, and reject) and one day, and
there is no unbounded setting — the failure it bounds is an `open()` that does not return, so a
deployment that would rather wait raises the number. Above a day it is clamped, because the deadline
is a monotonic clock time point and a larger value overflows its resolution and wraps into the past.
A database opened without `timestampFloorLog` pays none of it. The walk runs while database opens
and closes are serialized process-wide, so increasing its budget can delay unrelated opens and
closes too — and the budget is **per database path**, not per process, so a process that opens
twenty opted-in databases can spend twenty times the number set here, serialized.

The seed is fail closed when `timestampFloorLog` is set, and it asks a stronger question of each
segment than recovery does. Recovery decides where it is safe to truncate; this has to establish
that it observed every durable key, so the walk may stop short of a segment's extent only on a proof
that no complete frame can remain: the framed entries reach the extent, or everything past them is
zero, or fewer than 13 bytes remain (too few to open an entry header). Anything else — a framing
break, a declared length that overruns, bytes that are neither framed nor padding — rejects the
open, as does a segment that cannot be opened or scanned, an exhausted budget, or a key more than
ten years ahead of the wall clock. Entries past a break can still be durable and `query()` resyncs
to them, which is exactly why this walk cannot treat them as absent.

The first open that names `timestampFloorLog` must be the writable primary. A read-only or secondary
handle cannot establish a cross-process snapshot: a primary could durably append a larger key as the
handle scans. Once this process has seeded that same log through a writable primary, read-only and
secondary descriptors reuse the established seed without rescanning. A handle that cannot meet this
rule must omit the option.

The writable recovery scan is separately bounded by `ROCKSDB_JS_TRANSACTION_LOG_RECOVERY_SCAN_MS`
(default `2000`). At a zero end-of-entries marker it proves every remaining byte is zero before a
POSIX opener durably truncates copied Windows padding; on timeout, non-zero data, or a failed sync
it refuses the writable open rather than allowing a later `O_APPEND` write to become invisible past
the marker.

Discovery only registers segments whose filename is one the writer could have produced —
`<sequence>.txnlog`, a positive decimal with no padding or suffix. A `.txnlog` that is not, or a
second file claiming a sequence already registered, is ignored and counted as a segment discovery
could not place, which refuses an opted-in open and names the file. This matters because the
filename _is_ the segment's identity: a `1 copy.txnlog` next to `1.txnlog` used to take its place in
the registry, so the real segment was never read and the floor was raised without its keys. **An
ordinary open is affected too** — such a file used to be exposed as a real segment and could be
recovered or appended relative to; it is now ignored, so a directory holding manually renamed or
copied segments starts from the canonical sequence state instead. Rename only after establishing
which file is canonical. Note that a canonical name is a syntax check, not provenance: a valid
`9.txnlog` copied in from another node passes it, so directory integrity and naming the log this
process originates stay the caller's responsibility.

A scan that succeeds after using most of its budget warns, so the growth that would otherwise turn
into a refusal on some later restart is visible before it does.

A `timestampFloorLog` naming a log the database does not have warns — including on a database with
no logs at all, which is where a misspelled name is most likely: a newly named locally originated
log has no existing keys to seed. Callers that need restart-safe uniqueness must provision and name
their local log consistently before its first write; a missing name can otherwise be a configuration
mistake that leaves no key to scan.

After that warning, the first use can create a genuinely fresh or empty named directory. It cannot
adopt a nonempty directory that reappears before that first use: its keys were not covered by the
missing-log seed, and a transaction's timestamp already exists before `txn.useLog()` could inspect
it. That use — and a read-only or secondary re-open that discovers the directory — refuses. Close
every handle for the path and reopen with `timestampFloorLog` so the restored log is scanned before
use.

A floor raised more than a second above the wall clock also warns. Only a backward clock step puts
durable keys ahead of now, and from that point the process issues timestamps off the floor rather
than tracking wall time — and each restart re-seeds from the keys it just wrote — so it stays ahead
until the clock catches up.

The seed belongs to the physical database path, not to one handle. The first open of a path resolves
it; a later open of the same path — including a read-only or secondary open, which gets its own
descriptor — finds it already resolved and does not walk the log again, which also means it never
scans a store the first handle may be appending to. An open that names a _different_ log than the
one already resolved for the path, or names one when the path was opened without it, is rejected
rather than appearing to work.

### Sequential Read

1. Parse file header to get version
2. While there is bytes to read
   1. Parse first transaction entry header to identify the entry data length
   2. Read the entry data
   3. Next transaction entry header immediately follow the current entry data

```
read file header
for each transaction entry in log file:
  read transaction entry header
  read transaction entry data
```

### Range Read

1. Parse file header to get version
2. Build index
   1. While there is bytes to read
      1. Parse first transaction entry header to identify the entry data length
      2. Next transaction entry header immediately follow the current entry data
3. Query index with start and end timestamp range
4. Extract entry data from transaction log file

```
read file header

init index
for each transaction entry in log file:
  add transaction entry header to index
search index for matching entries based on timestamp
for each log entry
  extract log entry data
```

## Max Age and Automatic Rotation

In addition to max file size, if a log file hasn't been written to in more than a certain amount of
time, it will rotate to the next sequence log file. This max age is a percentage of the retention
period.

The default retention period is 3 days and the default max age is 75% of the retention period for a
threshold period of 18 hours. If a log file hasn't been written to in the past 18 hours, it will
start a new file.

## Performance Considerations

- **Max File Size**: 16MB soft limit
- **Batching**: Use transactions to batch multiple actions into fewer disk writes using `writev()`
- **Zero-Copy**: The format supports memory-mapped I/O for efficient reading

## Limitations

- Maximum single transaction size: ~4GB (uint32 limit)
- Maximum transaction size: Limited by available memory during buffering
- Maximum log file size: Configurable, default 16MB

## Version History

- **Version 1.0**: Initial format specification
  - File log format
  - Big-endian encoding
  - Transaction buffering
