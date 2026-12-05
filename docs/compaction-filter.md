# Compaction filter

The `compactionFilter` open option lets RocksDB remove two kinds of dead records while it compacts a
column family: records whose expiry has passed, and deletion records ("tombstones" written by the
application as ordinary values) older than a retention time. The application no longer has to scan
for them and delete them one by one.

It is off unless the option is set, and it decides from a fixed value header. A value that does not
carry that header, or that the header does not mark as expired or deleted, is always kept.

```typescript
import { RocksDatabase } from '@harperfast/rocksdb-js';

const db = RocksDatabase.open('/path/to/db', {
	name: 'sessions',
	encoding: false,
	compactionFilter: {
		expiration: { graceMs: 60_000 },
		tombstone: { retentionMs: 3 * 24 * 60 * 60 * 1000 },
	},
});
```

## The value header

The filter reads the first bytes of each value. All fields are big-endian.

| Bytes | Field       | Meaning                                                                                   |
| ----- | ----------- | ----------------------------------------------------------------------------------------- |
| 0–7   | version     | float64, milliseconds since the Unix epoch. Must be finite and greater than zero.         |
| 8     | tag         | Must be `0x0E`. Any other value means "no header" and the value is kept.                  |
| 9–11  | flags       | 24 flag bits. The filter reads the two below; the rest belong to the application.         |
| 12–19 | `expiresAt` | float64, milliseconds since the Unix epoch. Present only when the expiration flag is set. |

| Flag                               | Value     | Meaning                                              |
| ---------------------------------- | --------- | ---------------------------------------------------- |
| `constants.RECORD_EXPIRATION_FLAG` | `0x10`    | An `expiresAt` field follows the flags at offset 12. |
| `constants.RECORD_TOMBSTONE_FLAG`  | `0x80000` | The value records a deletion.                        |

A deletion record has a body after its header, and its last byte is `0xC0` (a MessagePack `nil`). A
value with the tombstone flag that ends in any other byte is kept.

This is the header the [verification table](../README.md#verification-table) already reads (version
at offset 0, tag and flags at offset 8), and the one Harper writes for its primary records. The
encoded key and anything after the header are never read.

The application must write these values with a plain `put`. Merge operands and wide-column entities
are always kept.

## Rules

A value is removed only when one of these holds. `cutoff` is described under
[Snapshots](#snapshots-and-transactions); with no snapshot open it is the current time.

| Value                                       | Rule         | Removed when                                                                               |
| ------------------------------------------- | ------------ | ------------------------------------------------------------------------------------------ |
| Tombstone flag set                          | `tombstone`  | the rule is configured, no `excludeFlags` bit is set, and `version + retentionMs < cutoff` |
| Expiration flag set, tombstone flag not set | `expiration` | the rule is configured, no `excludeFlags` bit is set, and `expiresAt + graceMs < cutoff`   |

A value with the tombstone flag is judged by the tombstone rule only, even when it also carries an
expiry, so an expiry can never end a deletion record's retention early.

Everything else is kept: a value shorter than its header, a tag other than `0x0E`, a non-finite or
negative time, a version of zero, a value with neither flag.

### What the caller must guarantee

The filter removes one key from one column family and nothing else. It does not know about entries
the record owns elsewhere, so do not let a rule match a record whose removal the application has to
follow up: one with secondary-index entries in another column family, files outside the database,
or a deletion that peers still have to receive. Leave the rule off for that column family, or mark
those records with a flag listed in `excludeFlags`.

### Options

- `expiration?: { graceMs?: number; excludeFlags?: number }` Remove expired records. `graceMs`
  (default `0`) keeps a record that long after `expiresAt`.
- `tombstone?: { retentionMs: number; excludeFlags?: number }` Remove deletion records once their
  version is older than `retentionMs`.
- `excludeFlags` (default `0`) is a mask of header flag bits. A value with any of them set is never
  removed by that rule. Use it for records the application has to clean up itself, for example ones
  that own entries in another column family or files outside the database. It can only keep more.
- `readBlobValues?: boolean` (default `false`) Values of 2 KB and more are stored in blob files, and
  the filter does not read those unless this is set, so such values are kept. With it set, every
  blob-stored value in a compaction is read to check its header.

Durations must be finite and not negative. Unknown option names throw, since a misspelled rule would
otherwise silently remove nothing.

## Opening

RocksDB cannot add a compaction filter to a column family that is already open, and the first open
of a database in a process opens all of its column families. So:

- The open that first opens a database must pass `compactionFilter` for any of its column families
  to use one. An empty object (`compactionFilter: {}`) is enough: it makes the database capable and
  sets no rules for that column family. An application that opens several column families should
  pass the option on every open.
- A later open that asks for a filter on a database opened without one throws
  `ERR_COMPACTION_FILTER_UNAVAILABLE`.
- The rules are not stored in the database. Pass them on every open; a compaction that runs before
  a column family's rules are set removes nothing.
- Rules stay in effect for a column family until the database is closed by every handle. An open
  that omits the option inherits them. While any handle has the column family open, an open that
  passes different rules throws `ERR_COMPACTION_FILTER_CONFLICT`, including `{}` against a column
  family that has rules. Rules that remove nothing (`{}`, or none yet) are not a conflict: a later
  open can turn removal on. Once no handle has it open, the next open that passes rules replaces
  them.
  A compaction that is already running keeps the rules it started with and can still remove records
  under them after the replacement.
- A column family opened with `db.use(name)` does not inherit the parent's rules. Pass them in the
  `use()` options. Those options apply only when `use()` creates the view: a second `use()` of the
  same name returns the view that is already open and ignores them, so use `RocksDatabase.open()`
  to set rules on a column family a view already has open.
- Read-only and secondary opens never compact and ignore the option.

On a database opened with the option, a manual `compact()` can no longer move a file to the next
level without rewriting it, on any column family. Automatic compactions are picked and scheduled as
before (RocksDB's 30-day periodic compaction, which it would otherwise turn on for a database with
a filter, stays off), but on a column family with rules they apply the filter to the records they
rewrite. A database opened without the option behaves exactly as before.

## When records are removed

Records are removed only when the file that holds them is compacted. On a column family with rules,
`db.compact()` also rewrites the bottommost level, so it applies the rules to all data in the range.
Automatic compactions apply them to whatever files they pick. A cold file that is never compacted
keeps its records, so an application that needs a bound on how long a dead record stays should call
`db.compact()` on a schedule.

Removal turns the record into a RocksDB delete at the same sequence number. An older version of the
key in a lower level therefore stays hidden, and optimistic transactions see no new write to
conflict with.

## Snapshots and transactions

RocksDB does not protect snapshots from compaction filters, and it does not tell a filter which
snapshots can see a record. The filter bounds its clock instead. When a compaction starts it
computes

```
cutoff = min(current time, time the oldest open snapshot was taken)
```

and uses `cutoff` in place of "now" for every record in that compaction.

- A record is removed only if it had already expired (or, for a tombstone, passed retention) when
  the oldest open snapshot was taken. One that was still live at that time is not removed while the
  snapshot is open, however long that is.
- "Taken" is the moment RocksDB registers the snapshot. A snapshot that is being created while a
  compaction starts is not yet visible to it, and that compaction uses the current time; anything it
  removes had expired before the snapshot existed.
- A record that had already expired before the snapshot was taken can be removed while it is open.
  A read through the snapshot then returns nothing where it used to return the expired record.
- A transaction takes its snapshot at its first read, not when it is created.
- A long-lived snapshot holds the cutoff back and delays removal.
- If the snapshot time cannot be read, the compaction runs without filtering.
- Snapshot times have one-second resolution and are rounded down, which only delays removal.
- The clock is the host's wall clock, and the guarantee assumes it does not go backward. After a
  backward step, a snapshot taken while an older one is open, or while a compaction is running,
  records a time earlier than the cutoff, and a record that expired in between can be removed under
  it.

Reads and iterators that do not use a snapshot hold the files they started with and are not
affected. The transaction log and the write-ahead log are never rewritten by compaction; a record
replayed from either goes through the normal write path and meets the same rules at a later
compaction.

A removed record's [verification table](../README.md#verification-table) slot is invalidated once
the compaction's output is visible: the whole table is swept, as `clear()` and `drop()` do, after
any compaction that removed a record. Between the two, `verifyVersion()` can still confirm the
removed record's version, as it did just before the removal. The sweep empties the table for every
database in the process, so a workload that removes records in most compactions gets less from it.

## Counting removals

With `enableStats`, RocksDB's `rocksdb.compaction.key.drop.user` ticker counts the records the
filter removed.
