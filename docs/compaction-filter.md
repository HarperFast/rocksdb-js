# Compaction filter

The `compactionFilter` open option lets RocksDB remove dead records while it compacts a column
family, so the application does not have to scan for them and delete them one by one.

rocksdb-js does not know which records are dead. Another native addon in the same process (the
_provider_) supplies a C function that says when a value may be removed, and rocksdb-js calls it for
each value a compaction rewrites. The provider owns the value format and the rules; rocksdb-js owns
the clock, the comparison against it, and what happens after a removal.

It is off unless the option is set.

```typescript
import { RocksDatabase } from '@harperfast/rocksdb-js';
import { recordFilter } from 'my-provider-addon';

const db = RocksDatabase.open('/path/to/db', {
	name: 'sessions',
	encoding: false,
	compactionFilter: { native: recordFilter },
});
```

### Options

- `native?: object` The provider's record filter: the JavaScript value its addon returns for a
  `rocksdb_js_record_filter_v1` (see [The provider interface](#the-provider-interface)). Without it
  nothing is removed.
- `readBlobValues?: boolean` (default `false`) Values at or above the `minBlobSize` open option are
  stored in blob files, as are large values written by releases before that option. The provider is
  not asked about those unless this is set, so they are kept while they stay in blob files (a
  compaction that moves a value back into an SST file makes it an ordinary value). With it set,
  every blob-stored value in a compaction is read and passed to the provider.

Unknown option names throw, since a misspelled option would otherwise silently remove nothing. A
`native` value that is not a record filter throws a `TypeError` (see
[What rocksdb-js checks](#what-rocksdb-js-checks)).

## The provider interface

The interface is one C header,
[`include/rocksdb_js_record_filter.h`](../include/rocksdb_js_record_filter.h), which ships in the
npm package. Neither addon links the other: the provider fills in a struct and hands its address to
JavaScript, and the application passes that value to `open()`.

```c
typedef struct rocksdb_js_record_filter_v1 {
  uint32_t abi_version;  /* = ROCKSDB_JS_RECORD_FILTER_ABI_VERSION (1) */
  uint32_t reserved;     /* = 0 */
  void* ctx;             /* the provider's rules */
  double (*removable_after)(void* ctx, const uint8_t* key, size_t key_len,
                            const uint8_t* value, size_t value_len);
} rocksdb_js_record_filter_v1;
```

`removable_after` returns the time after which the value may be removed, in milliseconds since the
Unix epoch. rocksdb-js removes the value only when that time is finite and earlier than the
compaction's cutoff (see [Snapshots and transactions](#snapshots-and-transactions)). Return
`INFINITY` to keep a value; `NaN` and `-INFINITY` keep it too. For a record with an expiry, the
answer is the expiry plus any grace period; for a deletion record, its time plus the retention.

- `key` is the stored key and `value` the stored value, exactly as written. Both are valid only
  during the call. When a length is `0` its pointer must not be read.
- `ctx` is passed back unchanged.
- The function is not given the current time or the cutoff, and does not need a clock.

The provider returns the struct to JavaScript as a Node-API external whose data is the struct's
address, tagged so that rocksdb-js can tell it from any other external:

```c
static const napi_type_tag RECORD_FILTER_TAG = {
  ROCKSDB_JS_RECORD_FILTER_TAG_LOWER, ROCKSDB_JS_RECORD_FILTER_TAG_UPPER
};

napi_value filter;
napi_create_external(env, &my_filter, NULL, NULL, &filter);
napi_type_tag_object(env, filter, &RECORD_FILTER_TAG);
```

The header has no `extern "C"` block: from C++, wrap the include in `extern "C" { }`. A provider
that keeps its own copy of the header must keep the declarations identical.

### What rocksdb-js checks

`open()` throws a `TypeError` unless `native` is an external carrying the tag above, and the struct
it points to has `abi_version` equal to `1`, `reserved` equal to `0`, and a `removable_after` that
is not null. Nothing else about the struct can be checked: a tagged external with a bad address, or
a `removable_after` that breaks the rules below, is undefined behavior in the process.

rocksdb-js identifies a filter by the address of its struct. Two opens that pass externals for the
same struct pass the same filter.

### What the provider must guarantee

`removable_after` runs on RocksDB's compaction threads, on several of them at once, and outside any
JavaScript environment.

- It is thread-safe and has no side effects a caller could depend on. It can be called any number of
  times for one value.
- It does not call Node-API, V8 or any JavaScript, does not block, and does not throw or unwind into
  its caller.
- Its answer for a value depends only on the bytes it is given and on the rules `ctx` points to. A
  provider that reads a clock and answers "already removable" for a record that is not yet due
  removes records that an open snapshot can still see.
- The struct's fields, the `ctx` pointer among them, never change once the filter has been passed to
  `open()`. The struct and the memory `ctx` points to stay valid for the life of the process. Do not
  free them from a finalizer, an environment cleanup hook or a static destructor, and do not keep
  them per environment: a compaction can still be running after the worker thread that passed the
  filter has exited. A provider with several independent rule sets, for example one per store,
  creates one struct per set and keeps each one for the life of the process. Each set's values can
  change as the next rule describes.
- The rule values `ctx` points to may change at any time, for example a retention period, or whether
  expiry applies at all. The provider reads and writes them with atomics: `removable_after` runs
  while another thread writes them, and it may not take a lock or block.
  - A change applies only to calls that read the rules after it. A compaction does not go back to
    the values it has already asked about, so it can decide some values under the old rules and
    others under the new ones.
  - A call can read the rules while a change is being written. If a rule set is several values
    written one at a time, a call can combine values from before and after the change and remove a
    record that neither set removes. Take expiry off with no grace period, changed to expiry on with
    a week's grace: a call that loads the old grace period and then the new flag answers as if
    expiry were on with no grace. No order of writes prevents this, because a call can be paused
    between two reads for any length of time. Publish each change as one atomic value instead: pack
    the values into one atomic word, or swap an atomic pointer, which each call loads once, to a
    rule set that is complete before the swap, never modified afterwards, and valid for the life of
    the process. Store and load that pointer with release and acquire ordering or stronger, so that
    a call that sees the new pointer also sees the set's values.
  - rocksdb-js does not fence a change. A compaction that was told a value is removable can still
    install that removal after the rules have changed to keep the value. A provider that cannot
    accept that window changes rules only in the direction that removes more, each change still
    published as one value, so that whatever the old rules allowed, the new ones allow too.
  - A change that makes a value's time earlier has the same effect as the clock read above: a record
    that the old rules kept when a snapshot was taken can be removed while that snapshot is open. A
    provider keeps the snapshot bound across such a change by storing in the new rule set a time no
    earlier than the moment the set is published, and never returning a time before it.
- A record it removes owns nothing elsewhere. The filter removes one key from one column family. It
  does not know about secondary-index entries in another column family, files outside the database,
  or a deletion that peers still have to receive. Return `INFINITY` for a record whose removal the
  application has to follow up.

rocksdb-js keeps the module that contains `removable_after` loaded for the life of the process. Node
unloads an addon when the last environment that loaded it exits, which would otherwise happen when a
worker thread is the only one to load the provider. `ctx` is opaque to rocksdb-js, so memory it
points to in another module is the provider's to keep alive.

### What rocksdb-js guarantees

- `removable_after` is called only for plain values written with `put`. Merge operands and
  wide-column entities are kept without asking, as are blob-stored values unless `readBlobValues` is
  set.
- A value is removed only when the time `removable_after` returned for it is finite and earlier than
  the cutoff.
- The cutoff never passes the time the oldest open snapshot was taken. It is fixed when a
  compaction, or each part of one that RocksDB splits across threads, starts, so one `compact()`
  call can apply more than one cutoff.
- That protects a snapshot only while the provider's rules stay the same. Lowering a value's time
  through a rule change can remove a record that an open snapshot, taken before the change, can
  still see. Raising it does not stop a compaction that was already told the value is removable, so
  a snapshot taken after that change can lose the record too.
- After a compaction that removed a record, the removed record's
  [verification table](../README.md#verification-table) slot is invalidated.
- `removable_after` is not called for a read-only or secondary open, for a column family with no
  filter, or when the snapshot time cannot be read. A read-only or secondary open still validates
  the option before ignoring it.

## Opening

RocksDB cannot add a compaction filter to a column family that is already open, and the first open
of a database in a process opens all of its column families. So:

- The open that first opens a database must pass `compactionFilter` for any of its column families
  to use one. An empty object (`compactionFilter: {}`) is enough: it makes the database capable and
  sets no filter for that column family. An application that opens several column families should
  pass the option on every open.
- A later open that asks for a filter on a database opened without one throws
  `ERR_COMPACTION_FILTER_UNAVAILABLE`.
- The filter is not stored in the database. Pass it on every open; a compaction that runs before a
  column family's filter is set removes nothing.
- A filter stays in effect for a column family until the database is closed by every handle. An open
  that omits the option inherits it. While any handle has the column family open, an open that
  passes a different filter (another struct) or a different `readBlobValues` throws
  `ERR_COMPACTION_FILTER_CONFLICT`, including `{}` against a column family that has a filter. An
  option with no `native` (`{}`, or none yet) is not a conflict: a later open can turn removal on.
  Once no handle has it open, the next open that passes the option replaces it. A compaction, or a
  part of one, that has already started keeps the filter it started with and can still remove
  records under it after the replacement.
- A column family opened with `db.use(name)` does not inherit the parent's filter. Pass it in the
  `use()` options. Those options apply only when `use()` creates the view: a second `use()` of the
  same name returns the view that is already open and ignores them, so use `RocksDatabase.open()` to
  set a filter on a column family a view already has open.
- Read-only and secondary opens never compact and ignore the option.

On a database opened with the option, a manual `compact()` can no longer move a file to the next
level without rewriting it, on any column family. Automatic compactions are picked and scheduled as
before (RocksDB's 30-day periodic compaction, which it would otherwise turn on for a database with a
filter, stays off), but on a column family with a filter they apply it to the records they rewrite.
A database opened without the option behaves exactly as before.

## When records are removed

Records are removed only when the file that holds them is compacted. On a column family with a
filter, `db.compact()` also rewrites the bottommost level, so it asks the provider about all data in
the range. Automatic compactions ask about whatever files they pick. A cold file that is never
compacted keeps its records, so an application that needs a bound on how long a dead record stays
should call `db.compact()` on a schedule. The compaction that `compactOnClose` runs does not rewrite
the bottommost level.

Removal turns the record into a RocksDB delete at the same sequence number. An older version of the
key in a lower level therefore stays hidden, and optimistic transactions see no new write to
conflict with.

## Snapshots and transactions

RocksDB does not protect snapshots from compaction filters, and it does not tell a filter which
snapshots can see a record. The filter bounds its clock instead. When a compaction starts, and again
for each part of it that RocksDB runs on its own thread, it computes

```
cutoff = min(current time, time the oldest open snapshot was taken)
```

and removes a record only when the provider's `removable_after` time for it is earlier than
`cutoff`. The bullets below take a record with an expiry as the example: "expired" means its
`removable_after` time has passed. They assume the provider's rules do not change:
[What rocksdb-js guarantees](#what-rocksdb-js-guarantees) says what a rule change can remove under a
snapshot.

- A record is removed only if it had already expired when the oldest open snapshot was taken. One
  that was still live at that time is not removed while the snapshot is open, however long that is.
- "Taken" is the moment RocksDB registers the snapshot. A snapshot that is being created while a
  compaction starts is not yet visible to it, and that compaction uses the current time; anything it
  removes had expired before the snapshot existed.
- A record that had already expired before the snapshot was taken can be removed while it is open. A
  read through the snapshot then returns nothing where it used to return the expired record. An
  iterator that was opened before the compaction, which includes one a transaction reuses for a
  repeated range, can still return it.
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
replayed from either goes through the normal write path and meets the same filter at a later
compaction.

A removed record's [verification table](../README.md#verification-table) slot is invalidated once
the compaction's output is visible: the whole table is swept, as `clear()` and `drop()` do, after
any compaction that removed a record. Between the two, `verifyVersion()` can still confirm the
removed record's version, as it did just before the removal. The sweep empties the table for every
database in the process, so a workload that removes records in most compactions gets less from it.
If rocksdb-js cannot record which compaction removed a record, which takes a failed memory
allocation, it sweeps after every later compaction of that database until the database is closed.

## Counting removals

With `enableStats`, RocksDB's `rocksdb.compaction.key.drop.user` ticker counts the records the
filter removed.
