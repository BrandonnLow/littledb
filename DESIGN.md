# Design Notes

A living document. Each entry records a decision, the alternatives considered,
and the reasoning.

## Goals

- **Correctness over speed.** No data loss on crash. Reads return what was written.

## Non-goals

- SQL support
- Networked clients (single-process only, until Phase 4)
- Production-grade performance
- Cross-platform file system quirks (Linux only)

## Decision log

## Phase 1 — Append-only KV store, write-ahead log, crash recovery

### Language: Why Go

It's garbage collected, so I could spend my effort on the database logic instead of memory management.

Goroutines and channels made the background work — compaction, replication — easy to express.

The standard library had everything I needed, so the whole project has zero external dependencies. The one I'd call out most is go test -race: it's one flag, it runs on the whole suite, and it caught real ordering bugs for me.

### Architecture: Bitcask-style

The Phase 1 storage engine is Bitcask-style: one append-only log file,
an in-memory `map[string]int64` mapping each key to the offset of its
latest record, and reads that do a hashmap lookup followed by a single
disk seek.

**Alternatives considered.** B-tree (Bolt/SQLite/Postgres style) would
have been a single monolithic structure with no clean layering and no
incremental milestones. LSM-from-scratch (memtable + SSTables + compaction
on day 1) was the right destination but too much surface area at once.

**Why Bitcask first.** It's the smallest persistent KV design that
handles crash recovery correctly. The three components — record format,
WAL, top-level DB — split cleanly into testable packages and survive
into Phase 2: when we add SSTables, the WAL stays where it is and
becomes the durability layer in front of a memtable.

**Trade-offs accepted.** All keys must fit in RAM. The log grows forever
(no compaction until Phase 2). Reads pay one disk seek where a fully
RAM-resident KV would be all-memory.

### Record format and crash recovery contract

Each record on disk: `CRC32(4) | Op(1) | KeyLen(4) | ValueLen(4) | Key | Value`.
13-byte header, little-endian, CRC-32C (Castagnoli polynomial). The CRC
covers everything after itself.

**Why CRC-32C.** Hardware-accelerated on modern x86 via the SSE 4.2
CRC32 instruction. Same choice as RocksDB, ext4, btrfs, iSCSI. Not
cryptographic — it detects accidental corruption (bit flips, torn
writes), not adversarial tampering. Right tool for crash recovery.

**Why length-prefixed.** Variable-length keys and values without a
delimiter ambiguity. Reader knows exactly how many bytes to consume.

**The recovery contract is the three Decode error cases.** `io.EOF`
means clean end. `io.ErrUnexpectedEOF` means a record's body was cut
off mid-write (the file ended before the declared lengths could be
read). `ErrCorrupt` means a full record's bytes are present but the
CRC does not match. The WAL treats the latter two identically:
truncate the file to the last good offset and fsync. After Open
returns, the log contains only validated records.

A fourth error case, `ErrInvalidOp`, is reserved for situations where
the CRC matched but the op byte is unknown. This is not a torn-write
signal — it's either a bug in the encoder or real on-disk corruption,
so recovery refuses to start rather than silently dropping data.

### fsync on every write (default)

`Put` and `Delete` issue `fsync(2)` before returning. This is the
durability contract: when the call returns nil, the record is on disk.

**Measured cost on dev hardware (Ryzen 9 8940HX, WSL2 ext4 on .vhdx):**

- With fsync: ~200 writes/sec (~5ms per fsync)
- Without fsync: ~222,000 writes/sec (~4µs CPU + page cache)
- Ratio: ~1,100x

The gap is real and is the entire reason group commit, batched writes,
and async durability exist as concepts. We expose this via
`Options.SyncOnWrite` so the cost can be measured rather than guessed.

Default is true. The unsafe mode is for benchmarks only in Phase 1; in
Phase 3 we'll revisit with group commit.

### Directory fsync on file creation

On Linux, fsyncing a newly-created file does not make the directory
entry pointing to it durable. A crash right after `creat()` can leave
the file's contents on disk but no dirent, effectively losing the file.
`wal.Open` calls `syncDir(dir)` exactly once, when it just created the
log file, to close this window.

### Concurrency: single `sync.RWMutex` at the DB level

`Put` and `Delete` take the write lock. `Get` takes the read lock only
long enough to look up the offset in the index, then releases it before
reading from disk. The WAL has its own internal `sync.Mutex` for the
underlying file. Reads do not block writes after the index lookup.

Verified race-free under `go test -race` with concurrent readers and
writer (`TestConcurrentReadersAndWriter`).

This is the simplest correct model. Sharding the lock or using
sync.Map would be a Phase 2+ optimization once we've measured contention.

### Delete is idempotent and skips writing for missing keys

Deleting a missing key returns nil and writes no tombstone. The
alternative (always write a tombstone) wastes a record and an fsync on
a no-op. Replay still works correctly: there's nothing to undo.

This matches LevelDB/RocksDB semantics. The cost is that callers can't
distinguish "key didn't exist" from "key existed and was deleted" at
the API level. We accept that trade-off — it's the same one every real
KV store accepts.

## Phase 2 — SSTables, compaction, bloom filters

### Architecture transition: Bitcask → LSM tree

The Phase 1 `map[string]int64` index is gone. Writes now go through the
WAL (durability) and into an in-memory **memtable** (sorted, supports
ordered iteration). When the memtable crosses a size threshold it's
**frozen** and written out as an immutable, sorted **SSTable** file.
Reads walk a layered stack: active memtable → frozen memtable (if a
flush is in progress) → SSTables newest-first. The first hit wins,
which is how "latest write wins" semantics fall out of the design.

**Why the change.** Bitcask requires all keys to fit in RAM and never
reclaims overwritten/deleted values. The LSM tree fixes both: only the
memtable (a bounded slice of recent writes) lives in RAM, and
compaction periodically merges SSTables to drop superseded keys.

**The public API didn't change.** `Open / Put / Get / Delete / Close`
have the same shape. The internal redesign was invisible to callers,
which is partly why Phase 1's clean package boundaries paid off.

### Record format reused at every layer

The same `record` package from Phase 1 encodes records in the WAL, in
SSTable data blocks, **and** in SSTable index entries. CRC checksumming
comes free everywhere, the codec is small and unit-tested in isolation,
and any future format change is a single concentrated decision.

The one cost is conceptual: index entries store `key = blockFirstKey`,
`value = [blockOffset:8][blockSize:8]` — a 16-byte structured value
inside the generic record. This convention is private to the sstable
package; no other code sees it.

### Memtable: skiplist with tombstone encoding

The memtable is a skiplist (randomized levels, no rebalancing, simpler
than a balanced tree) wrapped with an `RWMutex` and a size accountant.
Tombstones are encoded as a 1-byte `Op` prefix on every stored value —
`0x01` = live, `0x02` = tombstone. The skiplist itself is a dumb sorted
map; the memtable layer owns the deleted-vs-live concept.

**Get returns three states** — `(value, OpPut, true)`, `(nil, OpDelete,
true)`, or `(nil, _, false)` — so callers (the DB) can distinguish
"deleted here, don't fall through" from "not in this memtable, check
older layers."

**Freeze flips an immutable flag.** Subsequent writes return `ErrFrozen`;
reads keep working. This is what makes the active-vs-frozen handoff
during flush atomic from the API's perspective.

### SSTable layout: data blocks + sparse index + bloom + footer

```
DATA   (sorted records, grouped into ~4 KB blocks)
INDEX  (one record per block: firstKey, blockOffset, blockSize)
BLOOM  (serialized bloom filter bytes)
FOOTER (40 bytes: indexOffset, indexSize, bloomOffset, bloomSize, magic)
```

The reader reads the 40-byte footer first, verifies magic
(`0x21424445_4C4C494C` = `"LILLEDB!"` little-endian), loads the index
and bloom into memory, and serves Gets as: bloom check → binary-search
index → read one block → linear scan. Constant-ish per Get regardless
of file size.

**Why 4 KB blocks.** Matches the OS page size, so each block read
populates one page-cache page cleanly. Bigger blocks waste reads;
smaller blocks bloat the index.

**Records never split across blocks.** A record larger than `blockSize`
produces its own oversized single-record block. Trade-off accepted:
slightly variable block sizes, but no record-spanning logic in the
reader.

**Atomic creation via `.tmp` + rename + dir fsync.** Readers never
observe a partial SSTable. Unlike the WAL — where a torn tail is
*expected* and silently truncated on recovery — corrupt or truncated
SSTables surface errors loudly. By construction, they shouldn't exist.

### Bloom filters: FNV-1a + Kirsch-Mitzenmacher

10 bits per key, target ~1% false-positive rate. Hash with FNV-1a
(deterministic, no seed, hardware-friendly), split the 64-bit output
into two 32-bit halves, and derive `k = 7` hash positions as
`h1 + i × h2 (mod m)`. Measured FPR on dev hardware: 0.78% — well
inside theoretical.

**Why determinism matters.** The filter is serialized into the SSTable
footer and reloaded on Open. Same keys must produce identical bytes
across runs, which means no random seeding.

**The integration into Get is one line.** Before any block read, ask
the bloom whether the key could be present. On a miss-heavy workload
this is roughly a 100× speedup; on a hit-heavy one it's effectively
free.

### Memtable flush: synchronous, WAL truncate-by-delete

When the memtable crosses `MemtableSizeMax` (default 4 MB), the writer
that triggered the threshold does the flush before returning:
freeze the memtable, write it as an SSTable, then **close the WAL,
delete the file, reopen empty**.

**Why delete-and-reopen instead of rotating to a numbered WAL.** We
hold the DB write lock for the entire flush, so no Append can race
with the close/delete/reopen sequence. The new memtable is empty;
there are no records dependent on a WAL we just removed.

**Cost accepted.** Put latency spikes during a flush. Phase 6 (or
Phase 3 if it becomes urgent for transactions) will move the flush to
a background goroutine and use proper WAL rotation with numbered
files.

### Compaction: size-tiered, background, max-input-ID output

A background goroutine watches a `compactCh`. When the SSTable count
reaches `CompactionTrigger` (default 4), it picks the oldest N
SSTables, merges them with a k-way heap (newest source wins on
duplicate keys), and writes a single output SSTable. Because we always
compact the oldest tail, no older SSTable exists for tombstones to
mask — they're dropped during the merge.

**Lock discipline.** A separate `compactMu` serializes the work; the
slow merge runs without the DB lock so reads continue normally. Install
is short and atomic: re-acquire `db.mu`, verify the tail IDs match what
we captured (defensive), swap the slice, release.

**Compacted readers are not explicitly closed.** Their files are
unlinked, but the FDs stay alive while any in-flight Get holds them.
GC finalizers on `*os.File` close them once no references remain.
Production systems would refcount; this is a Phase 2 simplification.

### Compaction ID/recency bug and its fix

**Originally:** the merged output got a fresh ID via `db.nextID++`,
which is always higher than any input. In memory, the merged file
correctly went to the oldest slice position. On disk, its filename had
the highest ID. On reopen, `discoverSSTables` sorts filenames by ID
ascending and treats the largest as newest — so the merged file
**floated to the newest position**, shadowing the genuinely-newer
SSTable that was flushed after compaction.

**Repro** (trigger=4): flush `k=v1`, three filler flushes, flush
`k=v2` (five SSTables). Compact the oldest four. In-process
`Get(k) = v2` (correct: in-memory slice still has v2 first). Close and
reopen. `Get(k) = v1` (wrong: merged file with v1 now has the highest
ID, so it's "newest" on reopen). A second compaction folds v2 into the
merge and destroys it permanently.

**Fix.** The merged file inherits `max(inputIDs)`, not a fresh ID, and
`nextID` is not bumped. `sstable.Writer`'s atomic rename replaces the
file that owns that ID; on Linux, any reader still holding that old
inode keeps a valid FD (the inode is detached, not deleted). The
delete loop skips the reused ID to avoid wiping out the merged output.

**Lesson.** Two ordering systems — in-memory slice position, on-disk
filename — that *imply* each other but aren't *enforced* to agree. The
fix makes them agree by construction. The regression test in
`TestCompactionPreservesNewerSSTableAfterReopen` is the permanent
guard. Caught by external review, not by my own testing — a reminder
that property tests on a single live process can miss bugs that only
manifest across a restart.

### DisableBackgroundCompaction (test-only option)

The compaction tests need to reproduce specific SSTable layouts
deterministically. The background goroutine racing manual
`CompactForTesting` calls makes that unreliable. `Options.
DisableBackgroundCompaction = true` skips the goroutine; production
code should never set it.

## Phase 3A — MVCC, transactions, snapshot isolation

Phase 3 transformed the engine from single-value-per-key to multi-version
concurrency control. Reads slice the database at a logical timestamp; writes
append new versions rather than overwriting; transactions buffer locally and
commit atomically with first-committer-wins conflict detection.

### Record format change

Header grew from 13 to 21 bytes to hold a `Timestamp uint64`:

```
CRC32(4) | Op(1) | Timestamp(8) | KeyLen(4) | ValueLen(4) | Key | Value
```

Field-offset constants exposed in `record` package (`OffsetCRC`, `OffsetOp`,
`OffsetTimestamp`, `OffsetKeyLen`, `OffsetValueLen`) so the WAL doesn't peek
at byte ranges directly; a `HeaderLengths(hdr)` helper returns key/value
lengths. CRC covers everything after itself — a flipped bit anywhere in
op/timestamp/lengths/payload surfaces as `ErrCorrupt`.

A third op was added: `OpCommit = 3` (atomicity marker for multi-write txns;
no key/value, just a timestamp).

Format is **not backward-compatible** with Phase 2's 13-byte header. Clean
cut accepted; a production system would version the on-disk format.

### MVCC key encoding (`internal/mvcckey`)

User keys are paired with descending-timestamp suffixes:

```
Encode(userKey, ts) = userKey || bigEndian(^ts)
```

Sort order: userKey ascending, then timestamp **descending** within userKey.
The bitwise NOT and big-endian together give descending byte-wise sort for
descending numeric timestamps.

What this buys: all versions of any userKey K cluster together with the
newest first. A read "as of snapshot T" seeks `Encode(K, T)`; SeekGE lands
on the first encoded key ≥ that target — which by descending-ts order is
the newest version with `ts ≤ T`.

### Snapshot semantics

**A snapshot S sees the newest version of each userKey with `ts ≤ S`.**

- `nextTimestamp` is the next-to-assign value; one greater than the last assigned.
- "Right now" as a snapshot = `nextTimestamp - 1` (the last-committed value).
- A brand-new DB has `nextTimestamp = 1`, so snapshot `0` represents "before
  any writes." `GetAsOf(k, 0)` always returns not-found.
- Defensive guard at the use site: if `nextTimestamp == 0`, `readSnap` stays 0.
  Protects against any future bug that might wrap the counter to 0.

### Memtable (rewritten)

Skiplist now stores **encoded keys**, not raw user keys. API:

```go
Put(userKey, value, ts) error
Delete(userKey, ts) error
GetAsOf(userKey, snapshot) → (value, op, found)
NewestVersionTS(userKey) → (ts, found)   // for conflict detection
Iterate(fn(userKey, value, op, ts))      // for flush
```

Multiple versions of one userKey coexist as separate skiplist nodes.
`GetAsOf` is one `SeekGE(Encode(userKey, snapshot))` plus a userKey-match
check on the landed node. `NewestVersionTS` seeks to
`Encode(userKey, ^uint64(0))` — the smallest possible encoded key for that
userKey — which lands on its newest version.

The skiplist itself gained `SeekGE(target) *Node` and `Node.Next()`.

### SSTable (rewritten)

`Writer.Add(op, userKey, value, ts)`; internally encodes for the data block;
tracks `maxTimestamp` seen. Reader gains `GetAsOf` and `NewestVersionTS`
mirroring the memtable shape.

**Critical invariant: the bloom filter hashes `userKey`, not the encoded
key.** Otherwise a lookup at any timestamp other than an exact previous
write would falsely report "absent" because every version would have its
own bloom entry. `TestBloomMatchesAnyTimestamp` is the regression guard.

**Block search uses a two-block scan.** Binary search finds the largest
block whose `firstKey ≤ target`. The answer is either in that block, or —
if target sorts past every key in it — at the start of the next block. The
Reader scans up to two consecutive blocks per lookup.

**Footer grew 40 → 48 bytes.** New `MaxTimestamp uint64` slot between
bloom-size and magic. Used by the DB to derive its initial counter value
on Open.

### DB timestamp counter

`nextTimestamp uint64` on the DB struct, protected by `db.mu`. Bumped on
every Put/Delete inside the write lock, **before** the WAL append.

Why this ordering matters: any reader that captures counter value `T` under
the read lock has, by virtue of the same lock acquisition, also seen every
write with `ts < T` applied to the memtable. The counter and storage state
are in lockstep from a reader's perspective.

On `Open`, the counter is restored from
`max(WAL max-ts, SSTable footer MaxTimestamp) + 1`. Monotonic across restarts.

### Transactions (`internal/db/txn.go`)

```go
type Txn struct { /* ... */ }
db.Begin() *Txn
tx.Get(key) ([]byte, error)
tx.Put(key, value) error
tx.Delete(key) error
tx.Commit() error    // may return ErrConflict
tx.Rollback() error
```

**Concurrency contract**: one goroutine per Txn (undefined behavior
otherwise). Different goroutines holding different Txns are safe.

- **Begin** captures `readSnap = nextTimestamp - 1` under the read lock,
  allocates a local write buffer, registers in the active-txn set. No WAL
  or memtable activity.
- **Get** checks the local buffer first (read-your-own-writes), then falls
  through to `db.GetAsOf(key, readSnap)`.
- **Put/Delete** stash into the local map with a defensive byte-copy of
  the user's value.
- **Commit** runs the conflict check, allocates one `commitTS`, writes all
  data records + one `OpCommit` marker to the WAL, applies to the memtable.
- **Rollback** clears the buffer, marks finished, unregisters.

Single-statement `db.Put` / `db.Delete` route through `Begin → Put/Delete →
Commit`. Same atomicity guarantee, two fsyncs per write (data + commit
marker) instead of one. Acceptable trade for the unified code path;
optimizable later with batched fsync.

### Atomicity via OpCommit

The atomicity problem: a multi-write transaction can't be atomic via a
single record, and a sequence of fsynced records leaves a crash window
where some records are durable and others aren't.

Solution: a sentinel `OpCommit` record at the same timestamp as the txn's
data records. The WAL recovery loop buffers data records by timestamp; an
`OpCommit` drains the buffer to the memtable; if the scan reaches EOF with
un-drained buffered records, they're an uncommitted partial txn —
discarded.

Three crash windows, all recoverable:

1. **Crash mid-data-records**: a torn record stops `WAL.Scan`, no `OpCommit`
   ever seen for that ts, buffer discarded.
2. **Crash between last data record and commit marker**: scan reaches EOF
   cleanly with un-drained records, discard.
3. **Crash after commit marker**: full sequence on disk, replay normally.

The recovery loop enforces that all records inside one txn share one
timestamp; a mismatch is treated as corruption.

### Memtable failure at commit time

After the `OpCommit` is durable, the txn is committed *from disk's
perspective*. If `memtable.Put` or `memtable.Delete` fails in the apply
loop, in-memory state and durable state diverge — the next reader sees an
inconsistent view.

The only documented memtable failure is `ErrFrozen`, which is structurally
impossible while we hold `db.mu` (freezing happens inside `flushLocked`,
same lock). If it ever does fire, we **panic**: a process restart re-reads
the durable log and reconstructs the correct state. Continuing in-memory
would be strictly worse.

### Active-txn registry and watermark

`activeTxns map[*Txn]struct{}` on the DB, protected by its own `sync.Mutex`
named `activeTxnsMu`. `Begin` inserts; `Commit` (via deferred call) and
`Rollback` remove.

**Lock ordering invariant**: `activeTxnsMu` is a leaf mutex. No code path
holds it while waiting for `db.mu`. The watermark computation respects
this by sampling in two phases:

1. `db.mu.RLock` → sample `nextTimestamp` → release.
2. `activeTxnsMu.Lock` → iterate the registry → release.

Combined into `min(oldestActiveReadSnap, nextTimestamp - 1)`.

The two-phase sampling is benign:

- A txn that **finished** between the phases is gone from our iteration,
  but its reads have already returned to the caller before `unregisterTxn`
  ran — they can't be invalidated by any subsequent GC, so excluding its
  `readSnap` is safe.
- A txn that **began** between the phases has `readSnap ≥ nextTimestamp`
  we sampled in phase 1, so it can't pull our watermark below a still-safe
  value.

### First-committer-wins conflict detection

`ErrConflict` is returned by `Commit` when a concurrent committer wrote
one of our keys between our Begin and our Commit.

The check, for each key in the write set: "has anyone committed a write
to K with `commitTS > our readSnap`?" Implementation walks active memtable
→ frozen memtable → SSTables, asking each `NewestVersionTS(userKey)`.
Short-circuits on the first match.

**Placement matters**: the check must be inside the write lock and
**before** allocating `commitTS`. Outside this critical section, a
competing committer could slip in between the check and the allocation.
Inside, allocation immediately follows the check; the WAL writes follow
that; all atomic relative to other committers.

A conflicted txn writes no records to the WAL — recovery never sees
abandoned writes.

### Version GC during compaction

The watermark drives version garbage collection. A version `V@T` for
userKey K is observable only by snapshots in `[T, T_next)`, where `T_next`
is the timestamp of K's next-newer version (or +∞ for K's latest). For V
to be reachable by some active or future snapshot, `T_next` must exceed
the watermark.

Per userKey, walking newest-first (encoded-key-ascending):

- **Newest version**: always emitted, *unless* it's a tombstone with
  `ts ≤ watermark` AND we're at the bottom of the LSM. In that case the
  entire userKey vanishes (no observable snapshot would distinguish
  "deleted" from "never existed").
- **Older version**: emitted only if `prevTS > watermark` AND bottom of
  LSM. Otherwise dropped.

The cascade for the dropped-head-tombstone case is automatic: setting
`prevTS = ts ≤ watermark` makes the older-version branch drop every
remaining version in the same userKey group.

### The bottomOfLSM invariant

Both GC paths are conditional on `bottomOfLSM`. Dropping a record
mid-layer could expose stale data: a tombstone might be masking even-older
versions in lower SSTables; an older version might be shadowing
even-older-still versions.

**Derived from data, not structure**, at the call site:

```go
bottomOfLSM := slices.Min(inputIDs) == slices.Min(db.sstableIDs)
```

"Our inputs include the oldest SSTable in the LSM." Today's size-tiered
strategy always merges the tail, so this evaluates to `true`; the explicit
derivation keeps the answer correct for any future strategy that compacts
a middle range.

**Latent bug caught late in Phase 3**: the original code guarded only the
head-tombstone-drop with `bottomOfLSM`, not the older-version-drop. The
bug never manifested because the call site hardcoded `true`, but a
mid-layer strategy would have silently dropped versions and exposed stale
data. Now both paths are guarded, the flag is derived from inputs, and
two direct tests against `compactSSTables` exercise the mid-layer path.

### What is deliberately not in Phase 3

- **Phantom prevention** — SI does not prevent phantoms. A txn reading
  "all keys with prefix foo" can be undermined by a concurrent insert.
- **Write skew prevention** — SI permits write skew. Would require
  Serializable Snapshot Isolation (SSI) with read-tracking.
- **Batched WAL fsync** — each WAL append fsyncs individually. A 3-write
  txn = 4 fsyncs (3 data + 1 commit marker).
- **Range scans / iterators** — point lookups only. Range scans + MVCC
  snapshot filtering are Phase 4 work.
- **Active-txn registry growth bound** — abandoned txns (Begin without
  Commit/Rollback) leak slots and depress the watermark indefinitely.
  Documented contract; not enforced.

### Package layout (as of end of Phase 3)

```
internal/
  bloom/      Bloom filter (unchanged from Phase 2)
  mvcckey/    Encode/Decode for userKey+timestamp (new in Phase 3)
  skiplist/   Skiplist with SeekGE and Node.Next (extended)
  memtable/   MVCC-aware memtable (rewritten)
  sstable/    MVCC-aware SSTable with MaxTimestamp footer (rewritten)
  record/     Record format with Timestamp + OpCommit (extended)
  wal/        WAL using record.HeaderLengths (minor)
  db/         DB engine, Txn, conflict detection, compaction+GC (extended)
  repl/       Interactive REPL (unchanged)
```

## Phase 3B — Range scans / iterators

Point lookups (`Get`/`GetAsOf`) became ordered range scans. Motivated two
ways: Phase 4's snapshot install streams a key range to replicas, and range
iteration was a genuine gap in the user-facing API.

### API

```go
db.Scan(start, end []byte, snapshot uint64) (*Iterator, error)
db.ScanNow(start, end []byte) (*Iterator, error)   // snapshot = nextTimestamp-1
it.Next() bool        // advance; false at end-of-range or on error
it.Key() / it.Value() // current live pair; valid until the next Next()
it.Err() / it.Close()
```

Pull-based (not callback) so Phase 4 can pull a batch, ship it, pull more.
Forward-only; bounds are half-open `[start, end)` on user keys; nil start =
from the first key, nil end = through the last. `Txn.Scan` and reverse
iteration are deliberately deferred.

### Architecture: per-layer cursors → merge → per-userKey collapse

Each layer exposes a cursor yielding records in encoded-key order (userKey
ascending, timestamp descending). A k-way min-heap merges them by encoded
key, breaking ties by layer recency and dropping any record whose encoded
key duplicates the one just emitted (newer layer wins — same rule as
compaction, kept as cheap insurance against future cross-layer overlap).

On top of the merged stream, a per-userKey collapse walks each userKey's
versions newest-first, takes the first with `ts ≤ snapshot` as the visible
version, emits it if a put, and skips the whole userKey if it's a tombstone
or has no visible version. This is `compactSSTables`'s structure minus GC,
plus a snapshot filter.

The memtable layers are materialized: `Memtable.RangeSnapshot` copies the
requested key range into a slice under a brief `RLock`, so a long scan never
holds the memtable lock and never races the skiplist (which is not
safe for concurrent read-during-write). The memtable is size-bounded, so the
copy is bounded. SSTable layers stay lazy: `sstable.Reader.NewIterator`
binary-searches to the start block and reads blocks on demand, stopping at
the end bound.

### Snapshot consistency

`Scan` captures the active memtable, frozen memtable, and SSTable set under
`db.mu.RLock`, then iterates lock-free. The snapshot bounds visibility within
those layers — a write committed after `Scan` returns lands at a higher
timestamp and is filtered out — so the iterator sees a stable, point-in-time
view. A flush or compaction between capture and iteration is harmless: the
memtable snapshot is already copied, and swapped-out readers stay live
through the iterator's reference.

### Reader lifetime

`Iterator.Close()` releases the per-layer cursor buffers but does NOT close
the underlying SSTable readers — they are shared with the live DB and with
other scans. A reader that compaction swaps out of `db.sstables` mid-scan
stays readable through the iterator's reference (Linux keeps the inode behind
the open FD; nothing explicitly closes a swapped-out reader). The accepted
cost: a long scan during heavy compaction pins old SSTable FDs open until GC
finalizers reap them — the same finalizer simplification noted in Phase 2,
stretched to scan timescales. Proper refcounting is deferred to Phase 4,
where snapshot install provides a concrete consumer to design it against.

## Phase 4 — Replication and simulated Raft

### In-process multi-node, fixed leader, quorum commit

A single-node DB replicated across N nodes: one fixed leader streams every
committed txn to followers and returns to the client once a quorum has it.
No election, no failover yet. "RPC" is a channel send; the Raft
invariants are transport-independent, so the in-process transport is a real
implementation, not a mock.

#### The commit seam

The single-node commit pipeline had no place to interpose replication —
Txn.Commit did conflict-check, commitTS allocation, WAL append, and memtable
apply as one closed sequence under db.mu. Raft needs replication to happen
*between* WAL durability and memtable visibility: an entry must be on a
majority before the leader makes it readable. We cut that seam with an
optional `Replicator` hook, invoked in Commit after the WAL appends and before
the memtable apply, receiving the txn's encoded records (data + OpCommit) and
the commitTS. A standalone DB leaves the hook nil; the commit path is byte-for
-byte unchanged. The hook runs while db.mu is held, so commits replicate one
at a time — not maximally concurrent, but unambiguously correct.

#### Leader and follower

The leader allocates commitTS and does conflict detection as before — both
remain leader-only. Its Replicator ships the entry to all followers and
returns once a majority (itself plus floor(N/2) follower acks) has applied it.
Followers apply via `ApplyReplicated`, which validates the entry, appends the
leader's exact bytes to the local WAL, applies them to the memtable at the
leader's timestamps, and advances nextTimestamp to track — no conflict check,
no timestamp allocation. Because followers append the leader's exact bytes,
their WALs are byte-for-byte identical to the leader's (until a flush truncates
them independently).

#### Ordering and acks

Commits serialize under the leader's db.mu, so at most one replication is in
flight; the leader matches acks by commitTS and discards late acks from a
prior commit. The channel transport gives per-node FIFO delivery, so followers
apply entries in commit order. The leader counts its own copy toward the
majority and needs floor(N/2) follower acks; a follower applies before it
acks, so on the client's return the leader plus a majority hold the write.

### Deferred apply via commit index

Earlier implementation conflated three Raft steps: appending to the log, knowing
an entry is committed, and applying it to the state machine. Pull them apart.

- **db primitives.** `PrepareCommit` (conflict-check + allocate commitTS + build
  entry, no side effects), `AppendToLog` (durable WAL append, no memtable),
  `ApplyEntry` (memtable apply at embedded timestamps, no WAL). `Txn.Commit`
  delegates the whole commit to an installed override on a replicated leader,
  else runs the single-node path. The `Replicator` hook is retired.
- **Per-node Raft state.** In-memory `log` (1-based index), `commitIndex`,
  `lastApplied`, and an apply loop applying `lastApplied+1..commitIndex`.
- **Follower path.** `MsgReplicate` → `AppendToLog` + log-append + ack (no
  apply). `MsgCommit` → advance `commitIndex` (bounded by `lastIndex`) → apply
  loop applies. Followers never apply uncommitted entries.
- **Leader commit.** Under `commitMu` (serialized end-to-end so conflict
  detection always sees the prior commit applied): `PrepareCommit` →
  `AppendToLog` + log-append → broadcast `MsgReplicate` → wait quorum of
  append-acks → advance `commitIndex` → apply locally → broadcast `MsgCommit` →
  wait own `lastApplied` ≥ entry index → return.
- **Locking.** `raftMu` (log/indices) and the store's `db.mu` are never held
  simultaneously; applies run outside `raftMu`. `commitMu` is the outermost
  leader lock.
- **Guarantee on return.** A quorum has the entry logged and the leader has
  applied it; minority followers apply slightly later (on their `MsgCommit`).
- **Since delivered.** What this section left as "next" now exists and is
  documented below: real leader election, per-follower `nextIndex`/`matchIndex`
  with prevLog checks and conflict-hint backup, durable hard state and a durable
  Raft log with commit-bounded recovery, leader-and-follower log compaction, and
  InstallSnapshot for far-behind followers. The one item still open is
  linearizable reads (read-index / leader lease); Phase 5 stands up a checker
  that makes that gap visible and measurable.

### Leader election

A fixed leader was a scaffold. Real Raft elects one: each node runs a randomized
election timer in `[ElectionMin, ElectionMax]`; a follower that hears no leader
before it fires increments its term, becomes a candidate, votes for itself, and
solicits votes. A candidate that collects a majority becomes leader and
immediately heartbeats so no peer times out into a competing election; any node
that sees a higher term on any message steps down. Node 0 still bootstraps as
leader at term 1 so a fresh cluster is immediately writable without an election
round.

**A timeout that arrives late is ignored.** A node's timer can go off at the very
moment it votes for a candidate or hears from the leader. The election then has to
wait for a lock, and by the time it gets it the node has already reset its timer.
Starting an election at that point would knock out the leader the node just voted
for, so `maybeStartElection` first checks for a reset and does nothing if it finds
one.

**Heartbeat must sit well under the election floor.** The config comment pins the
rule — a few heartbeats per election window (e.g. 50ms heartbeat vs. a 250ms
floor) — or a healthy leader whose heartbeat is merely late gets voted out. Test
configs that tighten the timers keep the same ratio; the linearizability soaks
(Phase 5) deliberately relax them, because under `-race` contention a
scheduling-delayed heartbeat must not trip an election or the cluster thrashes
leaders and never converges.

**The up-to-date restriction (§5.4.1).** A vote is granted only to a candidate
whose log is at least as up-to-date as the voter's: a higher last-log term wins,
otherwise an equal last term with an index at least as high. This is what keeps a
committed entry in every future leader's log, so a leader never has to erase a
committed entry to reconcile — the property the follower's conflict-truncation
relies on.

### Durable hard state (currentTerm, votedFor)

The election-safety proof assumes a node never forgets, across a crash, the term
it is in or the vote it cast in that term — otherwise a restarted node could vote
twice in one term and split-brain two leaders. So `(currentTerm, votedFor)` is
persisted to a 16-byte `raft/state` file, crash-atomically (temp → fsync →
rename → fsync-dir), the same pattern the WAL's applied-base uses: the visible
file is always a complete prior or new value, so no CRC or version field is
needed.

**The ordering is the invariant: durable before externalized.** A vote is written
before the grant is sent; a candidate's self-vote (and term bump) is written
before it solicits others — exactly as a log entry is made durable before it can
be committed. On a persist failure the in-memory mutation is *rolled back* (vote
declined, or candidacy abandoned and every field restored) so the in-memory term
can never run ahead of disk. Step-down is the one asymmetric case: it persists
the adopted term but proceeds even on failure, because a lost step-down only
under-approximates (the in-memory term may exceed the durable one) and never
externalizes anything but an idempotent ack; a subsequent vote re-persists the
full state and *is* gated on success. The persister is an interface seam
(`hardStatePersister`) so tests inject failures and exercise these rollback and
degrade-safe paths.

### Durable Raft log and commit-bounded recovery

The in-memory Raft log is mirrored to a `raft/raft.log` file so a restarted node
reconstructs exactly what it had logged. The file is a self-describing header
(magic, `baseIndex`, `baseTerm`) followed by append-only-with-truncation frames
`{term, len, bytes}`; the magic lets a pre-snapshot or foreign file be rejected
loudly rather than misparsed, and the base header carries the compaction point
(below). A torn trailing frame — a crash mid-append — is truncated on load, the
same "expected torn tail" contract the data WAL has.

**The file and the in-memory log are mutated together under `raftMu`, and the
file fsyncs eagerly.** Both decisions cost throughput and buy a simple, provable
invariant. Mutating together means the file can never lead memory: an earlier
design appended the file outside the lock and then re-checked and appended
memory, and a step-down in that gap left the file one suffix ahead — truncation
keyed on the in-memory length could never reach it, so a retry re-appended and
the file grew a duplicated tail (`..4,5,4,5`). Fsyncing eagerly means an entry is
durable before the commit index can advance over it and apply it; lifting the
fsync off the lock would need a separately tracked durable index so the leader
never counts an unsynced entry toward commit — deferred.

**Recovery is commit-bounded by the applied watermark.** The data WAL holds only
*applied* (committed) entries — `ApplyEntry` is the single path from the Raft log
to the data WAL — so on restart the store's recovered applied index is exactly
how far the state machine got. The node seeds both `commitIndex` and
`lastApplied` from it: committed entries are not re-applied, and any uncommitted
tail in `raft.log` waits to be committed (or truncated by a future leader) rather
than being applied on sight. A guard refuses to start if the recovered applied
index is *below* the log's compaction base — that would mean the compacted prefix
outran durable applied state, i.e. corruption.

### Per-follower replication and the commit rule

The leader keeps a `nextIndex` and `matchIndex` per follower. `AppendEntries`
carries `(prevLogIndex, prevLogTerm)`; a follower that can't match them rejects
with a `ConflictHint` telling the leader where to retry from. If the follower's
log is too short, that is its first missing entry, so the leader jumps back in
one round. If its entry at `prevLogIndex` is wrong, it is that entry, so the
leader steps back one at a time until they agree. On success the follower reports the
`MatchIndex` it now holds, which only ever moves forward, so a stale or
out-of-order success can't regress it. The leader records that reported number,
not the last index it sent, because a late reply may be answering an earlier,
shorter message.
Replies from another term or of another type are ignored.
Replication is stop-and-wait per follower
(one `AppendEntries` in flight, bounded by a response timeout so a lost reply is
retried on the next heartbeat rather than stalling the follower forever);
pipelining is a deferred optimization.
A node's main loop never waits for a reply to be picked up: if an older reply
from that follower is still unread, the new one replaces it. Otherwise a node
that just stepped down, with nobody reading replies, would freeze.

**The commit rule is §5.4.2, and it is subtle.** The leader advances `commitIndex`
to the highest index a majority holds — but only if the entry at that index is
from the leader's *current* term. An entry from an earlier term is never
committed by replica count alone; it commits indirectly the moment a current-term
entry above it commits (committing index N commits everything ≤ N). Skipping this
is the classic Raft bug where a replicated-but-not-yet-committed prior-term entry
gets overwritten after a leader change. A consequence surfaced in Phase 5: with
no new writes after a chaotic run, a freshly elected leader can sit on an
uncommitted prior-term tail indefinitely, so the soak forces a definite
convergence point by committing one fresh current-term write before quiescing.

### Restart: reconstruction and re-election

A node distinguishes a fresh start from a restart by whether *either* durable raft
file exists (a node can persist a vote before ever logging an entry, so keying on
`raft.log` alone would wrongly bootstrap a node that holds a durable vote). A
restart never bootstraps: it comes up a follower and re-elects. Its resumed term
is `max(state.currentTerm, log.lastTerm())` — the log term can exceed the saved
term in the degraded window where a higher term was adopted and its entries
logged but the hard-state fsync was lost, and a node holding a term-T entry has
demonstrably been in term ≥ T. The saved vote is kept only when the saved term
wins or ties; if the log term strictly wins, the node is moving to a higher term
than the vote belongs to, so the vote resets. Absent state reads as `(0, noVote)`,
making this same rule the legacy fallback.

### Log compaction and InstallSnapshot

An unbounded Raft log is a leak. Once the in-memory suffix crosses
`SnapshotThreshold`, a node compacts it up to `lastApplied`: the in-memory log and
the durable `raft.log` are rewritten together (the file atomically, tmp → rename
→ fsync-dir), discarding the applied prefix, which is already durable in the data
WAL. Both the leader (on the replication path) and followers (on the apply loop)
self-compact their own applied prefix. Compaction is deliberately *not* bounded by
the slowest follower's `matchIndex`: a follower that falls below the new base is
caught up with a snapshot instead of `AppendEntries`.

**InstallSnapshot ships logical state, not log bytes.** When a follower's
`nextIndex` falls into the leader's compacted prefix — the leader no longer holds
the entries to continue from — the leader streams a consistent, pinned scan of the
live key/value set (as of a committed index), and the follower *wipes* its store
and rebuilds from that set. It must wipe, not merge: deletes are absent from a
live-set stream, so an in-place merge would leave stale live versions of keys
deleted before the snapshot. The install is crash-atomic via a durable marker:
the follower stages a new store, writes the marker (the commit point), then swaps
it in and resets its Raft log to the snapshot base. `ApplyEntry` is not idempotent
on re-apply — it double-appends to the data WAL, inflating the recovered applied
index — so the marker gates trust in the live dir, and completion re-runs
idempotently from the staged dir on the next open until the marker clears; it must
run before the recovered-vs-base guard, since a legitimate mid-install crash
leaves the recovered index below the base until the swap lands. The snapshot is a
single message in this stage; chunking and an async (off the follower's
message-handling goroutine) install are deferred.

## Phase 5 — Linearizability checking

Everything above is an *argument* that the store is correct. Phase 5 is a machine
that tries to *falsify* it: concurrent clients drive a real cluster under fault
injection, every operation is recorded with its real-time window and observed
result, and a checker decides whether the whole history could have happened on a
single correct register. It is the capstone the correctness-first goal has been
building toward, and it is stood up early — before the remaining features — so it
can validate what already exists and serve as the oracle for what comes next.

### The checker (`internal/lincheck`)

The checker is the Wing & Gong linearization search with the backtracking and
memoization refinements popularized by Porcupine: walk an event list in real-time
order; at a call the register spec accepts, provisionally linearize it, lift it
out, and recurse; reaching a return whose call is not yet linearized is a dead
end, so undo the last choice and try the next. Linearizability is NP-complete in
general, so two things keep it tractable: a memoization cache keyed on the
(linearized-set, register-state) pair prunes frontiers already proven futile, and
the history is **partitioned by key** — operations on distinct keys are
independent in a KV, so each single-register sub-history is checked on its own,
keeping every search small.

**Written from scratch, zero dependencies.** Importing a checker would have been
faster to a first result, but the project's whole `go.mod` has no external
imports, and a correctness tool you don't understand is a poor foundation for a
correctness-first project. The cost is that the checker itself must be trusted, so
it carries its own proof: a battery of hand-built histories with known verdicts
(stale reads, lost writes, real-time-forced orderings, `Infinity` returns,
multi-key independence) plus two property tests over 1000 seeds — every faithfully
recorded *sequential* history must check linearizable, and corrupting a single
read in one must always be caught.

### History model and outcome mapping

An operation is recorded with a call tick and a return tick drawn from one atomic
counter shared by all clients, so the ticks impose the real-time partial order the
checker needs across clients (if A returns before B is called, A must linearize
first). The register model is `(value, present)`; a read is the only operation the
model can reject.

The delicate part is mapping a distributed outcome to the model. A committed write
gets a finite return — it *must* linearize. A write that definitely did not happen
(a first-committer-wins conflict) is dropped — an operation with no effect
constrains nothing. A write whose fate is *unknown* — a leadership change or a
client-side timeout that may have committed anyway — is recorded with an
`Infinity` return, meaning it may linearize at any point at or after its call, or
effectively not at all; it can justify a later read but never forces a violation
on its own. A read that errored is dropped as unobserved, but a not-found result
is a real observation (absent), not an error.

### The realistic client, and why not omniscient routing

`Cluster.Put/Get` route via `currentLeader()`, which inspects every node's role
directly. That is fine for in-process convenience but impossible over a wire, and
it *masks the very bug the checker exists to find*: it always locates the true
leader, so a partitioned ex-leader is never contacted. The harness therefore uses
a **realistic client** that holds a *believed* leader, sends there, and is
redirected only on `ErrNotLeader`. That is what lets a read land on a partitioned
ex-leader — still `role==Leader` at its stale term — and observe stale state. A
write to such a node blocks in `commit()` forever (it never reaches quorum and
never hears a higher term to step down), so each write attempt runs under a
deadline, exactly like an RPC timeout.

### Fault injection: partitions and crash/restart

Partitions reuse the transport-level drop (a disconnected node's messages, in and
out, vanish) — the node keeps running and keeps believing whatever it last
believed. Crash/restart is stronger: it stops a node, drops its store and durable
files, and rebuilds a fresh node over the same dir, so *all* volatile Raft state —
role, commit index, in-flight votes — is lost and reconstructed from disk. This is
what actually exercises the durable-log / hard-state / applied-watermark recovery
paths that partitions leave untouched. Node construction was extracted into
`buildNode` so creation and crash-rebuild share one faithful cold-start path, and
the live-node slice is guarded (`nodesMu`) for the swap.

**An in-process crash is fiddly precisely because there is no process boundary:**
the "crashed" node shares its address space with the client goroutines still
calling it. So the teardown steps the old node down first (releasing any client
commit parked in its wait loop, and stopping any late write from appending to the
raft log about to be closed), then closes the store and files under the same
exclusive `storeMu` the InstallSnapshot swap uses, so no in-flight read or write
races the close. Reused, this is a reminder that the store's existing swap
machinery already had the right fence.

### What it validates, and the one gap it makes visible

On a healthy cluster, hundreds of concurrent operations check linearizable — the
whole loop works. Under partitions and under crashes, every node still converges
to identical committed state, which is the write-path guarantee: no committed
write lost, none re-applied, across leader changes and cold restarts. And a
deterministic test pins the open gap exactly: a client pinned to a partitioned
ex-leader reads a stale value while the new leader holds a newer one, and the
checker flags the history non-linearizable. That is not a checker false positive —
it is the documented **non-linearizable reads** gap (`Cluster.Get` serves at the
applied index of whoever thinks it is leader). Read-index or a leader lease will
close it, and when it does, the soaks' logged verdicts become hard assertions. The
checker is now the oracle every subsequent feature is measured against.

## Phase 6 — Linearizable reads (read-index)

The gap Phase 5 made visible is now closed. A read is served through a **read-index
barrier**: the leader drives a no-op entry through the ordinary quorum-commit path,
waits until it has applied it, and only then reads local state. Committing a
current-term entry requires a majority to replicate it at this term, so a
successful barrier is itself proof that this node is still the leader as of an
index that post-dates the read's arrival — a partitioned ex-leader cannot commit
the no-op, so it blocks rather than serving stale data. After the barrier, local
state reflects every write committed before the read, and the read is
linearizable. `TestReadBarrierRefusesStaleReadOnExLeader` is the "after" to
Phase 5's `TestStaleReadIsCaught`, and both soaks now **assert** linearizability
rather than logging a verdict.

This is the simple read-index variant — one no-op per read. The heartbeat-only
optimization (confirm leadership with an empty AppendEntries round instead of a
logged entry, avoiding the log growth and the quorum write) is deferred.

### The no-op log entry

The barrier's prerequisite — a leader must commit an entry in its *own* term
before it can trust its commit index (§6.4/§5.4.2) — reuses machinery already
present. `PrepareNoop` builds a standalone `OpCommit` record with no data records;
`ApplyEntry` already treats it as a no-op that appends one `OpCommit` to the data
WAL and mutates no key. That last detail is the subtle one: because the applied
index is reconstructed on restart as `walBase + (OpCommits in the WAL)`, the no-op
*must* leave an `OpCommit` in the WAL, or a restart would miscount and re-drive a
real entry. It does, so the Raft index and the recovered applied index stay in
lockstep. The no-op is committed lazily — only when a read needs a current-term
entry the leader has not otherwise produced — so ordinary write workloads (and the
existing tests' log indices) are undisturbed.

### ErrMaybeCommitted, and the exactly-once finding

Wiring reads through the barrier made the partition soaks linearizable, but the
crash soaks still failed — and the checker's witness pinned why in seconds: a read
observed a value (`k1="c2-4"`) that the history contained no write for. The cause
was not the database but an honesty gap in how a write's outcome was reported. A
write whose leader crashed *after* appending and replicating the entry, but before
confirming it applied, had been reported as a plain `ErrNotLeader`. The client
retried on the new leader with the same transaction, and the retry **self-
conflicted** with its own committed-but-unacked entry (first-committer-wins), so
the harness recorded the write as "did not happen" — while its value sat in the
store, readable.

The fix is a distinct, honest outcome: `ErrMaybeCommitted`, returned when a write
stepped down after its entry was appended and replicated. The entry may yet be
committed by a later leader or truncated as an uncommitted tail; the caller cannot
know. A faithful history records such a write with an `Infinity` return (it may or
may not have happened, and may be linearized wherever a later read observed it),
and the test client does not try that write again, because a second try could write
it twice while the history shows it once. The same goes for a write that gets no
answer in time. With faithful recording the register is linearizable under
crashes too — because it always was; the register never lost or duplicated an
observable value, only the *client's knowledge* of its own write was uncertain.

That uncertainty is the real, remaining gap, and it is exactly what exactly-once
**client sessions** exist to close: per-client session IDs and sequence numbers,
deduplicated at apply time, so a retried committed write returns success instead of
self-conflicting, and a client always learns its write's true fate. That is the
next track; `ErrMaybeCommitted` is its foundation.

### Diagnosing violations: witness and timeline

Two aids turn a bare "not linearizable" into something legible. The checker returns
a **witness** — the offending key's operations in real-time order — which is what
pinned the exactly-once finding above. And `RenderHistoryHTML` renders any history
as a self-contained, dependency-free timeline (one row per client, bars spanning
[call, return], `Infinity` returns running to the edge), coloring by key and
outlining the witness in red, so a violation is visible at a glance.

## Phase 7 — Client sessions / exactly-once

Phase 6 left one gap open and honest: a write whose leader stepped down after
appending could return `ErrMaybeCommitted`, and a client that retried it might
self-conflict with its own committed-but-unacked entry (first-committer-wins) or,
for a non-idempotent operation, apply it twice. The register stayed linearizable,
but the *client* could not learn its write's true fate. Client sessions close that
gap: each client has a session id and stamps every command with a monotonically
increasing sequence number, and the state machine dedups by `(session, seq)`, so a
retried command applies at most once and a retry of an already-applied command
returns success.

### Carrying (session, seq) on the OpCommit marker

The dedup key rides on the transaction's `OpCommit` marker: `Key = session`,
`Value = seq`. Those fields are otherwise unused on a commit marker, and `OpCommit`
lives only in the WAL and the Raft entry — never in an SSTable — so this needs no
record-format change and touches only the prepare/apply/recovery paths (the same
"overload a record's unused fields" move the SSTable sparse index already makes). A
plain, session-less write leaves them empty and is never deduped, so the change is
fully backward-compatible.

### The table lives with the memtable, which is why there is no self-conflict

The session table (`map[session]→lastSeq`) is updated in `ApplyEntry` inside the
same `db.mu` critical section that applies the write to the memtable. That single
fact removes the self-conflict without any special casing. `PrepareCommit` runs its
dedup check and its conflict check under the *same* lock, so it sees a consistent
view:

- If the first attempt is already applied, the table has its seq, so the retry
  short-circuits to success (a nil entry, no new proposal) *before* the conflict
  check runs.
- If the first attempt is not yet applied — e.g. a just-elected leader with apply
  lag — then its write is not in the memtable either, so the conflict check cannot
  see it and cannot reject the retry; the retry is proposed and **deduped as a
  no-op at apply**.

There is no window in which the memtable reflects the first attempt but the session
table does not, so a retry never spuriously conflicts. Either path returns success,
and the command applies exactly once.

### Dedup is a no-op that still counts

A duplicate reaching `ApplyEntry` is applied as a no-op: it writes only its marker
(no data) to the WAL and touches neither the memtable nor the table. Writing the
marker keeps the one-`OpCommit`-per-Raft-entry accounting that the recovered applied
index depends on (`walBase + OpCommit count`), exactly like the read-index no-op —
so a restart still reconstructs the right index. Recovery needs no dedup logic of
its own: duplicates left only bare markers in the WAL, so replaying the data that is
actually present can never double-apply, and the table is rebuilt as the max seq per
session seen.

### Durability across a flush

A flush truncates the WAL, discarding the `OpCommit`s that carried pre-flush session
state, so the table is persisted to a `sessions` file at flush time — crash-atomic
via the same temp → fsync → rename → fsync-dir dance `applied.base` uses. On open
the file seeds the table and the post-flush WAL layers newer sequences on top, so
the full table survives a WAL-truncating flush. Durability is required, not
best-effort: a lost table would let a post-restart retry of a pre-flush write
double-apply.

### Read-modify-write needs the read-index barrier

A counter increment is a read-modify-write, and reading a stale value defeats
exactly-once as surely as double-applying does. So `commitSessioned` runs the RMW
behind a read-index barrier: the barrier confirms leadership *and* drains the apply
queue, so the transaction reads current committed state — not a freshly-elected
leader's lagging view — and `PrepareCommit`'s dedup table is current when it decides.

### Validation, and the v1 limits

`TestExactlyOnceCounterUnderCrashes` is the proof: a single client increments a
counter 25 times under crash + partition churn, retrying each increment (reusing its
seq) until a definitive success. A read-modify-write is not idempotent, so without
dedup a retried increment over-counts; the final counter landing on exactly 25, run
after run, is exactly-once demonstrated.

Deliberately deferred for v1: session ids are client-chosen and the table is never
expired (unbounded — LRU / timeout-based expiry is a later refinement), and
`InstallSnapshot` does not yet transfer the session table, so exactly-once is not
preserved across a snapshot install (the exactly-once tests keep compaction off to
avoid that path). `ErrMaybeCommitted` remains the honest signal a client without a
session still gets.

## Phase 8 — Cluster membership changes

Everything through Phase 7 assumed a fixed set of nodes chosen at construction. A
real cluster must replace failed hardware and grow or shrink without downtime,
which means changing the set of *voting* members while the cluster keeps serving.
Raft supports this, and the linearizability checker from Phase 5 is the oracle:
each stage is built, then run under the checker before the next. The phase is
deliberately incremental — quorum-from-a-config, then configuration-in-the-log,
then the remove / add / transfer operations — so the log-and-quorum machinery is
proven behavior-preserving before any operation that actually changes membership
exists.

### Single-server changes, not joint consensus

The danger in a membership change is two disjoint majorities forming under the old
and new configurations — electing two leaders, or committing two conflicting
entries. **Adding or removing one server at a time cannot create disjoint
majorities:** any majority of the old configuration and any majority of the new
one overlap in at least one server (their sizes force it), and that server's
single vote and single log prevent divergence across the switch. So the transition
needs no special protocol — the cluster runs the old config, then the new one, and
the overlap covers the change.

**Alternative considered: joint consensus** (the dissertation's `C_old,new`
intermediate configuration, where an entry needs majorities of *both* the old and
new member sets to commit). It handles arbitrary multi-server changes atomically,
but costs a two-entry transition, a configuration that is the union of two member
sets, and vote/commit rules that consult both halves. Single-server changes get
the same safety for the operations we actually need — replacing a node is a remove
then an add — with none of that machinery, and it is what the dissertation itself
recommends for most systems (§4.3).

The constraint this imposes: **only one change may be in flight at a time.** Overlap
holds only between configurations that differ by one server; stacking a second
uncommitted change breaks the argument. The implementation enforces it (the
one-change-at-a-time gate, below).

### Quorum from a per-node configuration (Stage 1)

Before membership can change, quorum must stop meaning "a majority of the fixed
node count." Stage 1 adds a per-node `config` — the set of voting member ids, self
included — and routes every quorum decision through it: `majority()` (size),
`votingPeers()` (whom to solicit for votes and count for commit), leader
initialization of `nextIndex`/`matchIndex`, and the commit-index computation. It is
bootstrapped to all nodes, so a cluster that never changes membership behaves
exactly as the old fixed peer set did — Stage 1 is entirely behavior-preserving and
the whole suite passes unchanged. A nil config falls back to the transport peer
set, keeping the bare-`Node` white-box tests working.

The distinction that carries the rest of the phase: **`peers` is the transport-level
universe** — every node id this process can reach, fixed at construction — **while
`config` is the voting subset** that membership changes rewrite. Message delivery
derives from `peers`; vote-counting and commit derive from `config`. Keeping them
separate is what later lets a *removed* node keep receiving heartbeats harmlessly
(still in `peers`, not `config`) and a being-*added* learner receive replication
before it is a voter (also in `peers`, not yet `config`).

### Configuration in the Raft log, adopted on append (Stage 2)

A configuration is replicated state, so it lives in the Raft log as its own kind of
entry. `EntryKind` (`EntryData` / `EntryConfig`) travels on the wire (`Entry`), in
memory (`RaftLog`), and on disk — the durable frame grew a kind byte
(`term(8)|kind(1)|len(4)|bytes`, magic bumped so an old file is rejected loudly
rather than misparsed). A config entry's payload is the encoded voter set
(`encodeConfig`: a count followed by sorted ids, so the bytes are deterministic
across nodes and the entry replicates byte-for-byte).

The load-bearing decision is **when a node acts on a config entry: the instant it
appends the entry, before it commits** (§4.1). The leader adopts on append inside
`proposeAndAwait`; a follower adopts on append inside `handleAppendEntries`. This is
what makes single-server changes safe without joint consensus — the proposer of
`C_new` immediately begins counting commits under `C_new`, so the change commits
under the *new* majority and there is never a window where the old majority is used
to commit the very entry that supersedes it. The counterpart is truncation:
dropping a conflicting suffix (which may hold an uncommitted config entry) must
revert the configuration. `deriveConfigLocked` recomputes it as the payload of the
highest-indexed config entry still in the log, or the base config if none survive —
the "latest config entry wins" rule, applied after any truncation.

Applying a committed config entry to the state machine is a **control no-op**
(`ApplyControlEntry`): the Raft layer already adopted it on append, so there is
nothing to do to the key/value state — but it still writes one bare `OpCommit` to
the data WAL. That detail is not optional. The applied index is reconstructed on
restart as `walBase + (OpCommits in the WAL)`, so *every* committed Raft entry —
data or config — must leave exactly one `OpCommit`, or the count drifts and a
restart mis-seeds the applied index. It is the same accounting the read-index no-op
(Phase 6) and the dedup no-op (Phase 7) already depend on.

Durability: the current configuration is `baseConfig` (persisted in `raft/config`)
plus the config entries surviving above the log's compaction base, rebuilt on
restart. `baseConfig` is the configuration as of that base, so it need only be
rewritten when the base advances. Two consequences of a config entry being
compacted away — folding it into `baseConfig`, and shipping the configuration in an
`InstallSnapshot` — are real gaps that Stage 6 closes; until then compaction stays
off on the membership tests and a fresh node uses the in-memory bootstrap default.

Stage 2 ships no operation that *creates* a config entry, so `config` stays "all
nodes" and the suite is unchanged — the log/quorum machinery is proven
behavior-preserving before Stage 3 gives it a trigger.

### Removing a server (Stage 3)

`Cluster.RemoveServer(id)` routes to the leader (retrying across leadership changes,
like `Put`), which builds `newCfg = config \ {id}` and drives an `EntryConfig`
through the ordinary `proposeAndAwait` path. Adopt-on-append shrinks the leader's
quorum the moment the entry is appended, so the removal commits under the new,
smaller majority. Removing two of five servers one at a time leaves `{0,1,2}`, and
the cluster then commits through any two of the three — a majority of the new
configuration that would *not* have been a majority of the old five, which is the
entire point of shrinking.

**One change at a time is enforced by reading the log, not by tracking a flag.**
`latestConfigEntryCommittedLocked` scans back for the newest config entry and
refuses a new change (`ErrConfigChangeInProgress`) if that entry's index exceeds
the commit index. Two removals on one leader are already serialized by `commitMu`
(each `proposeAndAwait` waits for its entry to commit before returning), so the gate
rarely fires on the happy path — its real job is *across a leadership change*, where
a new leader may inherit an uncommitted config entry from its predecessor and must
not stack a second change onto it. Keying the gate on durable log state rather than
a volatile in-memory flag is what makes it survive that handoff.

### The commit rule when the leader is not in its own configuration

Removing the leader itself is the sharp case. Once `C_new` (which excludes the
leader) commits, a leader outside its own configuration must step down (§4.2.2). But
committing `C_new` requires a majority *of `C_new`* — and the leader is not one of
them. This exposed a latent assumption in `maybeAdvanceCommitLocked`: it had always
counted the leader's own log toward the commit tally. That is correct only while the
leader is a voter. A leader driving `C_new` while excluded from it must count **only**
the members of `C_new`; counting itself would advance the commit index one
acknowledgement early, under a majority that does not exist. The fix threads
`inConfigLocked()` through the tally — self contributes its `lastIndex` iff self is a
voting member, otherwise the majority is computed purely from the followers'
`matchIndex`. The leader still *replicates* `C_new` (replication is gated on the
leader role, not on config membership); it simply no longer *counts* its own copy.

The bug never manifested before Stage 3 because every prior configuration included
the leader — the removal path is the first time a leader is ever outside its own
config. The self-removal test is the permanent guard.

Once `C_new` commits, `removeServer` calls `relinquishLeadershipLocked` — a
step-down that changes neither term nor vote (unlike `stepDownLocked`, which adopts
a higher term). The ex-leader drops the leader role and goes quiet; it will not
campaign again because a node not in its own configuration does not stand for
election (below), so it leaves the cluster cleanly while the members of `C_new`
elect a successor from among themselves.

### Disruption prevention: the minimum-election-timeout rule

A server removed from the configuration, or partitioned during the change, can time
out and campaign with an ever-rising term. The damage is not the vote it cannot win
— it is the *term*: a live leader that sees the higher term steps down, and a
disruptor that keeps incrementing forces re-election after re-election. The
dissertation's defense (§4.2.3) is that **a server disregards a `RequestVote`
received within the minimum election timeout of hearing from a current leader.**
Each node stamps `lastLeaderContact` on every `AppendEntries` / `InstallSnapshot`
accepted from a current-term leader; `handleRequestVote` **ignores** a vote request
that arrives within `ElectionMin` of that stamp — and "ignores" is exact: it neither
grants the vote *nor adopts the request's term*. Refusing the term is the part that
actually prevents disruption; refusing only the vote would still let the leader step
down.

The subtlety the dissertation flags, and we honor: **voters do not gate on "is the
candidate in my configuration."** A being-added learner (Stage 4) is legitimately not
yet in the config but must eventually be votable, and a voter cannot always
distinguish a removed disruptor from a not-yet-added learner. The minimum-timeout
rule is uniform — it shields a cluster that *has* a live leader from every vote
request whatever its source, and lets a real election proceed the moment the leader
is genuinely gone (once each survivor's `lastLeaderContact` ages past `ElectionMin`).
This does add at most one election round of latency when a candidate's timeout
barely exceeds a peer's stickiness window; the randomized `[ElectionMin, ElectionMax]`
timeout absorbs it, and the soaks (which relax the timers under `-race`) confirm
failover still lands well inside a client's write deadline.

We pair it with a companion **candidate-side** guard: a node does not start an
election when it is not in its own configuration. This is not the dissertation's
mechanism — it is an optimization available *because* our removed nodes do learn
`C_new` (they stay in `peers` and keep receiving it) — and it is what makes
self-removal clean: the stepped-down ex-leader knows it is gone and stays silent
rather than relying on the others to out-vote it. The two guards are complementary
— the candidate-side guard silences a removed node that knows its status; the
min-timeout rule covers one that does not.

The rule must be **bypassable**, because Stage 5's leadership transfer deliberately
tells one follower to campaign immediately while its peers are still hearing from
the (transferring) leader — exactly the condition the stickiness rule rejects. A
`LeaderTransfer` flag on the `RequestVote` skips the check. It ships now, always
false, so the voter-side handling is in place before Stage 5 sets it.

A note on our transport choice: a removed node stays in `peers`, so the leader keeps
heartbeating it and it does not, on its own, time out — harmless, since it applies
entries but is never counted. Not skipping non-config peers is deliberate: it keeps
replication uniform and is forward-compatible with Stage 4 learners (non-config but
replicated-to). The disruption rule is implemented for the cases this does not cover
(a removed node also partitioned, or one that never received `C_new`) and as the
foundation Stage 5 builds on.

### Validation

The removal tests pin each property directly: a five-node cluster shrunk to
`{0,1,2}` commits through `{0,1}` alone; a leader removes itself, commits `C_new`
under the new majority, steps down, and never leads again while a successor takes
over; the min-timeout rule ignores a higher-term vote request inside the window,
honors it once expired, and is bypassed by `LeaderTransfer`; and the one-change and
cannot-remove-last gates. Then the Phase 5 harness runs the randomized concurrent
workload — with reads routed through the read-index barrier — while two servers are
removed underneath it, and the checker confirms the history stays linearizable: a
configuration change is invisible to the register, so shrinking the voting set
mid-flight must admit no anomaly. Membership changes concurrent with *fault
injection* are the heavier soak deferred to Stage 6.

### Adding a server (Stage 4)

Removing a server only shrinks structures that already exist. Adding one is the
harder direction: a brand-new node must be constructed, wired into the transport,
and integrated into a running cluster whose per-peer replication state was frozen at
construction. `Cluster.AddServer(id, dir)` does it in two movements — bring the node
online, then change the configuration — and the interesting decisions are in how
those movements avoid stalling commits and avoid data races.

**A joining node starts as a non-voting learner.** The new node is built (`buildNode`)
over a fresh dir with an **empty** bootstrap configuration, so it comes up as a plain
follower that is not in *any* configuration — which means it will not campaign (the
Stage 3 candidate-side guard), and its lagging log can never be part of a majority.
It simply waits. The leader replicates its log to the learner, and the learner adopts
whatever configurations that log carries (adopt-on-append) — including, eventually,
the very entry that promotes it. It only becomes a voter when it applies a
configuration that contains its own id.

**The learner phase is why a slow join does not stall commits.** `addServer` runs in
three phases, and the middle one deliberately holds no commit lock:

1. Under `raftMu`, register the learner as a replication target (`ensurePeerLocked`)
   and record the current commit index as the catch-up goal. Kick replication.
2. **Without `commitMu`**, poll until the learner's `matchIndex` reaches that goal (or
   a timeout — `ErrCatchupTimeout` — leaves it online as a learner for a later retry).
   Ordinary client commits proceed throughout, because the learner is not yet counted.
3. Under `commitMu` and behind the one-change-at-a-time gate, propose the configuration
   that adds the learner as a voter. Because it is already caught up, the new (larger)
   majority is satisfiable immediately — promotion does not open an availability gap.
   Holding `commitMu` across the *catch-up* (phase 2) would have frozen all commits for
   the entire join; scoping it to just the proposal is what keeps the cluster live.

The alternative — promote the new server to a voter immediately and let it catch up
afterward — is simpler but wrong for a cluster near its minimum: growing `{0}` to
`{0,1}` makes the two-node majority require *both* nodes, so an uncaught-up second
node would stall every commit until it caught up. The learner phase removes that
window; the `{0}→{0,1}` test is its pin.

**Growing the peer set safely.** The per-peer replication state was, before Stage 4,
created once in `buildNode` and never touched again — so several readers touched the
maps without a lock (`run()` routes a response by `respCh[from]`; `signalReplicators`
iterates `replSignal`; each replicator reads its own `replSignal` channel). Adding a
peer at runtime turns those into data races. Two decisions resolve it: `nextIndex`
and `matchIndex` are already `raftMu`-guarded everywhere, so a new entry goes in under
`raftMu`; `respCh` and `replSignal` — read outside `raftMu` — get a dedicated
`replMu`, taken write-side only by the (rare) addition and read-side by the hot
readers. Entries are only ever added, never removed, and each channel is stable once
published, so a replicator captures its signal channel exactly once at startup and
never re-reads the map. `replMu` is a leaf lock (raftMu → replMu, never the reverse),
so it cannot deadlock. A follower does not need a joining member's replication state
until it might replicate *to* it — i.e. on becoming leader — so `becomeLeaderLocked`
reconciles peers for the whole current configuration rather than every node doing it
eagerly on adopt.

**Two smaller decisions.** The transport must know the new id before anyone sends to
it, so `spawnNode` registers it first (with the in-process `ChannelTransport`,
registration is global — one inbox — so every existing node can reach it; a network
transport would instead distribute the address, a Stage-6+/transport concern). And a
new node's id must be the next dense slot (`c.Size()`), so `nodes[i]` stays the node
with id `i` — the invariant the harness and the realistic client's rotation rely on.

### Validation

The add tests pin each property: a three-node cluster grows to `{0,1,2,3}`, the new
node holds the pre-join data, and — after the leader is partitioned — the surviving
three elect a successor, which under a four-member majority of three *requires* the
new node's vote, so a successful election proves it is a full voter; the one-node
`{0}→{0,1}` growth where the learner phase matters most; the dense-id precondition;
and the Phase 5 harness running the randomized concurrent workload while a server is
added underneath it, with the checker confirming linearizability. As with removal,
membership changes concurrent with *fault injection* are the Stage 6 soak.

### Transferring leadership (Stage 5)

`Cluster.TransferLeadership(target)` hands leadership to a chosen voting member
without waiting for a timeout-driven election — the operation behind a graceful
shutdown (move leadership off a node before taking it down) or rebalancing. It is
small because Stage 3 already built the one piece that makes it work: the
`LeaderTransfer` bypass on `RequestVote`.

The mechanism (dissertation §3.10): the leader (1) marks itself `transferring`,
which gates `proposeAndAwait` so it appends no new entries — the target must not
fall behind between the catch-up check and its election; (2) replicates its full log
to the target and waits for `matchIndex[target]` to reach `lastIndex`, so the
target's log is as up-to-date as any voter's; (3) sends the target a `MsgTimeoutNow`.
The target, on receipt, campaigns **immediately** — `handleTimeoutNow` calls the
election routine directly, bypassing its randomized timer — and stamps
`LeaderTransfer` on its `RequestVote`s so the other voters skip the
min-election-timeout rule they would otherwise apply (they *just* heard from the old
leader, so without the bypass they would refuse). The target, being fully caught up,
satisfies the §5.4.1 up-to-date check and wins at once; the old leader steps down the
moment it sees the target's higher-term vote request, which clears `transferring`.

Two properties make this safe rather than merely fast. **The up-to-date check is NOT
bypassed** — only the min-timeout rule is — so `LeaderTransfer` can hand a vote to a
current-log candidate but never to a stale one; a transfer to a lagging target simply
fails its catch-up wait (`ErrTransferTimeout`) rather than electing someone who would
lose committed entries. And **gating new proposals during the transfer** is what keeps
the target from falling behind in the window between "caught up" and "elected": a
client write that slipped in there would leave the target one entry short, and the
other voters — now holding that newer entry — would refuse it, turning a transfer into
a stall. While `transferring`, client writes get `ErrNotLeader` and redirect, retrying
until the new leader answers (a sub-second window). If the target never takes over, the
transfer aborts and the old leader resumes.

Validation: a transfer to a chosen node makes it leader in single-digit milliseconds
(versus the hundreds a timeout election would take), the old leader steps down, and
writes then flow through the new leader; a transfer to a non-voter is refused
(`ErrTransferTarget`); and a transfer to self is a no-op.

### Durability across compaction and snapshots (Stage 6)

The operations above all assume a node's *configuration* survives everything the log
does — including the two places the log throws state away. Both were real gaps once
membership shipped, because the current configuration is derived state (a base config
plus the config entries surviving in the log), and both compaction and an
`InstallSnapshot` discard log entries.

**Compaction folds a discarded config entry into the base.** When `maybeCompactLocked`
compacts the log up to the applied watermark, any config entry in the discarded prefix
would simply vanish — on restart the node would re-derive its configuration from a
stale base plus a log that no longer holds the change. So before compacting past index
`safe`, the node sets its base config to the configuration *as of* `safe` (the latest
config entry at or below it, else unchanged) and persists it to `raft/config` — the
first place that file is ever written after bootstrap. Ordering is chosen so a crash
is always consistent: the base file is written *before* the log is compacted, so a
crash in between leaves the still-full log's latest config entry to re-derive the same
configuration; either way recovery agrees, and a persist failure just aborts the
compaction with nothing lost.

**InstallSnapshot carries the configuration and the session table.** A snapshot ships
logical state as of `LastIncludedIndex` and the follower *wipes* its log and rebuilds —
so without help it would lose both its membership view (the config entries are gone
with the log) and its exactly-once dedup table (the pre-snapshot `OpCommit` markers
that carried it are gone with the WAL). Two additions close this. The **session table**
is the easy half: it lives in the DB directory (`sessions` file), so shipping it in the
message and having `BuildSnapshotDB` write it into the staged DB means it swaps in with
the store automatically — a follower rebuilt from a snapshot keeps deduplicating
retries of commands applied before it. The **configuration** is the awkward half,
because `raft/config` lives in `raftDir`, which the store swap deliberately preserves
rather than replaces. It is handled by the same crash-atomic marker the store swap
uses: the snapshot's config is staged next to the marker (written before it), and both
the in-process completion and a restart-driven completion fold it into `raft/config`
while the marker still guards the install — so a crash mid-completion re-runs the fold.
`configAsOfLocked` (the same helper compaction uses) computes what the leader ships.
The end-to-end test is pointed: a follower is partitioned, *removed* from the
configuration, and then caught up by a snapshot — and it correctly learns both the new
configuration `{0,1,2}` (which it never saw the log entry for) and the session table,
neither of which the pre-Stage-6 snapshot carried.

A latent race surfaced here too. Growing the peer set at runtime (Stage 4) made the
`respCh`/`replSignal` maps mutable, and the replication path still read `respCh[p]` on
every round; a concurrent add could rehash the map under that read. The fix is the same
capture-once discipline the signal channel already used: a replicator captures its
response channel when it starts and never re-reads the map, so the hot path touches no
shared map at all.

### Validation, and Phase 8 complete

Beyond the per-feature tests, the capstone soak runs the randomized concurrent workload
while **all three** membership operations churn underneath it *and* partitions inject
faults *and* compaction is on — so a follower that falls behind is caught up by an
`InstallSnapshot` that must carry the shrunk configuration, all at once. After healing,
every node converges to identical committed state and the recorded history checks
linearizable: a configuration change, a leadership transfer, and a snapshot install are
each invisible to the register. That is the whole point of the correctness-first
approach — every stage of Phase 8 was built against the Phase 5 checker, and the finished
phase is measured by it.

With single-server add and remove, adopt-on-append configuration in the log, disruption
prevention, the learner catch-up, leadership transfer, and configuration-and-sessions
durability across compaction and snapshots, **Phase 8 is complete**: littledb changes its
cluster membership online, without downtime and without losing linearizability.

## Phase 9 — One log: the Raft log is the write-ahead log

Through Phase 8 every committed write was made durable twice. Before an entry
could commit, each node fsynced it to `raft/raft.log`. Then, when the entry
applied, `ApplyEntry` appended the same records to the store's data WAL, with one
fsync per record (each data record, then the `OpCommit` marker). A single `Put`
cost three fsyncs per node; a three-key transaction cost five. The data WAL held
nothing the Raft log did not: by design it was the same bytes, written again. This
is the layering mistake the log-structured storage literature warns about —
stacking two logs that each make a write durable, where one authoritative log would
do. Phase 9 removes the duplicate: in a replica, the Raft log is the store's only
write-ahead log.

### Decision: a replica's store keeps no WAL (`db.Options.ExternalLog`)

The cluster opens every replica's store with `ExternalLog` set
(`replicatedStoreOptions`). In that mode:

- **`ApplyEntry` writes nothing to disk.** It applies to the memtable and the
  session table only. The entry is already durable in `raft.log`, and stays there,
  as its only durable copy, until a flush folds it into an SSTable.
- **A flush is the only point where applied state becomes durable in the store's
  own files.** It writes the SSTable, then the session table, then `applied.base`,
  which now records `(appliedIndex, appliedTS)`. `applied.base` is the commit point.
  `DurableAppliedIndex()` reports how far that reaches.
- **Recovery is "last flush plus replay".** On open, the store comes back exactly as
  of its last flush, and `RecoveredAppliedIndex()` is the index in `applied.base`.
  The node seeds `commitIndex` and `lastApplied` from it, and re-applies the
  committed entries above it from its own `raft.log` once a commit index covers
  them.
- **Applies are strictly ordered.** `ApplyEntry` and `ApplyControlEntry` accept
  only `appliedIndex+1`, so a skipped or repeated entry is an error, not silent
  divergence between the store and `lastApplied`.
- **The standalone engine keeps its WAL.** The REPL and `Txn.Commit`'s single-node
  path are unchanged. In `ExternalLog` mode that path is refused, because there is
  no WAL to make it durable; every commit goes through the replication layer.
- **A replica dir holding a non-empty data WAL is refused** (`ErrUnexpectedWAL`).
  Such a dir was written by a WAL-mode store, whose unflushed writes are in no
  replicated log. This is a clean format cut, consistent with how earlier format
  changes were handled.

What this retires: the applied-index accounting that Phases 6–8 had to keep in
lockstep, where every committed Raft entry (data, read-index no-op, deduplicated
retry, configuration change) had to leave exactly one `OpCommit` in the data WAL so
that recovery could count them (`walBase + OpCommits`). The applied index is now a
number the store tracks in memory and persists at a flush. Configuration entries no
longer consume a commit timestamp at all.

### Compaction is bounded by durability, not application

Before, `maybeCompactLocked` compacted up to `lastApplied`, because applied entries
were already in the data WAL. Without that WAL, an entry that is applied but not
flushed exists on disk only in `raft.log`. So compaction now stops at
`min(lastApplied, durableIndex)`.

Small writes rarely fill a 4 MB memtable, so the apply loop also forces the issue:
once `SnapshotThreshold` applied entries are not yet durable, it calls
`FlushApplied()` and then compacts. Two details matter:

- **The trigger measures the applied-but-not-durable span, not the log's length.**
  A follower working through a long committed backlog keeps a long log however
  often it flushes. Keyed on log length, it would flush after every single apply.
  Keyed on the span, it flushes once per `SnapshotThreshold` applies.
- **The node keeps its own copy of the durable index** (`Node.durableIndex`, under
  `raftMu`), refreshed outside `raftMu` after every apply, flush and install.
  `maybeCompactLocked` therefore never calls into the store, and the existing rule
  that `raftMu` and `db.mu` are never held together still holds.

### The flush's commit point, and why this order

A flush writes, in order, the SSTable, the sessions file, then `applied.base`.
Recovery trusts `applied.base` alone, never an SSTable footer. A crash anywhere
before the last step leaves the previous flush's index in force, and the node
replays from there:

- **Crash after the SSTable:** replay re-applies entries whose data the new SSTable
  already holds. That is harmless: the same keys at the same timestamps. Reads,
  scans and compaction all collapse duplicate versions, and the replay rebuilds the
  session table.
- **Crash after the SSTable and the sessions file:** the session table is already
  ahead, so replay deduplicates exactly the sessioned entries of that flush. Their
  data is in the SSTable, which was written first.

Both alternatives fail:

- **Writing the sessions file first:** a crash before the SSTable makes replay
  deduplicate entries whose data is durable nowhere.
- **Trusting the footer, as `max(footer, base)` recovery did:** a crash between the
  SSTable and the sessions file skips replaying entries whose session updates were
  never recorded. A client retry of one of them would then apply twice.

`TestRecoveryReplaysFromAppliedBase` rewinds to both crash points and checks that
replay converges to the clean-run state.

Writing this down exposed a window in the old two-log flush. It removed the WAL, and
with it the `OpCommit` markers that carried the flushed entries' session state,
before writing the sessions file. A crash in between forgot those sessions. The new
order closes it.

`applied.base` records a timestamp as well as an index because the SSTable footers
record only data timestamps. A read-index no-op consumes a commit timestamp but
leaves no data behind. Without the persisted timestamp, a node restarted after a
flush could hand out a timestamp it had already used. The same field fixes an edge
`BuildSnapshotDB` documented as benign: a snapshot with zero live keys used to reset
the follower's next timestamp to 1.

### A leader must apply its whole log before preparing (the lost-write hazard)

Before, a restarted node's store held everything it had applied, because its WAL
replayed on open. Now it holds everything up to its last flush. Up to a memtable's
worth of committed entries sits only in `raft.log` until a commit index covers them
again. A node can win an election in that state, because the vote rule (§5.4.1)
looks at the log, not the state machine. And `PrepareCommit` reads only applied
state:

- its first-committer-wins check cannot see the unapplied writes, and
- its commit-timestamp counter is behind the timestamps already in the log.

So an overwrite gets a *lower* timestamp than the versions it replaces and is
shadowed by them: acknowledged to the client, then lost. This is not hypothetical.
With the fix disabled, `TestRestartedLeaderDoesNotLoseOverwrite` reads back the old
value `"v4"` after `"after"` was acknowledged, in 3 runs out of 3. The same hazard
existed before in a narrow form: a new leader could lag by the one or two entries
whose commit had not yet reached it. There the new timestamp typically collided with
an existing one rather than falling below it, and the skiplist's update-in-place let
the newer write win a blind overwrite. With the store reset to its last flush, the
window spans everything since that flush. The barrier below closes both.

The fix is Raft §8's rule that a leader commits an entry of its own term before
serving:

- **`catchUpLocked` in the commit path.** Under `commitMu`, if `lastApplied <
  lastIndex` the leader commits a no-op (the same `proposeNoopLocked` the read-index
  barrier uses) and waits until it has applied it. That means everything before it
  is applied. `PrepareCommit` then sees the full state. In the steady state this is
  a cheap check that proposes nothing, because every commit already waits for its
  own apply.
- **Blind writes catch up before they begin.** `storePut` and `storeDelete` run the
  catch-up before `Begin`, so the write's read snapshot already includes the
  entries the leader had merely not applied. Otherwise the commit-time catch-up
  would surface them as conflicts against a stale snapshot.
- **A term-start no-op when there is an unapplied tail.** `becomeLeaderLocked`
  starts the same catch-up immediately. Without it, a cluster restarted with no
  traffic would leave every store at its last flush indefinitely, since nothing
  commits in the new term until a client asks. It fires only when the new leader
  holds unapplied entries. The bootstrap leader and the happy path propose nothing,
  so their log indices are unchanged; keeping them unchanged was the Phase 6 reason
  for making the read-index no-op lazy.

### Alternatives considered

- **Persist the commit index** (etcd's `HardState.Commit`), so a restarted node can
  re-apply its log without waiting for a leader. This costs another durable write as
  the commit index advances, or a frame-format change to piggyback it. It does not
  remove the need for the catch-up barrier, because a new leader still holds
  entries whose commit it never learned. Deferred.
- **Keep the data WAL but group-commit it.** That reduces the number of fsyncs, but
  every byte is still written twice and the duplicate layer stays.
- **Keep the Raft log inside the LSM**, so one engine WAL covers both. This is a
  much larger change, and the Raft log's access pattern (append, truncate a suffix,
  drop a prefix by index) is not a key-value workload.
- **Migrate old replica dirs** by replaying the old WAL, flushing and deleting it.
  The migration has crash windows of its own, around the old WAL's removal and the
  footer-based index, and there are no deployed dirs to migrate. A loud refusal is
  simpler and honest.

### Results and validation

- **Fsyncs per committed entry, per node: one.** That is the `raft.log` append. It
  was three for a single-key write, five for a three-key transaction, and two for a
  read-index no-op or a configuration change. Flushes add a handful of small fsyncs
  once per `SnapshotThreshold` applies.
- **Measured:** `BenchmarkClusterPut` (3 in-process nodes, `SyncOnWrite`, Apple M5,
  APFS, where Go's `Sync` is a full `F_FULLFSYNC`) went from about 31.8 ms to about
  10.7 ms per replicated write, roughly 3× (about 31 to about 94 writes/s). The
  cluster test package under `-race` dropped from about 70 s to about 45 s on the
  same machine.
- **Tests.** New or rewritten:
  - `TestRaftLogIsTheOnlyLog`: no data WAL exists, and `raft.log` is byte-identical
    across nodes.
  - `TestRestartedFollowerReplaysRaftLog`: an empty store converges by replaying
    its own log, with no snapshot.
  - `TestClusterFullRestartPreservesData`: converges with no client traffic, via
    the term-start no-op.
  - `TestRestartedLeaderDoesNotLoseOverwrite`: the lost-write pin.
  - `TestClusterFlushBeforeRestart`: a durable prefix plus a replayed suffix.
  - `TestCompactionStopsAtDurableIndex` and `TestCompactionBoundedByDurableIndex`.
  - At the db layer: the crash-window replay test, the ordering and mode contract,
    an empty-memtable flush, and the refusal of a stray WAL.

  The Phase 5–8 soaks (linearizability under partitions and crashes, the
  exactly-once counter, membership churn with snapshots) pass unchanged against the
  single-log store. The checker is still the oracle.

### What this supersedes

- **Phase 4, "Durable Raft log and commit-bounded recovery":** recovery is no longer
  "the data WAL holds exactly the applied entries". It is now "the store holds
  exactly the last flush; the Raft log holds the rest".
- **Phase 4, "Log compaction and InstallSnapshot":** compaction stops at the
  durable index, not `lastApplied`. `InstallSnapshot` is unchanged. The staged
  store it builds is fully flushed, so its durable index equals the snapshot base.
- **Phases 6–8, "one `OpCommit` per committed entry":** retired. No-ops,
  deduplicated retries and configuration entries now only advance the applied
  index.
- **Phase 7, "Durability across a flush":** the session table survives through the
  sessions file plus Raft-log replay, and the flush order above fixes the window the
  old order left open.
