# Storage Format & Recovery Specification (`MKV1`)

## 1. Database Directory Layout

```text
<data_dir>/
├── minikv.lock         # Exclusive OS advisory lock file
├── manifest.json       # Active generation pointer: {"schema_version":1,"active_generation":1,"created_at_ms":...}
└── wal_00000001.log    # Append-only WAL for generation 1
```

---

## 2. Binary WAL Record Format

All multi-byte integers are encoded in **little-endian** byte order.

| Offset | Field | Width | Description |
|---|---|---|---|
| `0` | `magic` | 4 bytes | ASCII `MKV1` (`0x4D 0x4B 0x56 0x31`) |
| `4` | `version` | 1 byte | Format version (`0x01`) |
| `5` | `op_type` | 1 byte | `1 = SET`, `2 = DELETE`, `3 = EXPIRE`, `4 = PERSIST` |
| `6` | `seq` | 8 bytes (`u64`) | Monotonically increasing sequence number (`>= 1`) |
| `14` | `expires_at_ms` | 8 bytes (`u64`) | UTC Unix epoch milliseconds (`0` = persistent / no TTL) |
| `22` | `key_len` | 4 bytes (`u32`) | Byte length of `key` (`1 ..= max_key_size`) |
| `26` | `val_len` | 4 bytes (`u32`) | Byte length of `value` (`0 ..= max_value_size`; `0` for `DELETE`/`EXPIRE`/`PERSIST`) |
| `30` | `key` | `key_len` bytes | Raw key bytes |
| `30 + key_len` | `value` | `val_len` bytes | Raw value bytes |
| `30 + key_len + val_len` | `crc32c` | 4 bytes (`u32`) | CRC32C (Castagnoli) checksum over bytes `[0 .. 30 + key_len + val_len]` |

Default safety limits (configurable):
- `max_key_size`: 4 KiB (`4,096` bytes)
- `max_value_size`: 16 MiB (`16,777,216` bytes)
- `max_record_size`: `16 MiB + 8 KiB`
- `max_keys`: configurable (default `1,000,000`)

---

## 3. Recovery Policy & Corruption Handling

During `Engine::open`:
1. Clean up leftover `*.tmp` files from interrupted compaction/snapshot attempts (never touching the active WAL referenced by `manifest.json`).
2. Read `wal_<active_generation>.log` sequentially from offset `0`:
   - Verify `magic == b"MKV1"` and `version == 1`.
   - Verify `key_len > 0` and bounds (`<= max_key_size`, `<= max_value_size`).
   - Verify `seq > prev_seq` (strictly increasing).
   - Compute CRC32C over header + key + value and compare to trailing 4-byte checksum.
3. **Middle-of-WAL Corruption:** If a record has invalid magic/version/checksum/sequence AND additional bytes follow beyond the invalid header/record (or a checksum fails on a non-final record), recovery **aborts immediately** with `StorageError::Corruption` reporting the exact byte offset, without modifying any file.
4. **Torn Tail at EOF:** If EOF occurs mid-header, mid-payload, or the very final trailing bytes fail CRC32C:
   - Under `RecoveryPolicy::Strict` (default): refuses to overwrite and returns `StorageError::TornTail { valid_offset, tail_bytes }` with actionable repair instructions (`--repair-tail`).
   - Under `RecoveryPolicy::SalvageTornTail`: copies the damaged trailing bytes into `wal_<gen>.torn_<ts>.bak` (preserving forensic evidence), truncates the WAL to `valid_offset`, calls `sync_all()`, and completes recovery of all valid preceding records.

---

## 4. Durability Modes

- `always` (default): Calls `file.sync_data()` (or `sync_all()`) after every acknowledged write (`SET`, `DEL`, `MSET`, `INCR`, `EXPIRE`, `PERSIST`).
- `batch`: Flushes buffered writes and calls `sync_data()` every `batch_sync_ops` writes or `batch_sync_interval_ms` milliseconds (higher throughput; up to one batch window may be lost on sudden OS crash).
- `none`: Writes via OS page cache (`flush()` only, no `fsync`). Explicitly weaker durability for benchmarks/experiments.

*Filesystem caveat:* `fsync` / `sync_all` requests durable media flush from the OS, but actual power-loss survival depends on OS kernel, filesystem mount barriers, and disk controller write-cache configuration.

---

## 5. Crash-Safe Compaction & Snapshots

### Compaction
1. Acquire exclusive write lock on the engine.
2. Stream live, non-expired entries to `wal_<gen+1>.log.tmp`, preserving original `expires_at_ms` and assigning clean monotonic sequence numbers.
3. `sync_all()` on `wal_<gen+1>.log.tmp`, then re-read and verify every record's CRC32C.
4. Rename `wal_<gen+1>.log.tmp` -> `wal_<gen+1>.log`.
5. Write `manifest.json.tmp` (`sync_all()`), atomically rename -> `manifest.json`.
6. Delete superseded `wal_<gen>.log`.

### Snapshots
A snapshot directory contains:
- `snapshot.dat`: Compacted `MKV1` binary records of all live, non-expired keys.
- `snapshot.meta.json`: Format version, `last_seq`, `key_count`, `data_bytes`, `sha256` hex digest of `snapshot.dat`, and `created_at_ms`.
Restore verifies `snapshot.meta.json` + SHA-256 + every record's CRC32C before writing generation `1` into an empty/new target directory (refusing to overwrite an existing database).
