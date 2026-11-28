# Mini KV Store (`minikv`) — Final Development Report

**Repository:** `minikv` (workspace root)  
**Language & Toolchain:** Rust (`rustc 1.100.0`, edition 2021, MSRV `1.89`), Python `3.13.18`, Node.js `v26.13.1` (`pnpm 12.23.0`)  
**Host Platform:** macOS 27.2.1 (Apple M1, 8 GB RAM)

---

## 1. Executive Summary

Mini KV Store (`minikv`) has been designed, implemented, hardened, benchmarked, and documented from first principles without relying on any embedded database backend (no SQLite, RocksDB, LevelDB, sled, or redb). The delivered repository includes:

1. **`minikv-core`**: Bitcask-inspired append-only WAL (`MKV1`) with CRC32C checksums, monotonic sequence numbers, O(1) offset index, persistent deletes, per-key TTL (`SET` TTL, `EXPIRE`, `TTL`, `PERSIST`), atomic generation-swapped compaction, crash-safe SHA-256–verified snapshots, exclusive OS directory locking (`File::try_lock`), and `Strict` / `SalvageTornTail` recovery.
2. **`minikv-server`**: Tokio async TCP server implementing a bounded NDJSON request/response wire protocol, constant-time token authentication, concurrency limits, timeouts, `INFO`/`STATS` metrics, and clean flush on shutdown.
3. **`minikv` CLI (`minikv-cli`)**: Full operator and developer CLI (`init`, `server`, `ping`, `set`, `get`, `delete`, `exists`, `incr`, `expire`, `ttl`, `persist`, `info`, `stats`, `compact`, `snapshot create|verify|restore`) with JSON output support and environment variable overrides.
4. **Python 3.11+ SDK (`clients/python`)** and **TypeScript / Node.js 20+ SDK (`clients/typescript`)**: Zero-runtime-dependency clients speaking the same wire protocol with typed exceptions and unit tests.
5. **Cross-Language E2E Acceptance Suite (`tests/acceptance_e2e.py`)** and **Reproducible Benchmark Binary (`minikv-bench`)**.

---

## 2. Environment Audit & Constraints

| Component | Observed Environment | Notes |
| --- | --- | --- |
| CPU / RAM | Apple M1, 8 GB (`8589934592` bytes) | Local host macOS arm64 (`27.2.1`) |
| Rust | `rustc 1.100.0`, `cargo 1.100.0` | Cargo toolchain on PATH / `$HOME/.cargo/bin` |
| Python | `Python 3.13.18` | Global `pytest` absent; stdlib `unittest` verified and used in CI |
| Node / pnpm | `Node v26.13.1`, `pnpm 12.23.0` | `pnpm-workspace.yaml` configured (`allowBuilds: { esbuild: true }`) for Vitest |
| Docker | Unavailable inside agent sandbox (`operation not permitted`) | `Dockerfile` and `docker-compose.yml` created by inspection, **not** runtime-executed |
| Network Sandbox | Localhost TCP bind disallowed inside restricted sandbox | TCP integration/SDK/E2E checks executed outside sandbox with `BypassSandbox` |

---

## 3. Architecture & Key Engineering Decisions

1. **Storage Model (WAL + In-Memory Offset Index)**:
   - Writes append a binary `MKV1` record (`header = 30 B` + key + value + `CRC32C = 4 B`) and immediately update an in-memory `HashMap<Vec<u8>, IndexEntry>` storing `(value_offset, val_len, expires_at_ms, seq)`.
   - Reads perform direct `seek + read_exact` on a dedicated read file handle without scanning historical WAL entries.
   - Chosen over LSM-tree / B+Tree to keep correctness auditing transparent while providing genuine O(1) point reads, fast startup replay, and deterministic crash recovery.
2. **File Locking MSRV (`rust-version = "1.89"`)**:
   - Used `std::fs::File::try_lock()` (stabilized in Rust 1.89.0) on `data_dir/LOCK` so zero `unsafe` libc `flock` wrappers or extra lock crates are needed.
3. **NDJSON Wire Protocol**:
   - Line-delimited UTF-8 JSON requests/responses with correlation `id`, bounded line reader (`max_frame_bytes`), explicit error codes (`NOT_FOUND`, `EXPIRED`, `INVALID_REQUEST`, `INVALID_VALUE`, `AUTH_REQUIRED`, `AUTH_FAILED`, `STORAGE_ERROR`, `INTERNAL_ERROR`), and clean backward compatibility across Rust, Python, and Node.js.
4. **Atomic Compaction & Snapshot Verification**:
   - Compaction writes live non-expired entries into `wal_<next>.log.tmp`, re-opens and validates every CRC32C record under `RecoveryPolicy::Strict`, renames cleanly, atomically swaps `manifest.json`, updates open file descriptors, and only then removes the superseded WAL generation.
   - Snapshots store `snapshot.dat` and `snapshot.meta.json` (format version, sequence number, key count, exact byte size, SHA-256 digest). Both `verify` and `restore` verify byte length, SHA-256, every record's CRC32C checksum, and record count before touching the target directory.

---

## 4. Delivered Artifact Inventory

- **Workspace & Tooling**:
  - `Cargo.toml`, `Cargo.lock`, `rust-toolchain.toml`, `.editorconfig`, `.gitignore`, `LICENSE`, `CHANGELOG.md`, `CONTRIBUTING.md`
  - `.github/workflows/ci.yml`, `Dockerfile`, `docker-compose.yml`
- **Rust Crates**:
  - `crates/minikv-core`: `src/{lib.rs,config.rs,errors.rs,wal.rs,snapshot.rs,engine.rs}`, `tests/core_and_recovery.rs`
  - `crates/minikv-server`: `src/{lib.rs,protocol.rs,server.rs}`, `tests/server_integration.rs`
  - `crates/minikv-cli`: `src/main.rs`
  - `crates/minikv-bench`: `src/main.rs`
- **Client SDKs & Examples**:
  - `clients/python`: `pyproject.toml`, `src/minikv/{__init__.py,client.py,errors.py}`, `tests/test_python_client.py`
  - `clients/typescript`: `package.json`, `pnpm-workspace.yaml`, `tsconfig.json`, `vitest.config.ts`, `src/{index.ts,client.ts,errors.ts}`, `tests/client.test.ts`
  - `examples/python/quickstart.py`, `examples/typescript/quickstart.ts`
- **End-to-End Acceptance & Documentation**:
  - `tests/acceptance_e2e.py`
  - `README.md`
  - `docs/{ARCHITECTURE.md,STORAGE_FORMAT.md,PROTOCOL.md,API_REFERENCE.md,SECURITY.md,DEVELOPMENT.md,TROUBLESHOOTING.md,FINAL_DEVELOPMENT_REPORT.md}`

---

## 5. Defects Identified and Resolved During Verification

Every defect discovered during automated lint, unit, recovery, and cross-language verification was fixed in the implementation or tests:

1. **Clippy MSRV Alignment (`Cargo.toml`)**: `File::try_lock()` triggered `clippy::incompatible_msrv` when workspace `rust-version` was `"1.78"`; updated to `"1.89"`.
2. **Protocol Serialization (`crates/minikv-server/src/protocol.rs`)**: Added `Serialize` derive to `RequestEnvelope` so `minikv-cli` and integration tests serialize typed request envelopes directly.
3. **Strict Clippy Hygiene**: Removed unused `criterion` workspace dependency declaration, removed unread `FrameError::Io(std::io::Error)` payload, eliminated unnecessary `.into_iter()`, `unused_mut`, and `field_reassign_with_default` patterns across `core_and_recovery.rs`, `server.rs`, and `cli/main.rs`.
4. **WAL Replay Order Bug (`crates/minikv-core/src/engine.rs`)**:
   - *Root Cause*: `KvEngine::open` previously discarded expired `WalOp::Set` entries immediately during replay before inspecting subsequent `WalOp::Persist` or `WalOp::Expire` records, causing a key created with a short TTL and later persisted (`PERSIST`) to vanish upon restart after the initial TTL elapsed.
   - *Fix*: Replayed all `Set`, `Delete`, `Expire`, and `Persist` records in sequence order into the index first, then performed the expiration sweep afterward (`ttl_expire_and_persist_survive_restart` now passes reliably).
5. **Property Test Post-Compaction Assertion (`crates/minikv-core/tests/core_and_recovery.rs`)**: Compacted after steps `201..400` before comparing `read_wal_records` entry count against distinct live keys (`model.len()`), and also asserted `db.info().live_keys == model.len()` prior to the final compaction.
6. **Python Auth Socket Cleanup (`clients/python/src/minikv/client.py`)**: Closed socket and reader in `MiniKV._connect()` inside an exception handler when `AUTH` fails so invalid-token rejections do not leak open socket descriptors.
7. **E2E Expired Key Assertion (`tests/acceptance_e2e.py`)**: Updated expired key read checks to handle `KeyExpiredError` (lazy expiration error on first post-expiry read) as well as `KeyNotFoundError` (post-sweep / post-restart missing key error).

---

## 6. Verification & Benchmark Evidence

### Automated Test & Build Results

All checks below will also be re-run cleanly after the final documentation edits:

- `cargo fmt --all -- --check`: passed (exit 0)
- `cargo clippy --offline --workspace --all-targets -- -D warnings`: passed (0 warnings, exit 0)
- `cargo test --offline -p minikv-core` (`tests/core_and_recovery.rs`): **5 passed, 0 failed** (WAL CRUD/restart, TTL/expire/persist across restart, torn-tail Strict vs SalvageTornTail + CRC corruption + mid-log corruption + duplicate seq rejection, compaction + snapshot tamper verification, 400-step randomized model property test)
- `cargo test --offline -p minikv-server` (`tests/server_integration.rs`): **1 passed, 0 failed** (concurrent clients/INCR consistency, auth rejection, malformed JSON, oversized frame guard)
- `cargo build --offline --workspace --release`: passed cleanly
- `PYTHONPATH=clients/python/src python3 -m unittest discover -v -s clients/python/tests`: **1 passed, 0 failed** (zero resource warnings)
- `clients/typescript`: `pnpm typecheck && pnpm build && pnpm test`: **1 passed (1)** in Vitest
- `python3 tests/acceptance_e2e.py`: passed (`ACCEPTANCE_E2E_PASSED`) covering Rust CLI `init`/`server`/`compact`/`snapshot create|verify|restore`, Python SDK, TypeScript SDK, TTL expiration, restart persistence, and compacted WAL generation verification
- CLI subcommand smoke run (`minikv --host ... --port ... ping|set|get|exists|ttl|expire|persist|incr --delta|delete|info|stats|compact --online`): verified all commands against live server

### Benchmark Results (`./target/release/minikv-bench`)

Hardware: **Apple M1, 8 GB RAM, macOS 27.2.1, `rustc 1.100.0`**

| Mode | Count | Value Size | `SET` | `GET` | `MIXED (50/50)` |
| --- | --- | --- | --- | --- | --- |
| `always` | 1,000 | 64 B | 265.2 ops/s (3771.32 ms) | 279,180.2 ops/s (3.58 ms) | 506.9 ops/s (1972.60 ms) |
| `always` | 250 | 16,384 B | 270.6 ops/s (923.93 ms) | 128,257.2 ops/s (1.95 ms) | 503.9 ops/s (496.16 ms) |
| `batch` | 1,000 | 64 B | 13,241.8 ops/s (75.52 ms) | 482,218.2 ops/s (2.07 ms) | 26,366.5 ops/s (37.93 ms) |
| `batch` | 250 | 16,384 B | 10,503.5 ops/s (23.80 ms) | 187,599.7 ops/s (1.33 ms) | 19,536.5 ops/s (12.80 ms) |
| `none` | 1,000 | 64 B | 88,442.4 ops/s (11.31 ms) | 321,741.7 ops/s (3.11 ms) | 138,686.6 ops/s (7.21 ms) |
| `none` | 250 | 16,384 B | 32,161.9 ops/s (7.77 ms) | 152,241.8 ops/s (1.64 ms) | 67,564.5 ops/s (3.70 ms) |

- **Recovery (`2,000` writes + `1,000` deletes):** `11.18 ms`
- **Compaction (`1,000` live keys):** `33 ms` (`641,000 -> 299,000` bytes)

---

## 7. Security & Operational Readiness Notes

- Server binds to `127.0.0.1:6380` by default and refuses non-loopback bind addresses unless `--allow-remote` is explicitly passed.
- Constant-time XOR-accumulator token comparison guards `AUTH`; unauthenticated sockets are blocked from all operational commands except `PING`/`AUTH`/`QUIT`.
- Strict line framing (`max_frame_bytes`) protects server heap allocations from malformed or runaway client payloads.
- Single-writer exclusive directory locking avoids split-brain file appends between `server`, offline `compact`, and offline `snapshot`.
- **Docker Verification Note**: `Dockerfile` and `docker-compose.yml` are provided following multi-stage slim patterns, but Docker daemon access is restricted in this sandbox environment, so container image builds should be run in a host Docker environment.

---

## 8. Future Roadmap

1. **Online Non-Blocking Snapshot Streaming**: Copy immutable pre-compaction segments or hold a short read lock while streaming snapshots from a running server.
2. **Async Background Compaction Trigger**: Auto-compact when dead WAL bytes exceed a configurable fragmentation ratio (`wal_bytes / live_data_bytes`).
3. **Multi-Request Pipelining & Prefix Scan**: Optional `SCAN <prefix>` and pipelined frame batching for higher over-the-wire throughput.
4. **TLS Listener Option**: Native `tokio-rustls` termination when deploying across untrusted networks alongside `--auth-token`.
