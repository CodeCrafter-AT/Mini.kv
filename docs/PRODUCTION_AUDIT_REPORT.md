# Mini KV Store (`minikv`) — Independent Release Audit Report

**Target Project:** `projects/minikv`  
**Audit Date:** 2026-11-27  
**Auditor Role:** Independent Release, Correctness, Security & Quality Review  
**Host Environment:** Apple M1 (8 GB RAM), macOS `27.2.1` (Darwin arm64), `rustc 1.100.0`, `cargo 1.100.0`, `Python 3.13.18`, `Node.js v26.13.1`, `pnpm 12.23.0`

---

## 1. Executive Verdict Summary

| Area | Classification | Key Basis |
| --- | --- | --- |
| Storage Engine & WAL (`minikv-core`) | **PASS** | CRC32C + seq verification, O(1) offset reads, upfront `mset` validation, exact `incr` TTL preservation, zero `unsafe` |
| Crash Recovery, Compaction & Snapshots | **PASS WITH LIMITATIONS** | Torn tail (`Strict`/`SalvageTornTail`), `.tmp` recovery, SHA-256 snapshot verification & locks pass; minor POSIX dir-sync/inert old-gen caveats |
| TCP Server & CLI (`minikv-server`, `minikv-cli`) | **PASS** | NDJSON protocol complete (`FLUSH`, `QUIT`, `AUTH`), correlation IDs preserved on timeout, strict delta parsing, safe error handling |
| Cross-Language SDKs (Python & TypeScript) | **PASS** | Verified against live authenticated Rust server (`acceptance_e2e.py`) and mock unit tests; auth socket leaks fixed |
| Benchmarks (`minikv-bench`) | **PASS WITH LIMITATIONS** | Honest direct `KvEngine` measurements across durability modes/sizes; no warmup phase or TCP client concurrency bench |
| Security Controls | **PASS WITH LIMITATIONS** | Loopback default, `--allow-remote` token guard, constant-time auth, bounded frames/keys/values; plain TCP requires external TLS proxy; offline CVE DB not queried |
| Docker Deployment (`Dockerfile`, `docker-compose.yml`) | **NOT VERIFIED** | Critical static bugs fixed (`rust:1.90-bookworm`, auto-init entrypoint, env-passed token, `HEALTHCHECK`), syntax valid, but Docker daemon unavailable in sandbox |
| CI Workflow (`.github/workflows/ci.yml`) | **PASS WITH LIMITATIONS** | Covers full Rust + Python + TS + E2E test matrix; live GitHub Actions execution not triggered |
| Documentation & Repository Hygiene | **PASS** | Docs aligned with code defaults/responses, host paths scrubbed, zero secrets or stray DB/WAL artifacts tracked |

**Final GitHub Publication Recommendation:** **READY FOR PUBLIC GITHUB PUBLICATION** (with clear documentation of plain-TCP TLS proxy requirements, single-node memory bounds, and unverified Docker runtime).

---

## 2. Audit Scope & Files Inspected

All functional conclusions in this audit were verified by direct source inspection and command execution—not by relying on README claims or inline comments:

- **Workspace & Toolchain:** `Cargo.toml`, `rust-toolchain.toml`, `.gitignore`, `.editorconfig`, `LICENSE`, `CHANGELOG.md`, `CONTRIBUTING.md`, `.github/workflows/ci.yml`
- **Rust Storage Engine (`crates/minikv-core`):** `src/{lib.rs,errors.rs,config.rs,wal.rs,snapshot.rs,engine.rs}`, `tests/core_and_recovery.rs`
- **Rust Server (`crates/minikv-server`):** `src/{lib.rs,protocol.rs,server.rs}`, `tests/server_integration.rs`
- **CLI & Benchmarks (`crates/minikv-cli`, `crates/minikv-bench`):** `src/main.rs`
- **Python SDK (`clients/python`):** `pyproject.toml`, `src/minikv/{__init__.py,client.py,errors.py}`, `tests/test_python_client.py`, `examples/python/quickstart.py`
- **TypeScript SDK (`clients/typescript`):** `package.json`, `pnpm-workspace.yaml`, `tsconfig.json`, `vitest.config.ts`, `src/{index.ts,client.ts,errors.ts}`, `tests/client.test.ts`, `examples/typescript/quickstart.ts`
- **Docker & Acceptance Suite:** `Dockerfile`, `docker-entrypoint.sh`, `docker-compose.yml`, `tests/acceptance_e2e.py`
- **Documentation:** `README.md`, `docs/{ARCHITECTURE.md,STORAGE_FORMAT.md,PROTOCOL.md,API_REFERENCE.md,SECURITY.md,DEVELOPMENT.md,TROUBLESHOOTING.md,FINAL_DEVELOPMENT_REPORT.md}`

---

## 3. Defects Discovered & Fixes Applied

The audit uncovered the following concrete implementation, protocol, container, test, and documentation defects, all of which were corrected and re-verified:

1. **Docker Builder Toolchain & First-Boot Initialization Defects (`Dockerfile`, `docker-entrypoint.sh`, `docker-compose.yml`)**:
   - *Defect*: `Dockerfile` specified `FROM rust:1.85-bookworm` while `Cargo.toml` requires `rust-version = "1.89"` (`std::fs::File::try_lock`), causing Docker builds to fail compilation; running `CMD ["server", ...]` on an empty volume would fail immediately with `DatabaseNotInitialized`; `Dockerfile` lacked a `HEALTHCHECK`; and `docker-compose.yml` passed `${MINIKV_AUTH_TOKEN}` on the CLI command line (`/proc/<pid>/cmdline` exposure).
   - *Fix*: Updated `Dockerfile` to `rust:1.90-bookworm`, added [docker-entrypoint.sh](file:///Users/apple/projects/minikv/docker-entrypoint.sh) to auto-run `minikv init` when `manifest.json` is absent before `exec minikv "$@"`, added `HEALTHCHECK`, and moved `MINIKV_AUTH_TOKEN` to `environment:` in `docker-compose.yml`.
2. **Sliding TTL Inflation Bug in `KvEngine::incr` (`crates/minikv-core/src/engine.rs`)**:
   - *Defect*: `incr` converted remaining milliseconds back into whole seconds via `div_ceil(1000).max(1)` and called `set(...)`, extending expiration up to +999 ms on every increment so frequent increments prevented expiration.
   - *Fix*: Extracted `set_with_deadline` and preserved the exact `entry.expires_at_ms` across `incr` writes.
3. **Non-Atomic `MSET` Pre-Validation & Partial Write Cleanup (`crates/minikv-core/src/engine.rs`)**:
   - *Defect*: `mset` checked `max_keys` and TTL overflow per key inside `set()`, allowing partial WAL writes before failing, and triggered N separate `sync_data()` calls instead of syncing once; also `append_encoded` did not roll back file length if `write_all` failed partway (e.g., disk full).
   - *Fix*: `mset` now pre-validates all keys, values, TTLs, and net new key cardinality against `max_keys` before writing any record and flushes cleanly once; `append_encoded_with_sync` truncates back to `prev_wal_bytes` on `write_all` error.
4. **Idle `fsync` Loop in `DurabilityMode::Batch` Server Mode (`crates/minikv-core/src/engine.rs`)**:
   - *Defect*: `KvEngine::flush()` called `sync_data()` unconditionally every `50 ms` from the server's background timer even when no writes occurred.
   - *Fix*: Added `has_unsynced_writes: bool` tracking (reset in `flush()`, `compact()`, and `Always` sync) so idle ticks avoid unnecessary disk flushes.
5. **Missing Documented Protocol Ops, Timeout ID Loss & Lax `INCR` Delta Validation (`crates/minikv-server/src/server.rs`)**:
   - *Defect*: `FLUSH` and `QUIT` (documented in `README.md`) returned `INVALID_REQUEST`; `request_timeout_secs` timeout dropped `req.id` (`""`); invalid non-integer `delta` values in `INCR` silently coerced to `1`.
   - *Fix*: Implemented `FLUSH` (authenticated) and `QUIT` (clean close), preserved `req.id` on timeouts, and rejected non-`i64` `delta` values with `INVALID_REQUEST`.
6. **TypeScript Socket Leak on Failed `AUTH` (`clients/typescript/src/client.ts`) & CLI `.unwrap()` (`crates/minikv-cli/src/main.rs`)**:
   - *Defect*: Failed `AUTH` in `MiniKV.openConnection()` threw without destroying `this.socket`; CLI `send_rpc` called `.unwrap()` on `resp.error` when `ok == false`.
   - *Fix*: Destroyed `this.socket` inside `openConnection()` `catch` handler and replaced `.unwrap()` in `cli/src/main.rs` with structured error fallback.
7. **Documentation Discrepancies & Personal Host Path Cleanup**:
   - *Defect*: `README.md` referenced `LOCK` instead of `minikv.lock`, overstated `max_frame_bytes` default as `32 MiB + 64 KiB` (actual `16 MiB + 16 KiB`), and omitted explicit plain-TCP warning; `docs/DEVELOPMENT.md` cited stale Rust `1.78+` (actual `1.89+`); `docs/ARCHITECTURE.md` cited unused `Criterion`; `docs/API_REFERENCE.md` listed stale `COMPACT` fields and omitted `EXPIRED` on `GET`; `docs/FINAL_DEVELOPMENT_REPORT.md` contained local machine paths.
   - *Fix*: Aligned all documentation with verified code and scrubbed personal machine paths.
8. **Added Focused Critical Tests**:
   - Added `crash_during_compaction_or_snapshot_and_lock_contention_and_mset_atomicity` in `core_and_recovery.rs`.
   - Added `server_supports_flush_quit_and_rejects_bad_incr_delta` and empty-token remote validation in `server_integration.rs`.
   - Added `AuthenticationError` socket teardown check in `clients/typescript/tests/client.test.ts`.
   - Extended `tests/acceptance_e2e.py` against the live authenticated Rust server (`auth_token`, `MSET`/`MGET`, `EXPIRE`/`PERSIST`, `InvalidValueError`, and TypeScript `Promise.all` concurrent requests across 8 keys).

---

## 4. Verification Commands & Observed Results

Executed after all code, test, Docker, and documentation changes:

| Check | Command | Observed Result |
| --- | --- | --- |
| Formatting | `cargo fmt --all -- --check` | **PASS** (exit 0) |
| Linter | `cargo clippy --offline --workspace --all-targets -- -D warnings` | **PASS** (0 warnings, exit 0) |
| Full Rust Test Suite | `cargo test --offline --workspace` | **PASS** (`minikv-core`: 6 passed, 0 failed; `minikv-server`: 2 passed, 0 failed) |
| Release Build | `cargo build --offline --workspace --release` | **PASS** (exit 0) |
| Python SDK Tests | `PYTHONPATH=clients/python/src python3 -m unittest discover -v -s clients/python/tests` | **PASS** (`1 test`, 0 failures, 0 warnings) |
| TypeScript SDK Checks | `cd clients/typescript && pnpm typecheck && pnpm build && pnpm test` | **PASS** (`1 passed (1)` in Vitest) |
| Cross-Lang E2E Acceptance | `python3 tests/acceptance_e2e.py` | **PASS** (`ACCEPTANCE_E2E_PASSED`) |
| Docker Entrypoint Syntax | `sh -n docker-entrypoint.sh` | **PASS** (exit 0) |
| Docker Daemon / Build | `docker info` | **NOT VERIFIED** (`DOCKER_UNAVAILABLE` in this environment) |
| Path / Secret Scan | `grep -rnE "(/Users/apple|/Users/[^/]+|AKIA|BEGIN [A-Z]+ PRIVATE KEY|sk-[A-Za-z0-9]{16,})"` | **PASS** (0 matches) |

> *Environment Note:* Localhost TCP tests (`cargo test -p minikv-server`, Python `unittest`, TypeScript `vitest`, and `acceptance_e2e.py`) ran with sandbox network restrictions lifted because macOS Seatbelt denies `127.0.0.1` binds inside the default sandbox.

---

## 5. Crash Recovery & Correctness Findings (`PASS WITH LIMITATIONS`)

Verified through code inspection and automated tests:
- **Torn Tail & Corruption Handling (`wal.rs`)**: `Strict` refuses modification and returns exact `valid_offset`/`tail_bytes` on torn tail; `SalvageTornTail` copies tail bytes to `wal_<gen>.torn_<ts>.bak` before truncating back to `valid_offset` and calling `sync_all()`. Mid-log CRC32C mismatches, invalid `MKV1` magic/version, out-of-bounds lengths, and zero/non-monotonic sequence numbers are rejected with `KvError::Corruption` even under `SalvageTornTail`.
- **Compaction & Snapshot Crash Safety (`engine.rs`, `snapshot.rs`)**: Compaction writes `.tmp` WAL, verifies all records under `Strict`, renames atomically, swaps `manifest.json` atomically, and only then deletes the previous generation. Interrupted `.tmp` files are cleaned cleanly on next `open()`. Snapshots verify exact byte count, SHA-256 digest, CRC32C checksums, and key count, and refuse to overwrite non-empty targets.
- **Directory Lock & Atomic `INCR`**: `File::try_lock()` prevents concurrent engine opens (`KvError::DatabaseLocked`). All TCP mutations serialize through `Arc<Mutex<KvEngine>>`.
- **Remaining Recovery Limitations**:
  1. Parent directories are not explicitly `fsync`ed after `fs::rename`, leaving an OS-dependent metadata durability edge case on sudden power loss.
  2. If a crash leaves >= 30 garbage/zero bytes in the first record header at EOF, `read_wal_records` treats invalid magic/version as `Corruption` rather than `TornTail`.
  3. Crashing strictly between `manifest.json` rename and removing the superseded `wal_<prev>.log` leaves an inert old-generation file on disk (safe, never replayed).

---

## 6. Security Findings (`PASS WITH LIMITATIONS`)

Verified controls:
- Zero `unsafe` blocks across all crates (`crates/`).
- Server refuses non-loopback `bind_addr` without `--allow-remote` AND refuses `--allow-remote` without a non-empty `auth_token`.
- `AUTH` uses constant-time XOR accumulation (`constant_time_eq`), never logs tokens or values, and denies all operational commands before auth (`QUIT` closes cleanly).
- Bounded line reading (`max_frame_bytes = 16 MiB + 16 KiB`), connection semaphore (`max_connections = 256`), key/value caps, and `max_keys` limit bound memory allocation.

Known security limitations:
1. **Plaintext TCP Transport**: Wire protocol traffic is unencrypted NDJSON over TCP unless protected by a TLS-terminating proxy, SSH tunnel, or WireGuard VPN (explicitly documented in `README.md`, `SECURITY.md`, and `PROTOCOL.md`).
2. **Coarse-Grained Shared Token**: No multi-user RBAC or per-key ACLs.
3. **Filesystem Exposure & `INFO` Path Disclosure**: WAL and snapshot files store plaintext bytes; `INFO` reports host `data_dir` path to authenticated clients.
4. **Offline Dependency Audit**: `cargo audit` against RustSec advisory database was not run due to offline environment constraints.

---

## 7. Benchmark Findings (`PASS WITH LIMITATIONS`)

Direct `KvEngine` measurements on Apple M1 (8 GB RAM, macOS 27.2.1, `rustc 1.100.0`) using `./target/release/minikv-bench`:

- `durability=always | count=1000 | val=64B`: `SET` **261.9 ops/s (3817.53 ms)** | `GET` **281,835.7 ops/s (3.55 ms)** | `MIXED` **505.7 ops/s (1977.33 ms)**
- `durability=always | count=250 | val=16384B`: `SET` **256.9 ops/s (973.17 ms)** | `GET` **289,813.1 ops/s (0.86 ms)** | `MIXED` **510.0 ops/s (490.20 ms)**
- `durability=batch | count=1000 | val=64B`: `SET` **14,829.8 ops/s (67.43 ms)** | `GET` **717,145.6 ops/s (1.39 ms)** | `MIXED` **27,542.0 ops/s (36.31 ms)**
- `durability=batch | count=250 | val=16384B`: `SET` **13,111.7 ops/s (19.07 ms)** | `GET` **303,859.0 ops/s (0.82 ms)** | `MIXED` **22,215.0 ops/s (11.25 ms)**
- `durability=none | count=1000 | val=64B`: `SET` **234,155.5 ops/s (4.27 ms)** | `GET` **728,199.5 ops/s (1.37 ms)** | `MIXED` **343,731.2 ops/s (2.91 ms)**
- `durability=none | count=250 | val=16384B`: `SET` **80,687.5 ops/s (3.10 ms)** | `GET` **360,143.9 ops/s (0.69 ms)** | `MIXED` **122,887.9 ops/s (2.03 ms)**
- **Recovery (`2,000` writes + `1,000` deletes)**: **5.91 ms**
- **Compaction (`1,000` live keys)**: **18 ms** (`641,000 -> 299,000` bytes)

Methodology assessment:
- Results honestly demonstrate real Apple SSD `sync_data()` cost (~3.7–3.8 ms per fsync in `always`) vs. batched group commits (`batch`) vs. un-synced page cache (`none`).
- Limitations: benchmark exercises direct in-process `KvEngine` calls without warmup passes, multi-client TCP serialization overhead, or datasets exceeding page cache RAM.

---

## 8. Repository Hygiene & GitHub Readiness (`PASS`)

- `.gitignore` excludes `/target`, `Cargo.lock`, `*.log`, `*.bak`, `*.tmp`, `.DS_Store`, `data/`, `backup/`, `restored/`, Python/Node artifacts.
- `git status -s` shows clean workspace source/docs/tooling with zero committed databases, WAL segments, binaries, or secrets.
- Python `pyproject.toml`, TypeScript `package.json`, Cargo workspace metadata, `MIT` `LICENSE`, and `.github/workflows/ci.yml` match actual workspace paths and commands (`unittest`, `pnpm`, `cargo`, `acceptance_e2e.py`).

---

## 9. Remaining Limitations Summary

1. **Docker runtime not executed locally** (`DOCKER_UNAVAILABLE`): verify `docker compose up --build` on a host with Docker Desktop / Docker Engine before publishing container images.
2. **Single-node architecture**: keys and offsets live in RAM (`max_keys = 1,000,000` default); no clustering or replication.
3. **Plain TCP**: external TLS termination required for untrusted networks.
4. **POSIX parent directory `fsync`**: not called on rename; inert old WAL files left if crash occurs strictly between manifest swap and old WAL deletion.
5. **Offline CVE audit**: `cargo audit` not run without internet access.
