# Changelog

## [0.1.0] - 2026-11-27

### Added
- `minikv-core`: Binary `MKV1` append-only WAL with CRC32C checksums, O(1) file-offset index, `always`/`batch`/`none` durability modes, strict vs. backed-up torn-tail recovery, persistent TTL (`EXPIRE`/`TTL`/`PERSIST`), atomic `INCR`, `MSET`/`MGET`, crash-safe generation compaction, and SHA-256 verified snapshots.
- `minikv-server`: Async Tokio NDJSON TCP server with bounded framing, connection limits, idle/request timeouts, constant-time token authentication, graceful shutdown, and metrics (`INFO`/`STATS`).
- `minikv-cli`: `minikv` CLI supporting `init`, `server`, `ping`, `set`, `get`, `delete`, `exists`, `incr`, `expire`, `ttl`, `persist`, `info`, `stats`, `compact`, and `snapshot create/verify/restore`.
- `clients/python`: Zero-dependency Python 3.11+ `MiniKV` client SDK with context manager, typed errors, and tests.
- `clients/typescript`: `@minikv/client` TypeScript SDK for Node.js 20+ with correlation IDs, typed errors, timeouts, and Vitest tests.
- `minikv-bench`: Reproducible throughput, WAL recovery, and compaction benchmark runner.
