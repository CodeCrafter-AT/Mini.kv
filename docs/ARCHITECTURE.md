# Mini KV Store — Architecture

## 1. System Overview

**Mini KV Store** (`minikv`) is a persistent, single-writer, WAL-backed key-value database built from first principles in Rust, paired with an asynchronous Tokio NDJSON TCP server, CLI (`minikv`), Python 3.11+ SDK, and TypeScript (Node.js 20+) SDK.

```mermaid
flowchart TB
    Py["Python SDK (minikv)"] -->|"TCP / NDJSON"| Server["minikv-server (Tokio)\n127.0.0.1:6380"]
    TS["TypeScript SDK (@minikv/client)"] -->|"TCP / NDJSON"| Server
    CLI["minikv CLI"] -->|"TCP / NDJSON (online ops)"| Server
    CLI -->|"Exclusive File Lock (offline ops)"| Core["minikv-core Storage Engine"]

    Server --> Auth["Auth & Frame Guard\n(max frame, timeouts, conn cap, constant-time token)"]
    Auth --> Dispatcher["Command Dispatcher\n(serialized writes, atomic INCR, concurrent reads)"]
    Dispatcher --> Core

    subgraph Core
        Index["In-Memory Hash Index\n(key -> file offset, len, expires_at_ms, seq)"]
        WAL["Append-Only WAL (MKV1 + CRC32C)\n(always | batch | none durability)"]
        Compact["Crash-Safe Compactor\n(generation swap via manifest.json)"]
        Snap["Snapshot Engine\n(SHA-256 + CRC32C verified backups)"]
    end
```

---

## 2. Crate Layout

- `crates/minikv-core`: Pure storage engine — WAL binary encoder/decoder, CRC32C verification, torn-tail and corruption policies, O(1) offset-based hash index, TTL expiration, compaction, snapshots, advisory file locking, typed errors, and operational metrics.
- `crates/minikv-server`: Async Tokio TCP server, NDJSON framing, connection semaphore, idle/request timeouts, constant-time token auth, graceful shutdown, and single-writer concurrency coordination.
- `crates/minikv-cli`: `minikv` CLI binary supporting online client commands (`ping`, `set`, `get`, `delete`, `exists`, `ttl`, `info`, `stats`, `server`) and exclusive-locked offline maintenance (`init`, `compact`, `snapshot create/verify/restore`).
- `crates/minikv-bench`: Reproducible throughput, recovery, and compaction benchmark harness across durability modes (`always`, `batch`, `none`).

---

## 3. Concurrency & Consistency Model

- **Single-Writer Serialization:** Mutations (`SET`, `DEL`, `MSET`, `INCR`, `EXPIRE`, `PERSIST`, `COMPACT`) serialize through a single `tokio::sync::Mutex` around the storage engine, guaranteeing deterministic WAL sequence ordering and atomic `INCR` across concurrent clients.
- **Offset-Based Index Reads:** The in-memory `HashMap` stores only key metadata (`file_offset`, `val_len`, `expires_at_ms`, `seq`) rather than caching all values in RAM, keeping memory proportional to key count and key sizes.
- **Exclusive Database Lock:** Both `minikv server` and offline commands (`compact`, `snapshot create`, `snapshot restore`) acquire an OS-level advisory file lock (`minikv.lock`) via `std::fs::File::try_lock()` so offline tools cannot corrupt a running server's WAL.
