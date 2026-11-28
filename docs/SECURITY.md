# Security Policy & Threat Considerations

## Security Controls Implemented
- **Default Loopback Binding:** `minikv server` binds to `127.0.0.1:6380` by default. Non-loopback bindings are rejected unless `--allow-remote` is explicitly passed alongside a configured authentication token (`--auth-token` / `MINIKV_AUTH_TOKEN`).
- **Constant-Time Token Verification:** `AUTH` compares token bytes in constant time without short-circuiting and never logs tokens or stored values.
- **Bounded Memory & Input Validation:** Rejects keys `> max_key_size`, values `> max_value_size`, frames `> max_frame_size`, and excess concurrent connections (`Semaphore` cap) before allocating large buffers.
- **Safe Filesystem Handling:** Database directories and snapshot paths are validated and exclusively locked (`File::try_lock()`) to prevent concurrent WAL corruption or accidental overwrite during `snapshot restore`.
- **No `unsafe` Rust:** The storage engine, server, and CLI avoid `unsafe` blocks completely.

## Known Security Limitations
1. **Unencrypted Plain TCP:** The NDJSON TCP protocol does not perform TLS encryption. Remote deployments must use a TLS-terminating proxy, SSH tunnel, or private encrypted network (e.g., WireGuard).
2. **No Per-Key ACLs:** Authentication is per-server shared-token based; any authenticated client can read/write all keys and trigger `COMPACT`.
3. **Host Filesystem Trust:** Data stored on disk in `wal_*.log` and `snapshot.dat` is unencrypted; rely on OS disk encryption (FileVault / LUKS) and directory permissions.

## Reporting Vulnerabilities
If you discover a security defect in Mini KV Store, please open a private security advisory in the repository's GitHub Security tab with reproduction details, affected versions, and impact. Avoid posting exploit payloads in public issue comments until a fix is available.
