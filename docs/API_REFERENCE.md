# API Reference

## Operations

| Operation | Request `args` | Success `result` | Error Cases |
|---|---|---|---|
| `PING` | `{}` | `{"pong":true}` | `AUTH_REQUIRED` |
| `AUTH` | `{"token":"..."}` | `{"authenticated":true}` | `AUTH_FAILED`, `INVALID_REQUEST` |
| `SET` | `{"key":"k","value":"v","ttl_secs":60?}` | `{"stored":true}` | `INVALID_REQUEST`, `STORAGE_ERROR` |
| `GET` | `{"key":"k"}` | `{"value":"v"}` | `NOT_FOUND` (absent) or `EXPIRED` (expired), `INVALID_REQUEST` |
| `DEL` | `{"key":"k"}` | `{"deleted":true\|false}` | `INVALID_REQUEST`, `STORAGE_ERROR` |
| `EXISTS` | `{"key":"k"}` | `{"exists":true\|false}` | `INVALID_REQUEST` |
| `MSET` | `{"entries":[{"key":"k1","value":"v1","ttl_secs":null},...]}` | `{"set_count":N}` | `INVALID_REQUEST` (validates all entries and key limits before writing) |
| `MGET` | `{"keys":["k1","k2"]}` | `{"values":{"k1":"v1","k2":null}}` | `INVALID_REQUEST` (missing/expired keys map to `null` predictably) |
| `INCR` | `{"key":"counter","delta":1?}` | `{"value":1}` | `INVALID_VALUE` (non-i64 or overflow), `INVALID_REQUEST` |
| `EXPIRE` | `{"key":"k","ttl_secs":60}` | `{"updated":true\|false}` | `INVALID_REQUEST` (`ttl_secs == 0` deletes immediately, `>= 1` sets future deadline) |
| `TTL` | `{"key":"k"}` | `{"ttl_secs":59}` (`-1` if persistent, `-2` if missing/expired) | `INVALID_REQUEST` |
| `PERSIST` | `{"key":"k"}` | `{"persisted":true\|false}` | `INVALID_REQUEST`, `STORAGE_ERROR` |
| `FLUSH` | `{}` | `{"flushed":true}` | `AUTH_REQUIRED`, `STORAGE_ERROR` |
| `QUIT` | `{}` | `{"bye":true}` | Closes the TCP connection cleanly |
| `INFO` | `{}` | `{"version":"0.1.0","active_generation":1,"durability":"always","live_keys":...,"wal_bytes":...,"uptime_secs":...}` | `AUTH_REQUIRED` |
| `STATS` | `{}` | `{"total_requests":...,"successful_requests":...,"failed_requests":...,"get_count":...,"set_count":...,"delete_count":...,"expired_keys":...,"active_connections":...,"last_compaction_ms":...}` | `AUTH_REQUIRED` |
| `COMPACT` | `{}` | `{"compacted":true,"previous_generation":1,"active_generation":2,"live_keys":...,"expired_removed":...,"wal_bytes_before":...,"wal_bytes_after":...,"duration_ms":...}` | `STORAGE_ERROR` |
