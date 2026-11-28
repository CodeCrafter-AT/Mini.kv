# Wire Protocol Specification (NDJSON over TCP)

`minikv-server` communicates over TCP using **Newline-Delimited JSON (NDJSON)**: one UTF-8 JSON object per line terminated by `\n` (`0x0A`).

- Default bind address: `127.0.0.1:6380`
- Default max frame size: `16 MiB + 16 KiB` (`16,793,600` bytes)
- Default idle read timeout: `60s`
- Default max concurrent connections: `256`

---

## 1. Request Envelope

```json
{"id":"req-1","op":"SET","args":{"key":"username","value":"arpit","ttl_secs":60}}
```

| Field | Type | Required | Description |
|---|---|---|---|
| `id` | `string` | Yes | Client-assigned correlation ID echoed in the response |
| `op` | `string` | Yes | Case-insensitive operation name (`PING`, `AUTH`, `QUIT`, `SET`, `GET`, `DEL`, `EXISTS`, `MSET`, `MGET`, `INCR`, `EXPIRE`, `TTL`, `PERSIST`, `FLUSH`, `INFO`, `STATS`, `COMPACT`) |
| `args` | `object` | No | Operation-specific parameters (defaults to `{}`) |

---

## 2. Response Envelope

Success:
```json
{"id":"req-1","ok":true,"result":{"stored":true}}
```

Failure:
```json
{"id":"req-2","ok":false,"error":{"code":"NOT_FOUND","message":"key 'missing' not found"}}
```

### Error Codes
- `NOT_FOUND` — Key does not exist
- `EXPIRED` — Key existed but expired (treated as absent on `GET`/`EXISTS`; distinguished on `TTL` or explicit status)
- `INVALID_REQUEST` — Malformed JSON, missing/invalid arguments, or oversized key/value
- `INVALID_VALUE` — Non-integer or overflowing value during `INCR`
- `STORAGE_ERROR` — Underlying WAL/disk I/O failure
- `AUTH_REQUIRED` — Server requires `AUTH` handshake before executing commands
- `AUTH_FAILED` — Invalid authentication token
- `INTERNAL_ERROR` — Unexpected server error

---

## 3. Authentication (Remote Binding)

When `minikv server` binds to a non-loopback address (requires `--allow-remote`) or sets `--auth-token` / `MINIKV_AUTH_TOKEN`, clients must send `AUTH` as the first operation on the connection:

```json
{"id":"auth-1","op":"AUTH","args":{"token":"<secret>"}}
```

Tokens are verified using constant-time byte comparison and are never written to logs. **Note:** Plain TCP does not encrypt traffic; place a TLS-terminating proxy or WireGuard/SSH tunnel in front of `minikv` for untrusted networks.
