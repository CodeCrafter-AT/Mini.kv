# Troubleshooting

## `database at '...' is currently locked by another process`
Both `minikv server` and offline tools (`compact`, `snapshot create`) acquire an exclusive advisory lock (`minikv.lock`). Stop the running server before running offline maintenance, or use `minikv compact --online` against the running server.

## `incomplete or invalid WAL trailing record at offset ...` (`TornTail`)
An unexpected crash occurred mid-write at the end of the WAL. `minikv` refuses to overwrite the damaged tail automatically under the default `Strict` recovery policy. Re-open with `--repair-tail` (`minikv server --data ./data --repair-tail`) to back up the trailing bytes into `wal_*.torn_*.bak` and recover all preceding valid records.

## `WAL corruption detected at offset ...`
Corruption occurred inside an already-committed record or in the middle of the WAL. Do not overwrite the directory; inspect or restore from the most recent verified snapshot (`minikv snapshot verify <backup>` -> `minikv snapshot restore <backup> --data <new_dir>`).

## `remote binding requires a non-empty auth_token`
Binding `minikv server` to a non-loopback address (e.g. `0.0.0.0:6380`) requires both `--allow-remote` and `--auth-token <secret>` (or `MINIKV_AUTH_TOKEN`). Place TLS termination in front of plain TCP on untrusted networks.
