"""
End-to-end multi-language acceptance test for Mini KV Store:
1. Init fresh DB
2. Start Rust minikv server
3. Connect via Python SDK & write values
4. Connect via TypeScript SDK & read/update values
5. Test TTL and INCR
6. Stop server & restart on same data dir -> verify persisted state
7. Create & verify snapshot -> restore into separate dir -> verify restored data
8. Compact original DB -> restart & verify correctness
"""

from __future__ import annotations

import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "clients" / "python" / "src"))

from minikv import (  # noqa: E402
    AuthenticationError,
    InvalidValueError,
    KeyExpiredError,
    KeyNotFoundError,
    MiniKV,
)


def find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def start_server(
    bin_path: str, data_dir: Path, port: int, auth_token: str | None = None
) -> subprocess.Popen[str]:
    cmd = [bin_path, "server", "--data", str(data_dir), "--bind", f"127.0.0.1:{port}"]
    env = os.environ.copy()
    if auth_token is not None:
        env["MINIKV_AUTH_TOKEN"] = auth_token
    else:
        env.pop("MINIKV_AUTH_TOKEN", None)
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        env=env,
    )
    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        try:
            with MiniKV("127.0.0.1", port, timeout=1.0, auth_token=auth_token) as db:
                if db.ping():
                    return proc
        except Exception:
            time.sleep(0.05)
    proc.terminate()
    raise RuntimeError(f"minikv server on port {port} did not become ready in time")


def stop_server(proc: subprocess.Popen[str]) -> None:
    proc.terminate()
    proc.wait(timeout=10)


def main() -> None:
    bin_path = os.environ.get(
        "MINIKV_BIN",
        str(ROOT / "target" / "release" / "minikv"),
    )
    if not Path(bin_path).exists():
        bin_path = str(ROOT / "target" / "debug" / "minikv")

    tmp = Path(tempfile.mkdtemp(prefix="minikv-e2e-"))
    data_dir = tmp / "data"
    backup_dir = tmp / "backup"
    restored_dir = tmp / "restored"

    try:
        # 1. Init fresh DB
        subprocess.run([bin_path, "init", str(data_dir)], check=True)

        # 2. Start authenticated Rust server
        token = "audit-e2e-secret"
        port = find_free_port()
        srv = start_server(bin_path, data_dir, port, auth_token=token)

        try:
            # 3. Verify unauthenticated/bad-auth rejection + authenticated Python CRUD/MSET/MGET/EXPIRE/PERSIST
            try:
                MiniKV("127.0.0.1", port, auth_token="wrong")
                raise AssertionError("wrong auth token should fail")
            except AuthenticationError:
                pass

            with MiniKV("127.0.0.1", port, auth_token=token) as py_db:
                assert py_db.ping() is True
                py_db.set("greeting", "hello-from-python")
                assert py_db.mset([("lang1", "rust"), ("lang2", "python")]) == 2
                assert py_db.mget(["lang1", "lang2", "absent"]) == {
                    "lang1": "rust",
                    "lang2": "python",
                    "absent": None,
                }
                py_db.set("short_ttl", "gone", ttl=1)
                py_db.set("long_ttl", "persisted-ttl", ttl=120)
                py_db.set("promoted", "stay", ttl=2)
                assert py_db.persist("promoted") is True
                assert py_db.ttl("promoted") == -1
                assert py_db.expire("greeting", 300) is True
                assert py_db.ttl("greeting") > 0
                assert py_db.persist("greeting") is True
                try:
                    py_db.incr("greeting")
                    raise AssertionError("incr on non-integer string should fail")
                except InvalidValueError:
                    pass

            # 4 & 5. Connect through compiled TypeScript SDK (authenticated + concurrent correlation IDs)
            ts_client_js = ROOT / "clients" / "typescript" / "dist" / "index.js"
            ts_script = f"""
import {{ MiniKV }} from {repr(ts_client_js.as_uri())};
const db = new MiniKV({{ host: '127.0.0.1', port: {port}, authToken: {repr(token)} }});
const g = await db.get('greeting');
if (g !== 'hello-from-python') throw new Error('unexpected greeting: ' + g);
await db.set('from_ts', 'hello-from-typescript');
const batch = Array.from({{ length: 8 }}, (_, i) => db.set('conc_' + i, 'val_' + i));
await Promise.all(batch);
const reads = await Promise.all(Array.from({{ length: 8 }}, (_, i) => db.get('conc_' + i)));
for (let i = 0; i < 8; i++) {{
  if (reads[i] !== 'val_' + i) throw new Error('concurrent mismatch at ' + i + ': ' + reads[i]);
}}
const v1 = await db.incr('visits');
const v2 = await db.incr('visits', 4);
if (v1 !== 1 || v2 !== 5) throw new Error('unexpected incr: ' + v1 + ',' + v2);
const ttlVal = await db.ttl('long_ttl');
if (ttlVal <= 0) throw new Error('expected positive ttl, got ' + ttlVal);
await db.close();
"""
            subprocess.run(
                ["node", "--input-type=module", "-e", ts_script],
                check=True,
            )

            # Wait for short_ttl to expire
            time.sleep(1.2)
            with MiniKV("127.0.0.1", port, auth_token=token) as py_db:
                try:
                    py_db.get("short_ttl")
                    raise AssertionError("short_ttl should have expired")
                except (KeyExpiredError, KeyNotFoundError):
                    pass
        finally:
            stop_server(srv)

        # 8-10. Restart server on same data_dir and verify persisted values & TTL
        port2 = find_free_port()
        srv2 = start_server(bin_path, data_dir, port2)
        try:
            with MiniKV("127.0.0.1", port2) as py_db:
                assert py_db.get("greeting") == "hello-from-python"
                assert py_db.get("from_ts") == "hello-from-typescript"
                assert py_db.get("visits") == "5"
                assert py_db.ttl("long_ttl") > 0
                try:
                    py_db.get("short_ttl")
                    raise AssertionError("short_ttl remained after restart")
                except (KeyExpiredError, KeyNotFoundError):
                    pass
                # Delete one key before snapshot/compaction
                assert py_db.delete("lang2") is True
        finally:
            stop_server(srv2)

        # 11. Create & verify snapshot
        subprocess.run(
            [bin_path, "snapshot", "create", "--data", str(data_dir), "--output", str(backup_dir)],
            check=True,
        )
        subprocess.run(
            [bin_path, "snapshot", "verify", str(backup_dir)],
            check=True,
        )

        # 12-13. Restore snapshot into separate directory and verify restored data
        subprocess.run(
            [bin_path, "snapshot", "restore", str(backup_dir), "--data", str(restored_dir)],
            check=True,
        )
        port3 = find_free_port()
        srv3 = start_server(bin_path, restored_dir, port3)
        try:
            with MiniKV("127.0.0.1", port3) as py_db:
                assert py_db.get("greeting") == "hello-from-python"
                assert py_db.get("from_ts") == "hello-from-typescript"
                assert py_db.get("visits") == "5"
                assert py_db.exists("lang2") is False
        finally:
            stop_server(srv3)

        # 14-15. Compact original DB, restart, and verify correctness
        subprocess.run(
            [bin_path, "compact", "--data", str(data_dir)],
            check=True,
        )
        port4 = find_free_port()
        srv4 = start_server(bin_path, data_dir, port4)
        try:
            with MiniKV("127.0.0.1", port4) as py_db:
                assert py_db.get("greeting") == "hello-from-python"
                assert py_db.get("from_ts") == "hello-from-typescript"
                assert py_db.get("visits") == "5"
                info = py_db.info()
                assert info["active_generation"] == 2
        finally:
            stop_server(srv4)

        print("ACCEPTANCE_E2E_PASSED")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
