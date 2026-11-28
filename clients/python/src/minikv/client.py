from __future__ import annotations

import json
import socket
import uuid
from typing import Any

from .errors import (
    AuthenticationError,
    InvalidRequestError,
    InvalidValueError,
    KeyExpiredError,
    KeyNotFoundError,
    MiniKVConnectionError,
    MiniKVError,
    StorageError,
)

_ERROR_MAP: dict[str, type[MiniKVError]] = {
    "NOT_FOUND": KeyNotFoundError,
    "EXPIRED": KeyExpiredError,
    "INVALID_REQUEST": InvalidRequestError,
    "INVALID_VALUE": InvalidValueError,
    "AUTH_REQUIRED": AuthenticationError,
    "AUTH_FAILED": AuthenticationError,
    "STORAGE_ERROR": StorageError,
}


class MiniKV:
    """Synchronous NDJSON TCP client for Mini KV Store."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6380,
        timeout: float = 10.0,
        auth_token: str | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.timeout = timeout
        self.auth_token = auth_token
        self._sock: socket.socket | None = None
        self._reader: Any = None
        self._connect()

    def _connect(self) -> None:
        try:
            sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
            sock.settimeout(self.timeout)
            self._sock = sock
            self._reader = sock.makefile("r", encoding="utf-8", newline="\n")
        except OSError as exc:
            raise MiniKVConnectionError(
                f"Failed to connect to MiniKV at {self.host}:{self.port}: {exc}",
                code="CONNECTION_ERROR",
            ) from exc

        if self.auth_token is not None:
            try:
                self._request("AUTH", {"token": self.auth_token})
            except Exception:
                self.close()
                raise

    def _request(self, op: str, args: dict[str, Any] | None = None) -> dict[str, Any]:
        if self._sock is None or self._reader is None:
            raise MiniKVConnectionError("Client connection is closed", code="CONNECTION_ERROR")

        req_id = str(uuid.uuid4())
        payload = json.dumps({"id": req_id, "op": op, "args": args or {}}, separators=(",", ":"))
        try:
            self._sock.sendall((payload + "\n").encode("utf-8"))
            raw_line = self._reader.readline()
        except OSError as exc:
            raise MiniKVConnectionError(f"Socket I/O error: {exc}", code="CONNECTION_ERROR") from exc

        if not raw_line:
            raise MiniKVConnectionError("Server closed connection unexpectedly", code="CONNECTION_ERROR")

        try:
            resp = json.loads(raw_line)
        except json.JSONDecodeError as exc:
            raise MiniKVError(f"Invalid JSON response from server: {exc}") from exc

        if resp.get("id") != req_id:
            raise MiniKVError(
                f"Mismatched response ID: expected {req_id}, got {resp.get('id')}"
            )

        if not resp.get("ok"):
            err = resp.get("error") or {}
            code = str(err.get("code", "INTERNAL_ERROR"))
            msg = str(err.get("message", "Unknown server error"))
            exc_cls = _ERROR_MAP.get(code, MiniKVError)
            raise exc_cls(msg, code=code)

        result = resp.get("result")
        return result if isinstance(result, dict) else {}

    def ping(self) -> bool:
        return bool(self._request("PING").get("pong", False))

    def set(self, key: str, value: str, ttl: int | None = None) -> bool:
        args: dict[str, Any] = {"key": key, "value": value}
        if ttl is not None:
            args["ttl_secs"] = ttl
        return bool(self._request("SET", args).get("stored", False))

    def get(self, key: str) -> str:
        res = self._request("GET", {"key": key})
        return str(res["value"])

    def delete(self, key: str) -> bool:
        return bool(self._request("DEL", {"key": key}).get("deleted", False))

    def exists(self, key: str) -> bool:
        return bool(self._request("EXISTS", {"key": key}).get("exists", False))

    def mset(self, entries: list[tuple[str, str] | tuple[str, str, int | None]]) -> int:
        formatted = []
        for item in entries:
            if len(item) == 2:
                k, v = item
                formatted.append({"key": k, "value": v, "ttl_secs": None})
            else:
                k, v, ttl_secs = item
                formatted.append({"key": k, "value": v, "ttl_secs": ttl_secs})
        return int(self._request("MSET", {"entries": formatted}).get("set_count", 0))

    def mget(self, keys: list[str]) -> dict[str, str | None]:
        res = self._request("MGET", {"keys": keys})
        vals = res.get("values", {})
        return dict(vals) if isinstance(vals, dict) else {}

    def incr(self, key: str, delta: int = 1) -> int:
        return int(self._request("INCR", {"key": key, "delta": delta})["value"])

    def expire(self, key: str, ttl_secs: int) -> bool:
        return bool(self._request("EXPIRE", {"key": key, "ttl_secs": ttl_secs}).get("updated", False))

    def ttl(self, key: str) -> int:
        return int(self._request("TTL", {"key": key})["ttl_secs"])

    def persist(self, key: str) -> bool:
        return bool(self._request("PERSIST", {"key": key}).get("persisted", False))

    def info(self) -> dict[str, Any]:
        return self._request("INFO")

    def stats(self) -> dict[str, Any]:
        return self._request("STATS")

    def compact(self) -> dict[str, Any]:
        return self._request("COMPACT")

    def close(self) -> None:
        if self._reader is not None:
            try:
                self._reader.close()
            except OSError:
                pass
            self._reader = None
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
            self._sock = None

    def __enter__(self) -> MiniKV:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()
