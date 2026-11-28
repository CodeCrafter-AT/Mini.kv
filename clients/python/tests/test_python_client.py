import json
import socketserver
import threading
import unittest

from minikv import AuthenticationError, KeyNotFoundError, MiniKV


class _MockHandler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        authed = False
        store: dict[str, str] = self.server.store  # type: ignore[attr-defined]
        while True:
            raw = self.rfile.readline()
            if not raw:
                break
            req = json.loads(raw.decode("utf-8"))
            req_id = req["id"]
            op = req["op"]
            args = req.get("args", {})

            if op == "AUTH":
                if args.get("token") == "tok":
                    authed = True
                    resp = {"id": req_id, "ok": True, "result": {"authenticated": True}}
                else:
                    resp = {"id": req_id, "ok": False, "error": {"code": "AUTH_FAILED", "message": "bad"}}
            elif not authed:
                resp = {"id": req_id, "ok": False, "error": {"code": "AUTH_REQUIRED", "message": "auth"}}
            elif op == "PING":
                resp = {"id": req_id, "ok": True, "result": {"pong": True}}
            elif op == "SET":
                store[args["key"]] = args["value"]
                resp = {"id": req_id, "ok": True, "result": {"stored": True}}
            elif op == "GET":
                if args["key"] in store:
                    resp = {"id": req_id, "ok": True, "result": {"value": store[args["key"]]}}
                else:
                    resp = {"id": req_id, "ok": False, "error": {"code": "NOT_FOUND", "message": "missing"}}
            else:
                resp = {"id": req_id, "ok": False, "error": {"code": "INVALID_REQUEST", "message": "op"}}

            self.wfile.write((json.dumps(resp) + "\n").encode("utf-8"))
            self.wfile.flush()


class TestMiniKVPythonClient(unittest.TestCase):
    def test_auth_set_get_and_missing_key(self) -> None:
        srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), _MockHandler)
        srv.store = {}  # type: ignore[attr-defined]
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            with self.assertRaises(AuthenticationError):
                MiniKV("127.0.0.1", port, auth_token="wrong")

            with MiniKV("127.0.0.1", port, auth_token="tok") as db:
                self.assertTrue(db.ping())
                self.assertTrue(db.set("name", "Arpit"))
                self.assertEqual(db.get("name"), "Arpit")
                with self.assertRaises(KeyNotFoundError):
                    db.get("missing")
        finally:
            srv.shutdown()
            srv.server_close()


if __name__ == "__main__":
    unittest.main()
