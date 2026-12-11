"""Operations API of the fingerprinter: what Control Center's Targets page talks to.

``python -m fingerprinter ops serve`` runs a small HTTPS server (stdlib only) next to the other roles.  It adds no fingerprinting logic: every
endpoint calls the code the CLI already uses (``TargetManager``, ``P10System``) and writes the same audit rows, so the CLI and the dashboard
cannot disagree.  Matches are always reported with ``confidence: unavailable`` and ``publication: held`` while the P10 calibration gate
(validation.md P10-T8) is open; this API has no publish endpoint.

Authentication: ``Authorization: Bearer <token>``; the token store is a JSON file holding only SHA-256 hashes
(``{"consumers": {name: {"sha256": hex, "scopes": ["ops:read", "ops:write"]}}}``), the same shape as crawler2's ops API.  Reading needs
``ops:read``; register / retire / purge need ``ops:write``.  Nothing secret is logged or returned.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import os
import re
import shutil
import ssl
import tempfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

log = logging.getLogger("fingerprinter.opsapi")

MAX_UPLOAD = int(os.environ.get("FP_OPS_MAX_UPLOAD_BYTES", 16 * 1024**3))  # a feature film is a few GiB
_ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}$")
_HIDE = ("envelope", "audit")
UNCONFIRMED = {"confidence": "unavailable", "publication": "held",
               "note": "P10 calibration (P10-T8) is open: matches are unconfirmed candidates, not published"}


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status, self.code, self.message = status, code, message


def load_tokens(path: Path) -> dict[str, dict[str, Any]]:
    doc = json.loads(path.read_text())
    return {k: v for k, v in (doc.get("consumers") or {}).items() if isinstance(v, dict) and v.get("sha256")}


def authenticate(tokens: dict[str, dict[str, Any]], header: str | None) -> tuple[str, set[str]]:
    if not header or not header.lower().startswith("bearer "):
        raise ApiError(401, "unauthorized", "a bearer token is required")
    digest = hashlib.sha256(header[7:].strip().encode()).hexdigest()
    for name, c in tokens.items():
        if hmac.compare_digest(digest, str(c["sha256"])):
            return name, set(c.get("scopes") or [])
    raise ApiError(401, "unauthorized", "unknown token")


def _clean(row: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if not any(k.endswith(h) or k == h for h in _HIDE)}


class Ops:
    """The endpoints as methods, so they are testable without a socket (`svc` is the fingerprinter's Services object)."""

    def __init__(self, svc: Any) -> None:
        self.svc = svc
        from fingerprinter.targets import TargetManager

        self.tm = TargetManager(svc).install()

    # ---- targets ----
    def targets(self) -> dict[str, Any]:
        return {"items": [_clean(t) for t in self.tm.list()]}

    def target(self, tid: str) -> dict[str, Any]:
        doc = self.tm.show(tid)
        if not doc.get("versions"):
            raise ApiError(404, "not_found", f"no target {tid}")
        return doc

    def register(self, path: Path, q: dict[str, list[str]], actor: str) -> dict[str, Any]:
        title = (q.get("title") or [""])[0].strip()
        if not title or len(title) > 200:
            raise ApiError(400, "bad_request", "title is required (max 200 characters)")
        kind = (q.get("kind") or ["movie"])[0]
        year = (q.get("release_year") or [None])[0]
        tid = (q.get("target_id") or [None])[0]
        if tid is not None and not _ID.match(tid):
            raise ApiError(400, "bad_request", "target_id has unsupported characters")
        try:
            year_i = int(year) if year else None
        except ValueError as exc:
            raise ApiError(400, "bad_request", "release_year must be a number") from exc
        reg = self.tm.register(path, title=title, kind=kind, aliases=tuple(a for a in q.get("alias", []) if a.strip()),
                               release_year=year_i, target_id=tid, actor=actor)
        self.svc.store.audit(actor, "target-register", reg.__dict__)
        return dict(reg.__dict__)

    def retire(self, tid: str, reason: str, actor: str) -> dict[str, Any]:
        if not reason.strip():
            raise ApiError(400, "bad_request", "a reason is required")
        self.target(tid)
        return {"retired_versions": self.tm.retire(tid, reason=reason.strip(), actor=actor)}

    def purge(self, tid: str, confirm: str | None, actor: str) -> dict[str, Any]:
        if confirm != tid:
            raise ApiError(400, "confirmation_required", "pass ?confirm=<target_id> to purge")
        self.target(tid)
        return {"deleted_refs": self.tm.purge(tid, actor=actor)}

    # ---- index and matches ----
    def index(self) -> dict[str, Any]:
        from fingerprinter.p10system import P10System

        out: dict[str, Any] = {"status": P10System.connect(self.svc).status()}
        try:
            out["qdrant"] = self.qdrant_collections()
        except Exception as exc:  # noqa: BLE001 - the index panel must still render when Qdrant is down
            out["qdrant"] = {"error": f"{type(exc).__name__}: {exc}"[:200]}
        return out

    def qdrant_collections(self) -> list[dict[str, Any]]:
        import urllib.request

        s = self.svc.store.settings.index
        base = str(s.url).rstrip("/")
        key = getattr(s, "api_key", None)
        key = key.get_secret_value() if hasattr(key, "get_secret_value") else key

        def get(path: str) -> dict[str, Any]:
            req = urllib.request.Request(base + path, headers={"api-key": key} if key else {})
            with urllib.request.urlopen(req, timeout=5) as r:  # noqa: S310 - the configured index URL
                return json.loads(r.read())["result"]

        rows = []
        for c in get("/collections")["collections"]:
            r = get(f"/collections/{c['name']}")
            rows.append({"name": c["name"], **{k: r.get(k) for k in ("status", "points_count", "indexed_vectors_count", "segments_count")}})
        return rows

    def match_summary(self) -> dict[str, Any]:
        from fingerprinter.p10system import P10System

        s = P10System.connect(self.svc)
        out: dict[str, Any] = {}
        for r in s.tasks.all():
            k = f"{r['kind']}:{r['state']}"
            out[k] = out.get(k, 0) + 1
        out["unpublished"] = sum(1 for r in self.svc.db.stream("SELECT published_at FROM {ks}.matches") if r["published_at"] is None)
        return {"tasks": out, **UNCONFIRMED}

    def matches(self, target_id: str | None, content_id: str | None) -> dict[str, Any]:
        if content_id:
            rows = self.svc.db.rows("SELECT * FROM {ks}.matches WHERE content_id = ?", content_id)
        elif target_id:
            rows = self.svc.db.rows("SELECT * FROM {ks}.matches_by_target WHERE target_id = ? ALLOW FILTERING", target_id)
        else:
            raise ApiError(400, "bad_request", "give target_id or content_id")
        return {"items": [{**_clean(dict(r)), **UNCONFIRMED} for r in rows[:500]], "truncated": len(rows) > 500}


def route(ops: Ops, method: str, path: str, q: dict[str, list[str]], scopes: set[str], actor: str, body: Any) -> Any:  # noqa: PLR0911, PLR0912
    """`body` is a callable returning the parsed JSON (POST /retire) or the uploaded file Path (POST /targets)."""
    parts = [p for p in path.split("/") if p]
    if parts[:1] != ["v1"]:
        raise ApiError(404, "not_found", "unknown path")
    parts = parts[1:]
    write = method in ("POST", "DELETE")
    if write and "ops:write" not in scopes:
        raise ApiError(403, "forbidden", "this token cannot change anything (ops:write)")
    if "ops:read" not in scopes and not write:
        raise ApiError(403, "forbidden", "ops:read is required")
    if method == "GET":
        if parts == ["health"]:
            return {"ok": True, "service": "fingerprinter-ops"}
        if parts == ["targets"]:
            return ops.targets()
        if len(parts) == 2 and parts[0] == "targets":
            return ops.target(parts[1])
        if parts == ["index"]:
            return ops.index()
        if parts == ["matches", "summary"]:
            return ops.match_summary()
        if parts == ["matches"]:
            return ops.matches((q.get("target_id") or [None])[0], (q.get("content_id") or [None])[0])
    if method == "POST" and parts == ["targets"]:
        return ops.register(body("upload"), q, actor)
    if method == "POST" and len(parts) == 3 and parts[0] == "targets" and parts[2] == "retire":
        return ops.retire(parts[1], str((body("json") or {}).get("reason") or ""), actor)
    if method == "DELETE" and len(parts) == 2 and parts[0] == "targets":
        return ops.purge(parts[1], (q.get("confirm") or [None])[0], actor)
    raise ApiError(404, "not_found", "unknown endpoint")


def make_handler(ops: Ops, tokens: dict[str, dict[str, Any]], upload_dir: Path) -> type[BaseHTTPRequestHandler]:
    class H(BaseHTTPRequestHandler):
        server_version = "fingerprinter-ops"

        def log_message(self, *a: Any) -> None:  # no per-request lines (paths can carry titles)
            return

        def _send(self, code: int, doc: Any) -> None:
            raw = json.dumps(doc, default=str).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _handle(self, method: str) -> None:
            tmp: Path | None = None
            try:
                actor_name, scopes = authenticate(tokens, self.headers.get("Authorization"))
                u = urlparse(self.path)
                q = parse_qs(u.query)

                def body(kind: str) -> Any:
                    nonlocal tmp
                    n = int(self.headers.get("Content-Length") or 0)
                    if kind == "json":
                        return json.loads(self.rfile.read(min(n, 65536)) or b"{}")
                    if n <= 0 or n > MAX_UPLOAD:
                        raise ApiError(413 if n else 400, "bad_upload", f"upload must be 1..{MAX_UPLOAD} bytes")
                    fd, name = tempfile.mkstemp(dir=upload_dir, prefix="up-")
                    tmp = Path(name)
                    with os.fdopen(fd, "wb") as f:
                        left = n
                        while left:
                            chunk = self.rfile.read(min(1 << 20, left))
                            if not chunk:
                                raise ApiError(400, "bad_upload", "upload ended early")
                            f.write(chunk)
                            left -= len(chunk)
                    return tmp

                self._send(200, route(ops, method, u.path, q, scopes, f"cc:{actor_name}", body))
            except ApiError as e:
                self._send(e.status, {"error": {"code": e.code, "message": e.message}})
            except (ValueError, LookupError) as e:  # the manager's typed refusals
                self._send(409 if "exist" in str(e).lower() else 400, {"error": {"code": "refused", "message": str(e)[:300]}})
            except Exception as e:  # noqa: BLE001
                log.exception("ops request failed")
                self._send(500, {"error": {"code": "internal", "message": type(e).__name__}})
            finally:
                if tmp is not None:
                    tmp.unlink(missing_ok=True)

        def do_GET(self) -> None:  # noqa: N802
            self._handle("GET")

        def do_POST(self) -> None:  # noqa: N802
            self._handle("POST")

        def do_DELETE(self) -> None:  # noqa: N802
            self._handle("DELETE")

    return H


def serve(svc: Any, *, tokens_file: Path, host: str, port: int, tls_cert: Path | None, tls_key: Path | None) -> None:
    tokens = load_tokens(tokens_file)
    if not tokens:
        raise SystemExit("ops: the token file holds no consumer")
    # a film does not fit the container's small tmpfs: uploads go to the persistent scratch volume when there is one
    upload_dir = Path(os.environ.get("FP_OPS_UPLOAD_DIR") or os.environ.get("FINGERPRINTER_SCRATCH_DIR") or tempfile.gettempdir()) / "fp-ops-uploads"
    shutil.rmtree(upload_dir, ignore_errors=True)  # leftovers of a crash
    upload_dir.mkdir(parents=True, mode=0o700)
    srv = ThreadingHTTPServer((host, port), make_handler(Ops(svc), tokens, upload_dir))
    if tls_cert is not None:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.load_cert_chain(str(tls_cert), str(tls_key))
        srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    log.info("ops api listening on %s:%s tls=%s", host, port, tls_cert is not None)
    srv.serve_forever()
