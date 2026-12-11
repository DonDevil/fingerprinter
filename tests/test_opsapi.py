"""Operations API: authentication, scopes, routing, upload handling, refusals (no Scylla/Redis needed: the manager is a double)."""
from __future__ import annotations

import hashlib
import json
import threading
import urllib.error
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from fingerprinter import opsapi


class TM:
    def __init__(self) -> None:
        self.t: dict[str, dict] = {}
        self.registered: list[tuple] = []

    def list(self):
        return [{"target_id": k, "title": v["title"], "registered_envelope": "x", "audit": ["a"]} for k, v in self.t.items()]

    def show(self, tid):
        return {"target_id": tid, "versions": [{"version": 1}] if tid in self.t else []}

    def register(self, path, *, title, kind, aliases, release_year, target_id, actor):
        data = Path(path).read_bytes()  # the upload must still exist while the manager reads it
        tid = target_id or "tgt_1"
        self.t[tid] = {"title": title}
        self.registered.append((tid, title, kind, aliases, release_year, actor, len(data)))
        return SimpleNamespace(target_id=tid, version=1, __dict__={"target_id": tid, "version": 1})

    def retire(self, tid, *, reason, actor):
        return [1]

    def purge(self, tid, *, actor):
        self.t.pop(tid)
        return ["ref"]


def make(tmp_path):
    ops = object.__new__(opsapi.Ops)
    ops.tm = TM()
    ops.svc = SimpleNamespace(store=SimpleNamespace(audit=lambda *a: None))
    tokens = {"cc": {"sha256": hashlib.sha256(b"tok").hexdigest(), "scopes": ["ops:read", "ops:write"]},
              "ro": {"sha256": hashlib.sha256(b"rd").hexdigest(), "scopes": ["ops:read"]}}
    srv = opsapi.ThreadingHTTPServer(("127.0.0.1", 0), opsapi.make_handler(ops, tokens, tmp_path))
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return ops, srv


def call(srv, method, path, tok="tok", data=None):
    req = urllib.request.Request(f"http://127.0.0.1:{srv.server_port}{path}", method=method, data=data)
    if tok:
        req.add_header("Authorization", "Bearer " + tok)
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def test_auth_and_scopes(tmp_path):
    ops, srv = make(tmp_path)
    assert call(srv, "GET", "/v1/targets", tok=None)[0] == 401
    assert call(srv, "GET", "/v1/targets", tok="bad")[0] == 401
    assert call(srv, "GET", "/v1/targets", tok="rd")[0] == 200
    assert call(srv, "POST", "/v1/targets?title=x", tok="rd", data=b"abc")[0] == 403
    assert call(srv, "DELETE", "/v1/targets/a?confirm=a", tok="rd")[0] == 403
    srv.shutdown()


def test_register_list_show_retire_purge(tmp_path):
    ops, srv = make(tmp_path)
    code, r = call(srv, "POST", "/v1/targets?title=Big%20Film&release_year=2012&alias=BF&alias=Big", data=b"x" * 5000)
    assert code == 200 and r["target_id"] == "tgt_1"
    assert ops.tm.registered == [("tgt_1", "Big Film", "movie", ("BF", "Big"), 2012, "cc:cc", 5000)]
    assert list(tmp_path.iterdir()) == []  # the upload is removed afterwards
    code, r = call(srv, "GET", "/v1/targets")
    assert r["items"] == [{"target_id": "tgt_1", "title": "Big Film"}]  # envelopes and audit are never exposed
    assert call(srv, "GET", "/v1/targets/tgt_1")[0] == 200
    assert call(srv, "GET", "/v1/targets/nope")[0] == 404
    assert call(srv, "POST", "/v1/targets/tgt_1/retire", data=b"{}")[0] == 400  # a reason is required
    assert call(srv, "POST", "/v1/targets/tgt_1/retire", data=b'{"reason":"takedown"}') == (200, {"retired_versions": [1]})
    assert call(srv, "DELETE", "/v1/targets/tgt_1")[0] == 400  # purge needs the confirmation
    assert call(srv, "DELETE", "/v1/targets/tgt_1?confirm=other")[0] == 400
    assert call(srv, "DELETE", "/v1/targets/tgt_1?confirm=tgt_1")[0] == 200
    srv.shutdown()


def test_register_validation(tmp_path):
    ops, srv = make(tmp_path)
    assert call(srv, "POST", "/v1/targets", data=b"abc")[0] == 400  # no title
    assert call(srv, "POST", "/v1/targets?title=x&release_year=abc", data=b"abc")[0] == 400
    assert call(srv, "POST", "/v1/targets?title=x&target_id=../x", data=b"abc")[0] == 400
    assert call(srv, "POST", "/v1/targets?title=x", data=None)[0] in (400, 411)
    assert call(srv, "GET", "/v2/targets")[0] == 404
    assert list(tmp_path.iterdir()) == []
    srv.shutdown()


def test_matches_are_marked_unconfirmed(tmp_path):
    ops, srv = make(tmp_path)
    ops.svc.db = SimpleNamespace(rows=lambda q, v: [{"content_id": "c", "target_id": v, "envelope": "x"}])
    code, r = call(srv, "GET", "/v1/matches?target_id=t1")
    assert code == 200 and r["items"][0]["confidence"] == "unavailable" and r["items"][0]["publication"] == "held"
    assert "envelope" not in r["items"][0]
    assert call(srv, "GET", "/v1/matches")[0] == 400
    srv.shutdown()


def test_token_file(tmp_path):
    f = tmp_path / "t.json"
    f.write_text(json.dumps({"consumers": {"a": {"sha256": "ab", "scopes": []}, "b": "junk"}}))
    assert list(opsapi.load_tokens(f)) == ["a"]
