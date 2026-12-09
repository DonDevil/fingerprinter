"""fpctl (docker/app/fpctl.py): the container supervisor's pure logic. No Docker, no backends, no torch.

The supervisor is exercised with real child processes (tiny Python one-liners standing in for the roles), because signal forwarding, exit-code policy
and the status file are process behaviour, not function behaviour.
"""
from __future__ import annotations

import importlib.util
import json
import os
import signal
import sys
import textwrap
import threading
import time
from pathlib import Path

import pytest

FPCTL = Path(__file__).resolve().parents[2] / "docker" / "app" / "fpctl.py"


@pytest.fixture
def fp(monkeypatch, tmp_path):
    spec = importlib.util.spec_from_file_location("fpctl_under_test", FPCTL)
    mod = importlib.util.module_from_spec(spec)
    monkeypatch.setenv("FP_STATE_DIR", str(tmp_path / "state"))
    for k in [k for k in os.environ if k.startswith(("FINGERPRINTER_", "FP_")) and k != "FP_STATE_DIR"]:
        monkeypatch.delenv(k)
    spec.loader.exec_module(mod)
    return mod


def test_roles_groups_and_unknown_roles(fp):
    assert fp.wanted_roles("encoder") == ["encoder"]
    assert fp.wanted_roles("core") == ["intake", "scheduler", "encoder", "reconciler"]
    assert fp.wanted_roles("full")[-2:] == ["matcher", "matcher-reconcile"]
    assert fp.wanted_roles("encoder,core") == ["encoder", "intake", "scheduler", "reconciler"]  # de-duplicated, order kept
    with pytest.raises(SystemExit, match="unknown role"):
        fp.wanted_roles("encoder,flux-capacitor")
    with pytest.raises(SystemExit, match="no role"):
        fp.wanted_roles(None)


def test_role_commands_are_the_documented_cli(fp, monkeypatch):
    monkeypatch.setenv("FINGERPRINTER_HOST_ID", "gpu-box")
    base = [fp.PY, "-m", "fingerprinter", "--json", "--operator", "container:gpu-box"]
    assert fp.role_argv("intake") == [*base, "intake", "run"]
    assert fp.role_argv("scheduler") == [*base, "scheduler", "run"]
    assert fp.role_argv("reconciler") == [*base, "reconcile", "run"]
    assert fp.role_argv("matcher") == [*base, "matcher", "run"]
    assert fp.role_argv("matcher-reconcile") == [*base, "matcher", "reconcile"]
    assert fp.role_argv("encoder") == [*base, "encoder", "run", "--device", "auto"]
    monkeypatch.setenv("FP_DEVICE", "cuda")
    assert fp.role_argv("encoder")[-2:] == ["--device", "cuda"]
    assert fp.role_argv("v1-worker") == [fp.PY, "-m", "worker.main"]


def test_empty_settings_are_dropped_and_file_secrets_are_read(fp, monkeypatch, tmp_path):
    secret = tmp_path / "pw"
    secret.write_text("s3cret-value\n")
    monkeypatch.setenv("FINGERPRINTER_SCYLLA__USERNAME", "")
    monkeypatch.setenv("FINGERPRINTER_REDIS__PASSWORD_FILE", str(secret))
    fp.load_file_secrets()
    assert "FINGERPRINTER_SCYLLA__USERNAME" not in os.environ  # "" must mean "not set", or the unauthenticated default would break
    assert os.environ["FINGERPRINTER_REDIS__PASSWORD"] == "s3cret-value"


def test_backends_come_from_the_fingerprinters_own_variables(fp, monkeypatch):
    monkeypatch.setenv("FINGERPRINTER_SCYLLA__CONTACT_POINTS", "10.0.0.6,10.0.0.7")
    monkeypatch.setenv("FINGERPRINTER_REDIS__HOST", "10.0.0.5")
    monkeypatch.setenv("FINGERPRINTER_MINIO__ENDPOINT", "10.0.0.8:9100")
    monkeypatch.setenv("FP_ROLES", "matcher")
    monkeypatch.setenv("FINGERPRINTER_INDEX__URL", "http://10.0.0.9:6333")
    assert fp.backends() == [("scylla", "10.0.0.6", 9042), ("redis", "10.0.0.5", 6379), ("minio", "10.0.0.8", 9100), ("qdrant", "10.0.0.9", 6333)]
    monkeypatch.setenv("FP_ROLES", "encoder")
    assert "qdrant" not in [b[0] for b in fp.backends()]  # an encoder-only host needs no index


def test_healthcheck_line_is_one_json_line_under_the_docker_cap_and_fails_when_stale(fp, capsys):
    st = fp.State(["encoder"])
    st.state = "running"
    st.children["encoder"].update(state="running", pid=7)
    st.pipeline = {"collected_at": 1, "intake": {"x": "y" * 9000}, "queue_depth": 3}  # far too big for a healthcheck line
    st.write()
    assert fp.cmd_healthcheck([]) == 0
    line = capsys.readouterr().out.strip()
    assert "\n" not in line and len(line) < 4000 and json.loads(line)["ok"] is True
    doc = json.loads(fp.STATE_FILE.read_text())
    doc["ts"] -= 120  # the supervisor stopped updating the file
    fp.STATE_FILE.write_text(json.dumps(doc))
    assert fp.cmd_healthcheck([]) == 1
    out = json.loads(capsys.readouterr().out)
    assert out["ok"] is False and "not updating" in out["reason"]


def test_healthcheck_without_a_status_file_is_a_failure_not_a_crash(fp, capsys):
    assert fp.cmd_healthcheck([]) == 1 and json.loads(capsys.readouterr().out)["state"] == "starting"


def test_metrics_of_several_roles_merge_into_one_valid_exposition(fp, monkeypatch):
    pages = {9120: "# HELP fingerprinter_claims_total c\n# TYPE fingerprinter_claims_total counter\nfingerprinter_claims_total 4\n",
             9121: "# HELP fingerprinter_claims_total c\n# TYPE fingerprinter_claims_total counter\nfingerprinter_encodes_total{outcome=\"ok\"} 2\n"}
    monkeypatch.setattr(fp, "_scrape", lambda port: pages[port])
    doc = {"ok": True, "uptime_s": 5, "children": [{"role": "intake", "state": "running", "metrics_port": 9120}, {"role": "encoder", "state": "running", "metrics_port": 9121}]}
    text = fp.merged_metrics(doc)
    assert text.count("# TYPE fingerprinter_claims_total") == 1  # one family header even though two children expose it
    assert 'fingerprinter_claims_total{role="intake"} 4' in text and 'fingerprinter_encodes_total{outcome="ok",role="encoder"} 2' in text
    assert 'fpctl_child_up{role="encoder"} 1' in text and "fpctl_up" in text


# --- the supervisor with real children ----------------------------------------------------------------------------------------------------
def _supervisor(fp, monkeypatch, tmp_path, scripts: dict[str, str], roles=None):
    """A Supervisor whose roles run the given Python snippets instead of the fingerprinter."""
    monkeypatch.setenv("FP_WAIT_BACKENDS_S", "0")
    monkeypatch.setattr(fp, "wait_for_backends", lambda *a, **k: [{"name": "x", "reachable": True}])
    monkeypatch.setattr(fp, "role_argv", lambda role: [sys.executable, "-c", textwrap.dedent(scripts[role])])
    monkeypatch.setattr(fp, "collect_pipeline", lambda: {"collected_at": 1})
    monkeypatch.setenv("FINGERPRINTER_SCRATCH_DIR", str(tmp_path / "scratch"))
    return fp.Supervisor(roles or list(scripts))


def _run_in_thread(sup):
    box = {}
    t = threading.Thread(target=lambda: box.setdefault("code", sup.run()), daemon=True)
    t.start()
    return t, box


def test_a_controlled_exit_75_leaves_the_container_with_75_so_docker_restarts_it(fp, monkeypatch, tmp_path):
    sup = _supervisor(fp, monkeypatch, tmp_path, {"encoder": "import sys; sys.exit(75)"})
    monkeypatch.setattr(fp.signal, "signal", lambda *a: None)
    assert sup.run() == 75
    assert sup.st.last_exit["exit_code"] == 75 and "controlled" in sup.st.last_exit["meaning"]


def test_exit_78_holds_the_container_alive_and_unhealthy_instead_of_crash_looping(fp, monkeypatch, tmp_path):
    sup = _supervisor(fp, monkeypatch, tmp_path, {"encoder": "import sys; sys.exit(78)"})
    monkeypatch.setattr(fp.signal, "signal", lambda *a: None)
    t, box = _run_in_thread(sup)
    deadline = time.time() + 15
    while sup.st.state != "blocked" and time.time() < deadline:
        time.sleep(0.2)
    assert sup.st.state == "blocked" and "78" in sup.st.reason and "runtime" in sup.st.reason
    assert t.is_alive() and sup.st.doc()["ok"] is False  # held, not exited: the reason stays visible in the status and the health check
    sup.stopping.set()
    t.join(10)
    assert box["code"] == 78


def test_sigterm_reaches_every_child_and_the_container_exits_cleanly(fp, monkeypatch, tmp_path):
    marker = tmp_path / "got-term"
    child = f"""
        import signal, time, pathlib
        signal.signal(signal.SIGTERM, lambda *a: (pathlib.Path({str(marker)!r}).write_text('x'), exit(0)))
        time.sleep(60)
    """
    sup = _supervisor(fp, monkeypatch, tmp_path, {"intake": child, "scheduler": "import time; time.sleep(60)"})
    monkeypatch.setattr(fp.signal, "signal", lambda *a: None)
    t, box = _run_in_thread(sup)
    deadline = time.time() + 15
    while sup.st.state != "running" and time.time() < deadline:
        time.sleep(0.1)
    time.sleep(0.5)
    sup.on_signal(signal.SIGTERM, None)
    t.join(20)
    assert box.get("code") == 0 and marker.exists() and sup.st.state == "stopped"
    assert all(p.poll() is not None for p in sup.procs.values())


def test_when_one_role_dies_the_others_are_taken_down_with_its_exit_code(fp, monkeypatch, tmp_path):
    sup = _supervisor(fp, monkeypatch, tmp_path, {"intake": "import time; time.sleep(60)", "reconciler": "import sys, time; time.sleep(0.5); sys.exit(3)"})
    monkeypatch.setattr(fp.signal, "signal", lambda *a: None)
    sup.grace = 5
    assert sup.run() == 3
    assert all(p.poll() is not None for p in sup.procs.values())


def test_unreachable_backends_at_start_exit_3_with_the_reason_in_the_status(fp, monkeypatch, tmp_path):
    sup = _supervisor(fp, monkeypatch, tmp_path, {"encoder": "pass"})
    monkeypatch.setattr(fp, "wait_for_backends", lambda *a, **k: [{"name": "scylla", "reachable": False}, {"name": "redis", "reachable": True}])
    monkeypatch.setattr(fp.signal, "signal", lambda *a: None)
    assert sup.run() == 3
    assert sup.st.state == "blocked" and "scylla" in sup.st.reason


def test_the_status_server_serves_health_status_and_metrics_and_honours_the_token(fp, monkeypatch, tmp_path):
    import urllib.error
    import urllib.request

    st = fp.State(["encoder"])
    st.state = "running"
    st.children["encoder"].update(state="running", pid=1)
    st.write()
    monkeypatch.setenv("FP_STATUS_TOKEN", "tok-123")
    from http.server import ThreadingHTTPServer

    srv = ThreadingHTTPServer(("127.0.0.1", 0), fp.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    try:
        assert json.load(urllib.request.urlopen(base + "/healthz"))["ok"] is True  # liveness never needs the token
        with pytest.raises(urllib.error.HTTPError) as e:
            urllib.request.urlopen(base + "/status")
        assert e.value.code == 401
        req = urllib.request.Request(base + "/status", headers={"Authorization": "Bearer tok-123"})
        assert json.load(urllib.request.urlopen(req))["roles"] == ["encoder"]
        req = urllib.request.Request(base + "/metrics", headers={"Authorization": "Bearer tok-123"})
        assert b"fpctl_up" in urllib.request.urlopen(req).read()
    finally:
        srv.shutdown()


def test_pipeline_funnel_counts_requests_by_state_and_failure_code(fp, monkeypatch):
    import types

    rows = [{"state": "READY", "last_failure": None}] * 5 + [{"state": "FAILED", "last_failure": "source_forbidden"}] * 2 + [{"state": "IN_PROGRESS", "last_failure": None}]
    svc = types.SimpleNamespace(requests=types.SimpleNamespace(all=lambda: iter(rows)), coord=types.SimpleNamespace(queue_depth=lambda: 3), store=types.SimpleNamespace(),
                                pub=types.SimpleNamespace(status=lambda: []), close=lambda: None)
    import fingerprinter.services as services

    monkeypatch.setattr(services.Services, "connect", classmethod(lambda cls, *a, **k: svc))
    monkeypatch.setenv("FP_ENABLE_MATCHER", "0")
    out = fp.collect_pipeline()
    assert out["funnel"] == {"requests": {"READY": 5, "FAILED": 2, "IN_PROGRESS": 1}, "failures": {"source_forbidden": 2}, "total": 8, "partial": False}
    assert out["queue_depth"] == 3
    monkeypatch.setattr(fp, "MAX_FUNNEL_ROWS", 4)
    assert fp.collect_pipeline()["funnel"]["partial"] is True and fp.collect_pipeline()["funnel"]["total"] == 4


def test_healthcheck_carries_the_funnel_to_the_host_agent(fp, capsys):
    """The funnel is what Control Center's fingerprinter card shows; the healthcheck line keeps a fixed set of pipeline keys, so it must be in it."""
    st = fp.State(["encoder"])
    st.state = "running"
    st.children["encoder"].update(state="running", pid=7)
    st.pipeline = {"collected_at": 1, "intake": {}, "queue_depth": 0, "funnel": {"requests": {"READY": 2}, "failures": {}, "total": 2, "partial": False}}
    st.write()
    assert fp.cmd_healthcheck([]) == 0
    assert json.loads(capsys.readouterr().out)["pipeline"]["funnel"]["total"] == 2
