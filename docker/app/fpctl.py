#!/usr/bin/env python3
"""fpctl: the container entrypoint of the fingerprinter image.

The fingerprinter has no daemon of its own: every role is ``python -m fingerprinter <tool> <cmd>``.  This
program is the one thing the container runs.  It never contains fingerprinting logic; it

* ``run <role>[,<role>...]``   supervises the role process(es): signal forwarding, the exit-code policy of
                               docs/v2-encoder.md (75 restart, 70 restart only after a device check, 73/69/78
                               never a blind restart), a status file, and an HTTP status port (stdlib only);
* ``init``                     one-shot, idempotent bootstrap of a stack (migrate, runtime profile, default spec,
                               intake cursor, P10 tables/index) -- safe to run on every deploy;
* ``healthcheck``              the Docker HEALTHCHECK: prints ONE line of JSON (<= 3.5 KB) and exits 0/1.  Docker keeps
                               the last outputs of the healthcheck, so ``docker inspect`` (which the host agent can
                               already do, read-only) delivers the application status without any network path;
* ``status``                   the same document, pretty, for a human;
* ``cli ...``                  ``python -m fingerprinter ...`` with the container's environment (operator console).

Configuration: the fingerprinter's own ``FINGERPRINTER_*`` variables (see docs/docker.md) plus a few ``FP_*``
variables that only this file reads.  Secrets can be given as ``<NAME>_FILE`` (a path); the files written by Control
Center's ``spec.files`` live in ``/run/cc-inputs``.  Nothing secret is ever printed or served.
"""

from __future__ import annotations

import contextlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

SCHEMA = 1
PY = sys.executable

# role -> (argv after "python -m fingerprinter --json --operator X", kind)
ROLES: dict[str, list[str]] = {
    "intake": ["intake", "run"],
    "scheduler": ["scheduler", "run"],
    "encoder": ["encoder", "run"],  # + --device
    "reconciler": ["reconcile", "run"],
    "matcher": ["matcher", "run"],
    "matcher-reconcile": ["matcher", "reconcile"],
    "ops": ["ops", "serve"],  # Control Center's Targets page (token + TLS files in /run/cc-inputs; not part of any group)
    "v1-worker": [],  # python -m worker.main (the V1 Redis-streams worker); separate configuration
}
# `core` is the whole V2 ingestion path in one container (self-host); `full` adds the P10 matcher.
GROUPS = {
    "core": ["intake", "scheduler", "encoder", "reconciler"],
    "full": ["intake", "scheduler", "encoder", "reconciler", "matcher", "matcher-reconcile"],
}
# exit codes of `encoder run` (docs/v2-encoder.md): what the supervisor does with them
RESTART = {75: "controlled exit (single-item OOM, GPU lease lost or RSS limit): restarting"}
HOLD_RETRY = {73: "another process owns this host's GPU lease"}  # held, re-tried at a long interval
HOLD_FOREVER = {
    69: "CUDA or the model is unavailable: fix the environment (driver, GPU passthrough or the model files)",
    78: "runtime or golden-check refusal: the environment differs from the recorded runtime profile; fix it, do not retry blindly",
}
DEVICE_ERROR = 70

STATE_DIR = Path(os.environ.get("FP_STATE_DIR", "/tmp/fp-state"))  # noqa: S108 - tmpfs inside the container
STATE_FILE = STATE_DIR / "status.json"
INPUTS = Path("/run/cc-inputs")
STARTED = time.time()


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def _log(event: str, **kv: Any) -> None:
    print(json.dumps({"ts": round(time.time(), 3), "logger": "fpctl", "event": event, **kv}, default=str), flush=True)


# ---------------------------------------------------------------------------------------------------------------- environment
def load_file_secrets() -> None:
    """``X_FILE=/path`` -> ``X`` (the value is read, never logged).  Files from Control Center arrive in /run/cc-inputs.
    Empty ``FINGERPRINTER_*`` values are dropped: compose passes ``${VAR:-}`` for optional settings, and "" must mean "not set"."""
    for k, v in list(os.environ.items()):
        if v == "" and k.startswith("FINGERPRINTER_"):
            del os.environ[k]
    for k, v in list(os.environ.items()):
        if k.endswith("_FILE") and k[:-5] and k[:-5] not in os.environ and (k.startswith(("FINGERPRINTER_", "FP_", "REDIS_"))):
            try:
                os.environ[k[:-5]] = Path(v).read_text().strip()
            except OSError as exc:
                _log("secret_file_unreadable", var=k, error=type(exc).__name__)


def host_id() -> str:
    return os.environ.get("FINGERPRINTER_HOST_ID") or socket.gethostname()


def wanted_roles(arg: str | None) -> list[str]:
    raw = (arg or os.environ.get("FP_ROLES") or "").strip()
    if not raw:
        raise SystemExit("fpctl: no role given (use `run <role>` or FP_ROLES; roles: " + ", ".join([*ROLES, *GROUPS]) + ")")
    out: list[str] = []
    for r in [x.strip() for x in raw.split(",") if x.strip()]:
        for one in GROUPS.get(r, [r]):
            if one not in ROLES:
                raise SystemExit(f"fpctl: unknown role {one!r}; roles: {', '.join([*ROLES, *GROUPS])}")
            if one not in out:
                out.append(one)
    return out


def role_argv(role: str) -> list[str]:
    if role == "v1-worker":
        return [PY, "-m", "worker.main"]
    argv = [PY, "-m", "fingerprinter", "--json", "--operator", f"container:{host_id()}", *ROLES[role]]
    if role == "encoder":
        device = os.environ.get("FP_DEVICE") or os.environ.get("FINGERPRINTER_ENCODER__DEVICE") or "auto"
        argv += ["--device", device]
    return argv


# ---------------------------------------------------------------------------------------------------------------- dependencies
def backends() -> list[tuple[str, str, int]]:
    """(name, host, port) of what the roles need, from the same variables the fingerprinter reads."""
    out: list[tuple[str, str, int]] = []
    cps = os.environ.get("FINGERPRINTER_SCYLLA__CONTACT_POINTS", "127.0.0.1").split(",")
    out.append(("scylla", cps[0].strip(), _env_int("FINGERPRINTER_SCYLLA__PORT", 9042)))
    out.append(("redis", os.environ.get("FINGERPRINTER_REDIS__HOST", "127.0.0.1"), _env_int("FINGERPRINTER_REDIS__PORT", 6379)))
    ep = os.environ.get("FINGERPRINTER_MINIO__ENDPOINT", "127.0.0.1:9000")
    h, _, p = ep.rpartition(":")
    out.append(("minio", h or ep, int(p) if p.isdigit() else 9000))
    if os.environ.get("FP_REQUIRE_INDEX", "").lower() in ("1", "true", "yes") or "matcher" in os.environ.get("FP_ROLES", ""):
        m = re.match(r"^https?://([^:/]+)(?::(\d+))?", os.environ.get("FINGERPRINTER_INDEX__URL", "http://127.0.0.1:16333"))
        if m:
            out.append(("qdrant", m.group(1), int(m.group(2) or 6333)))
    return out


def wait_for_backends(timeout_s: float, roles: list[str] | None = None) -> list[dict[str, Any]]:
    wanted = backends()
    if roles is not None and "v1-worker" in roles and len(roles) == 1:
        u = os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
        m = re.match(r"^rediss?://(?:[^@]*@)?([^:/]+)(?::(\d+))?", u)
        wanted = [("redis", m.group(1), int(m.group(2) or 6379))] if m else []
    deadline, last = time.monotonic() + timeout_s, []
    while True:
        last = []
        for name, host, port in wanted:
            try:
                with socket.create_connection((host, port), timeout=3):
                    last.append({"name": name, "reachable": True})
            except OSError as exc:
                last.append({"name": name, "reachable": False, "error": type(exc).__name__})
        if all(x["reachable"] for x in last) or time.monotonic() > deadline:
            return last
        time.sleep(2)


# ---------------------------------------------------------------------------------------------------------------- state
class State:
    """Everything the status document says; written to STATE_FILE (the healthcheck reads it) and served over HTTP."""

    def __init__(self, roles: list[str]) -> None:
        self.lock = threading.Lock()
        self.wlock = threading.Lock()
        self.roles = roles
        self.state = "starting"  # starting | running | blocked | stopping | stopped
        self.reason: str | None = None
        self.children: dict[str, dict[str, Any]] = {r: {"role": r, "pid": None, "state": "starting", "exit_code": None, "metrics_port": None} for r in roles}
        self.last_exit: dict[str, Any] | None = None
        self.pipeline: dict[str, Any] | None = None
        self.deps: list[dict[str, Any]] = []

    def doc(self) -> dict[str, Any]:
        with self.lock:
            ok = self.state == "running" and all(c["state"] == "running" for c in self.children.values())
            d = {
                "schema": SCHEMA,
                "service": "fingerprinter",
                "ok": ok,
                "state": self.state,
                "reason": self.reason,
                "host_id": host_id(),
                "roles": self.roles,
                "image_revision": os.environ.get("FP_IMAGE_REVISION", "unknown"),
                "uptime_s": int(time.time() - STARTED),
                "ts": int(time.time()),
                "children": [dict(c) for c in self.children.values()],
                "last_exit": self.last_exit,
                "dependencies": self.deps,
                "device": device_summary(),
                "pipeline": self.pipeline,
            }
        return d

    def write(self) -> None:
        """Atomic replace; serialised because the ticker thread and the supervision loop both write."""
        d = self.doc()
        with self.wlock:
            STATE_DIR.mkdir(parents=True, exist_ok=True)
            tmp = STATE_FILE.with_suffix(".tmp")
            tmp.write_text(json.dumps(d, default=str))
            tmp.replace(STATE_FILE)


_DEVICE: dict[str, Any] | None = None


def device_summary() -> dict[str, Any]:
    """GPU facts without importing torch (this process stays small): the NVIDIA runtime exposes nvidia-smi only if the GPU was passed in."""
    global _DEVICE  # noqa: PLW0603
    if _DEVICE is not None and time.time() - _DEVICE["_at"] < 60:
        return {k: v for k, v in _DEVICE.items() if k != "_at"}
    d: dict[str, Any] = {"requested": os.environ.get("FP_DEVICE") or os.environ.get("FINGERPRINTER_ENCODER__DEVICE") or "auto"}
    try:
        out = subprocess.run(["nvidia-smi", "--query-gpu=name,memory.total,memory.used,utilization.gpu", "--format=csv,noheader,nounits"],  # noqa: S603, S607
                             capture_output=True, text=True, timeout=5, check=True).stdout.strip().splitlines()
        d["gpus"] = [dict(zip(("name", "memory_total_mib", "memory_used_mib", "utilization_pct"), [x.strip() for x in ln.split(",")], strict=False)) for ln in out]
    except (OSError, subprocess.SubprocessError):
        d["gpus"] = []
    _DEVICE = {**d, "_at": time.time()}
    return d


def read_state() -> dict[str, Any] | None:
    try:
        return json.loads(STATE_FILE.read_text())
    except (OSError, ValueError):
        return None


# ---------------------------------------------------------------------------------------------------------------- supervision
class Supervisor:
    def __init__(self, roles: list[str]) -> None:
        self.roles = roles
        self.st = State(roles)
        self.procs: dict[str, subprocess.Popen[bytes]] = {}
        self.stopping = threading.Event()
        self.base_metrics = _env_int("FP_METRICS_PORT", 9130)
        self.grace = float(os.environ.get("FP_STOP_GRACE_S", "75"))
        self.hold_retry_s = float(os.environ.get("FP_BLOCKED_RETRY_S", "300"))

    # -- children
    def spawn(self, i: int, role: str) -> None:
        env = dict(os.environ)
        port = self.base_metrics + i
        if role != "v1-worker":
            env["FINGERPRINTER_METRICS_PORT"] = str(port)
            env.setdefault("FINGERPRINTER_HOST_ID", host_id())
        argv = role_argv(role)
        p = subprocess.Popen(argv, env=env, start_new_session=False)  # noqa: S603 - fixed argv built above
        self.procs[role] = p
        with self.st.lock:
            self.st.children[role].update(pid=p.pid, state="running", exit_code=None, metrics_port=None if role == "v1-worker" else port, started_at=int(time.time()))
        _log("child_started", role=role, pid=p.pid)

    def terminate_all(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                with contextlib.suppress(ProcessLookupError):
                    p.send_signal(signal.SIGTERM)
        deadline = time.monotonic() + self.grace
        for p in self.procs.values():
            with contextlib.suppress(subprocess.TimeoutExpired):
                p.wait(timeout=max(0.1, deadline - time.monotonic()))
        for p in self.procs.values():
            if p.poll() is None:
                _log("child_killed_after_grace", pid=p.pid)
                p.kill()
                p.wait()

    def on_signal(self, signum: int, _frame: object) -> None:
        _log("signal", signum=signum)
        self.stopping.set()

    def device_ok(self) -> bool:
        """After exit 70: only restart if the device still answers a trivial CUDA operation."""
        code = ("import torch,sys; sys.exit(0 if torch.cuda.is_available() and "
                "float((torch.ones(8,device='cuda')*2).sum().item())==16.0 else 1)")
        try:
            return subprocess.run([PY, "-c", code], timeout=120, capture_output=True, check=False).returncode == 0  # noqa: S603
        except (OSError, subprocess.SubprocessError):
            return False

    def hold(self, code: int, why: str, *, retry: bool) -> int | None:
        """Stay alive and UNHEALTHY instead of crash-looping.  Returns None to re-spawn, or an exit code to leave."""
        with self.st.lock:
            self.st.state, self.st.reason = "blocked", f"exit {code}: {why}"
        self.st.write()
        _log("blocked", exit_code=code, reason=why, retry_in_s=self.hold_retry_s if retry else None)
        waited = 0.0
        while not self.stopping.is_set():
            time.sleep(1)
            waited += 1
            if retry and waited >= self.hold_retry_s:
                return None
        return 0

    def run(self) -> int:
        signal.signal(signal.SIGTERM, self.on_signal)
        signal.signal(signal.SIGINT, self.on_signal)
        wait_s = float(os.environ.get("FP_WAIT_BACKENDS_S", "120"))
        self.st.deps = wait_for_backends(wait_s, self.roles)
        down = [d["name"] for d in self.st.deps if not d["reachable"]]
        if down:
            _log("backends_unreachable", down=down)
            with self.st.lock:
                self.st.state, self.st.reason = "blocked", "unreachable at start: " + ", ".join(down)
            self.st.write()
            return 3  # docker's restart policy tries again; the reason stays in the logs and the status
        threading.Thread(target=self.ticker, daemon=True).start()
        for i, r in enumerate(self.roles):
            self.spawn(i, r)
        with self.st.lock:
            self.st.state, self.st.reason = "running", None
        self.st.write()
        while True:
            time.sleep(0.5)
            if self.stopping.is_set():
                with self.st.lock:
                    self.st.state = "stopping"
                self.st.write()
                self.terminate_all()
                with self.st.lock:
                    self.st.state = "stopped"
                self.st.write()
                return 0
            for i, role in enumerate(self.roles):
                p = self.procs[role]
                code = p.poll()
                if code is None:
                    continue
                rep = self.exit_report(role, code)
                with self.st.lock:
                    self.st.children[role].update(state="exited", exit_code=code)
                    self.st.last_exit = rep
                _log("child_exited", role=role, exit_code=code, report=rep)
                verdict = self.verdict(role, code)
                if verdict == "respawn":
                    self.spawn(i, role)
                    continue
                # anything else ends the container: take the siblings down gracefully and leave with the child's code
                self.stopping.set()
                self.terminate_all()
                with self.st.lock:
                    self.st.state = "stopped"
                    self.st.reason = f"{role} exited with {code}"
                self.st.write()
                return verdict if isinstance(verdict, int) else code

    def verdict(self, role: str, code: int) -> str | int:
        if code == 0:
            return 0
        if role == "encoder" and code in HOLD_FOREVER:
            self.hold(code, HOLD_FOREVER[code], retry=False)
            return code
        if role == "encoder" and code in HOLD_RETRY:
            return "respawn" if self.hold(code, HOLD_RETRY[code], retry=True) is None else code
        if role == "encoder" and code == DEVICE_ERROR:
            if self.device_ok():
                return code  # docker restarts the container; the device answered
            self.hold(code, "device error and the device does not answer a trivial CUDA operation: health-check the GPU", retry=False)
            return code
        return code

    def exit_report(self, role: str, code: int) -> dict[str, Any]:
        rep: dict[str, Any] = {"role": role, "exit_code": code, "at": int(time.time()), "meaning": {**RESTART, **HOLD_RETRY, **HOLD_FOREVER, DEVICE_ERROR: "device error"}.get(code)}
        scratch = Path(os.environ.get("FINGERPRINTER_SCRATCH_DIR", "var/scratch")) / "exit_reports.jsonl"
        try:
            lines = scratch.read_text().strip().splitlines()
            if lines:
                rep["encoder_report"] = json.loads(lines[-1])
        except (OSError, ValueError):
            pass
        return rep

    # -- background tick: state file + (optional) pipeline summary
    def ticker(self) -> None:
        interval = float(os.environ.get("FP_PIPELINE_STATUS_INTERVAL_S", "0") or 0)
        if os.environ.get("FP_PIPELINE_STATUS", "auto") == "auto" and interval == 0 and any(r in self.roles for r in ("intake", "reconciler")):
            interval = 60.0
        last_pipe = 0.0
        while True:
            if interval > 0 and time.monotonic() - last_pipe >= interval and self.st.state == "running":
                last_pipe = time.monotonic()
                self.st.pipeline = collect_pipeline()
            try:
                self.st.write()
            except OSError as exc:
                _log("state_write_failed", error=type(exc).__name__)
            time.sleep(5)


# ---------------------------------------------------------------------------------------------------------------- pipeline summary
MAX_FUNNEL_ROWS = 50_000

def collect_pipeline() -> dict[str, Any]:
    """Cheap, bounded read-only view of the pipeline (no table scans): intake cursor and gaps, queue depth, publisher holds, active spec, P10 index/capacity.
    Each part fails on its own; the whole thing is skipped (reason recorded) when the stores are unreachable."""
    out: dict[str, Any] = {"collected_at": int(time.time())}
    try:
        from fingerprinter.config import Settings
        from fingerprinter.services import Services

        svc = Services.connect(Settings.from_env(), role="status")
    except Exception as exc:  # noqa: BLE001 - never takes the supervisor down
        return {**out, "error": f"{type(exc).__name__}: {str(exc)[:200]}"}
    try:
        def part(name: str, fn: Any) -> None:
            try:
                out[name] = fn()
            except Exception as exc:  # noqa: BLE001
                out[name] = {"error": f"{type(exc).__name__}: {str(exc)[:160]}"}

        from fingerprinter.intake import Intake

        def intake() -> dict[str, Any]:
            st = Intake(svc.store, svc.requests).status()
            return {k: st[k] for k in ("initialized", "mode", "halt_reason", "lag_entries", "consumed_ordinal", "closed_gaps", "invalid_entries", "healthy")} | {"open_gaps": len(st["open_gaps"])}

        part("intake", intake)

        def funnel() -> dict[str, Any]:
            """Encode requests by state and failures by code (what `fpctl cli encode status` prints). One bounded pass over the request table, recomputed with the
            60 s pipeline refresh; at the scale of a test or a pilot that is cheap. Above ``MAX_FUNNEL_ROWS`` the counts are marked partial instead of reading on."""
            from collections import Counter

            rows, partial = [], False
            for r in svc.requests.all():
                if len(rows) >= MAX_FUNNEL_ROWS:
                    partial = True
                    break
                rows.append(r)
            return {"requests": dict(Counter(r["state"] for r in rows)), "failures": dict(Counter(r["last_failure"] for r in rows if r["state"] == "FAILED")),
                    "total": len(rows), "partial": partial}

        part("funnel", funnel)
        part("queue_depth", svc.coord.queue_depth)
        part("publisher", lambda: [{"stream": s["stream"], "held": s["held"], "reason": s["reason"]} for s in svc.pub.status()])
        def default_spec() -> dict[str, Any] | None:
            r = svc.store.role("default")
            return {"spec_digest": r["spec_digest"]} if r else None

        part("default_spec", default_spec)
        part("specs", lambda: [{"spec_digest": s["spec_digest"], "name": s["name"], "version": s["version"], "status": s["status"]} for s in svc.store.specs()])
        if os.environ.get("FP_ENABLE_MATCHER", "1").lower() in ("1", "true", "yes") or "matcher" in os.environ.get("FP_ROLES", ""):
            def p10() -> dict[str, Any]:
                from fingerprinter.p10system import P10System

                st = P10System.connect(svc).status()
                return {"capacity": st.get("capacity"), "specs": {sp: {role: {"active_generation": v[role]["active_generation"], "entries": v[role]["entries"]}
                                                                       for role in ("media", "target")} | {"recovery_open": v["recovery_open"], "recovery_unresolved": v["recovery_unresolved"]}
                                                                  for sp, v in st["specs"].items()}}

            part("matcher", p10)
    finally:
        with contextlib.suppress(Exception):
            svc.close()
    return out


# ---------------------------------------------------------------------------------------------------------------- HTTP status
def _scrape(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3) as r:  # noqa: S310 - loopback, fixed scheme
        return r.read(4_000_000).decode("utf-8", "replace")


def merged_metrics(doc: dict[str, Any]) -> str:
    """Child metrics (each child serves its own port) merged into one valid exposition: one HELP/TYPE per family, a ``role`` label on every sample."""
    seen_meta: set[str] = set()
    lines: list[str] = [
        "# HELP fpctl_up 1 when the container's state is running and every role process is up",
        "# TYPE fpctl_up gauge",
        f'fpctl_up{{host_id="{host_id()}"}} {1 if doc["ok"] else 0}',
        "# HELP fpctl_uptime_seconds Seconds since the supervisor started",
        "# TYPE fpctl_uptime_seconds gauge",
        f'fpctl_uptime_seconds{{host_id="{host_id()}"}} {doc["uptime_s"]}',
    ]
    for c in doc["children"]:
        lines.append(f'fpctl_child_up{{role="{c["role"]}"}} {1 if c["state"] == "running" else 0}')
        if not c.get("metrics_port") or c["state"] != "running":
            continue
        try:
            text = _scrape(c["metrics_port"])
        except (OSError, urllib.error.URLError):
            continue
        for ln in text.splitlines():
            if not ln:
                continue
            if ln.startswith("#"):
                key = " ".join(ln.split()[:3])
                if key in seen_meta:
                    continue
                seen_meta.add(key)
                lines.append(ln)
            else:
                name, _, rest = ln.partition(" ")
                if "{" in name:
                    name = name[:-1] + f',role="{c["role"]}"}}'
                else:
                    name = f'{name}{{role="{c["role"]}"}}'
                lines.append(f"{name} {rest}")
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    server_version = "fpctl"

    def log_message(self, *a: Any) -> None:  # silence per-request logging
        return

    def _send(self, code: int, body: str, ctype: str = "application/json") -> None:
        b = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(b)

    def _authorized(self) -> bool:
        token = os.environ.get("FP_STATUS_TOKEN", "")
        return not token or self.headers.get("Authorization") == f"Bearer {token}"

    def do_GET(self) -> None:  # noqa: N802
        doc = read_state() or {"ok": False, "state": "starting", "children": [], "uptime_s": 0}
        path = self.path.split("?")[0]
        if path in ("/healthz", "/livez"):
            self._send(200 if doc.get("ok") else 503, json.dumps({"ok": doc.get("ok"), "state": doc.get("state"), "reason": doc.get("reason")}))
        elif not self._authorized():
            self._send(401, '{"error":"unauthorized"}')
        elif path == "/status":
            self._send(200, json.dumps(doc, default=str))
        elif path == "/metrics":
            self._send(200, merged_metrics(doc), "text/plain; version=0.0.4")
        else:
            self._send(404, '{"error":"not found"}')


def serve_status(port: int) -> None:
    srv = ThreadingHTTPServer(("0.0.0.0", port), Handler)  # noqa: S104 - published to loopback by the compose files, never to the world
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    _log("status_server", port=port, auth="bearer" if os.environ.get("FP_STATUS_TOKEN") else "none")


# ---------------------------------------------------------------------------------------------------------------- commands
def cmd_run(argv: list[str]) -> int:
    load_file_secrets()
    roles = wanted_roles(argv[0] if argv else None)
    os.environ["FP_ROLES"] = ",".join(roles)
    port = _env_int("FP_STATUS_PORT", 9121)
    if port > 0:
        serve_status(port)
    _log("starting", roles=roles, host_id=host_id(), image_revision=os.environ.get("FP_IMAGE_REVISION", "unknown"))
    return Supervisor(roles).run()


def cmd_healthcheck(_argv: list[str]) -> int:
    doc = read_state()
    now = time.time()
    if doc is None:
        print(json.dumps({"schema": SCHEMA, "ok": False, "state": "starting", "reason": "no status yet"}))
        # the first seconds of a container are not a failure: Docker's start_period covers this
        return 1
    stale = now - doc.get("ts", 0) > 45
    ok = bool(doc.get("ok")) and not stale
    if stale:
        doc["reason"] = f"status file is {int(now - doc.get('ts', 0))} s old: the supervisor is not updating it"
    doc["ok"] = ok
    pipe = doc.get("pipeline")
    if isinstance(pipe, dict):  # keep the single line under Docker's 4 KB healthcheck output cap
        doc["pipeline"] = {k: v for k, v in pipe.items() if k in ("collected_at", "intake", "funnel", "queue_depth", "default_spec", "error")} | {"matcher_capacity": (pipe.get("matcher") or {}).get("capacity") if isinstance(pipe.get("matcher"), dict) else None}
    line = json.dumps(doc, separators=(",", ":"), default=str)
    while len(line) > 3500 and doc.get("pipeline"):
        doc["pipeline"] = None
        line = json.dumps(doc, separators=(",", ":"), default=str)
    print(line[:3900])
    return 0 if ok else 1


def cmd_status(_argv: list[str]) -> int:
    doc = read_state()
    print(json.dumps(doc or {"state": "no status file (is `fpctl run` running in this container?)"}, indent=2, default=str))
    return 0 if doc and doc.get("ok") else 1


def _cli(args: list[str], *, check: bool = False) -> subprocess.CompletedProcess[str]:
    return subprocess.run([PY, "-m", "fingerprinter", "--json", "--operator", f"container:{host_id()}", *args],  # noqa: S603
                          capture_output=True, text=True, timeout=1800, check=check)


def _json_or_none(text: str) -> Any:
    try:
        return json.loads(text)
    except ValueError:
        return None


def cmd_init(_argv: list[str]) -> int:
    """Idempotent bootstrap.  Every step reports `done` / `already` / `skipped` / `FAILED`; the first failure stops with exit 1."""
    load_file_secrets()
    steps: list[dict[str, Any]] = []

    def step(name: str, status: str, **kv: Any) -> None:
        steps.append({"step": name, "status": status, **kv})
        _log("init_step", step=name, status=status, **{k: v for k, v in kv.items() if k != "detail"})

    deps = wait_for_backends(float(os.environ.get("FP_WAIT_BACKENDS_S", "300")))
    if not all(d["reachable"] for d in deps):
        step("backends", "FAILED", detail=deps)
        print(json.dumps({"ok": False, "steps": steps}))
        return 1
    step("backends", "done")

    for _ in range(40):  # Scylla opens its port well before CQL answers: retry the first real connection
        r = _cli(["migrate"])
        if r.returncode == 0 or "Cannot connect" not in r.stderr + r.stdout and "NoHostAvailable" not in r.stderr and "cannot connect" not in r.stderr.lower():
            break
        time.sleep(5)
    if r.returncode != 0:
        step("migrate", "FAILED", detail=r.stderr[-400:])
        print(json.dumps({"ok": False, "steps": steps}))
        return 1
    step("migrate", "done")

    r = _cli(["runtime", "init-profile"])
    step("runtime_profile", "done" if r.returncode == 0 else "already", detail=(_json_or_none(r.stdout) or {}))

    if os.environ.get("FP_ADMIT_CUDA", "auto") != "0":
        have_cuda = subprocess.run([PY, "-c", "import sys,torch; sys.exit(0 if torch.cuda.is_available() else 1)"], capture_output=True, check=False).returncode == 0  # noqa: S603
        if have_cuda:
            r = _cli(["runtime", "admit-cuda"])
            step("admit_cuda", "done" if r.returncode == 0 else "FAILED", detail=(_json_or_none(r.stdout) or {}).get("min_cos"))
            if r.returncode != 0:
                print(json.dumps({"ok": False, "steps": steps}))
                return 1
        else:
            step("admit_cuda", "skipped", detail="no CUDA device in this container; a GPU encoder host runs `fpctl init` (or `fpctl cli runtime admit-cuda`) once with the GPU attached")

    spec = os.environ.get("FP_SPEC", "dinov2-seg/2")
    specs = _json_or_none(_cli(["spec", "list"]).stdout) or []
    default = next((s for s in specs if s.get("default")), None)
    if default is None:
        r = _cli(["spec", "add", "--builtin", spec])
        doc = _json_or_none(r.stdout) or {}
        digest = doc.get("spec_digest")
        if r.returncode != 0 or not digest:
            step("spec", "FAILED", detail=r.stderr[-400:])
            print(json.dumps({"ok": False, "steps": steps}))
            return 1
        r = _cli(["spec", "set-default", digest])
        step("spec", "done" if r.returncode == 0 else "FAILED", spec=spec, digest=digest)
        if r.returncode != 0:
            print(json.dumps({"ok": False, "steps": steps}))
            return 1
    else:
        digest = default["spec_digest"]
        step("spec", "already", digest=digest, spec_name=default.get("name"), spec_version=default.get("version"))

    mode = os.environ.get("FP_INTAKE_INIT", "from-start")
    st = _json_or_none(_cli(["intake", "status"]).stdout) or {}
    if st.get("initialized"):
        step("intake", "already", mode=st.get("mode"))
    elif mode == "skip":
        step("intake", "skipped", detail="FP_INTAKE_INIT=skip: initialise the intake cursor yourself (intake init)")
    else:
        extra = ["--from-start"] if mode == "from-start" else ["--from-now", "--reason", os.environ.get("FP_INTAKE_REASON", "container bootstrap: start from now")]
        r = _cli(["intake", "init", *extra])
        step("intake", "done" if r.returncode == 0 else "FAILED", mode=mode, detail=r.stderr[-300:] if r.returncode else None)
        if r.returncode != 0:
            print(json.dumps({"ok": False, "steps": steps}))
            return 1

    if os.environ.get("FP_ENABLE_MATCHER", "1").lower() in ("1", "true", "yes"):
        r = _cli(["matcher", "migrate"])
        step("matcher_migrate", "done" if r.returncode == 0 else "FAILED", detail=r.stderr[-300:] if r.returncode else None)
        if r.returncode != 0:
            print(json.dumps({"ok": False, "steps": steps}))
            return 1
        params = os.environ.get("FP_MATCH_PARAMS", "/app/benchmarks/p10-index/results/tune-eval.json")
        if Path(params).exists():
            r = _cli(["match", "params-register", "--version", "2.1", "--from", params])
            step("match_params", "done" if r.returncode == 0 else "already", detail=r.stderr[-200:] if r.returncode else None)
        else:
            step("match_params", "skipped", detail=f"{params} is not in the image; matching stays on its default parameters")
        if os.environ.get("FP_REQUIRE_INDEX", "1").lower() in ("1", "true", "yes"):
            r = _cli(["index", "init", "--spec", digest])
            step("index_init", "done" if r.returncode == 0 else "FAILED", detail=r.stderr[-400:] if r.returncode else None)
            if r.returncode != 0:
                print(json.dumps({"ok": False, "steps": steps}))
                return 1
            for role in ("target", "media"):  # target first (docs/p10-matcher.md 12.7); both are no-ops on an empty keyspace
                r = _cli(["index", "rebuild", "--spec", digest, "--role", role, "--promote"])
                step(f"index_rebuild_{role}", "done" if r.returncode == 0 else "FAILED", detail=r.stderr[-300:] if r.returncode else None)
    print(json.dumps({"ok": all(s["status"] != "FAILED" for s in steps), "steps": steps}, default=str))
    return 0 if all(s["status"] != "FAILED" for s in steps) else 1


def cmd_cli(argv: list[str]) -> int:
    load_file_secrets()
    return subprocess.call([PY, "-m", "fingerprinter", *argv])  # noqa: S603


def main() -> int:
    cmds = {"run": cmd_run, "init": cmd_init, "healthcheck": cmd_healthcheck, "status": cmd_status, "cli": cmd_cli}
    if len(sys.argv) < 2 or sys.argv[1] not in cmds:
        print(__doc__)
        return 64
    return cmds[sys.argv[1]](sys.argv[2:])


if __name__ == "__main__":
    raise SystemExit(main())
