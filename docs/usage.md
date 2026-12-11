# Usage

Practical, verified workflows for running and exercising the fingerprinter.
For flag/environment-variable reference, see the tables below and
`worker/main.py`. For what each piece actually does, see
`docs/architecture/system-architecture.md`.

## Start a worker

The only production entrypoint is:

```bash
python -m worker.main
```

All configuration is via environment variables — there is no CLI flag
parser. `worker/main.py` reads them once at startup
(`WorkerConfig.from_env`), validates them, and exits non-zero with a
structured `worker_fatal_error` log line if anything is invalid.

### Environment variables

| Variable | Purpose | Default | Required |
| --- | --- | --- | --- |
| `REDIS_URL` | Redis connection URL (`redis://`, `rediss://`, or `unix://`) | `redis://localhost:6379/0` | No |
| `WORKER_CONSUMER_NAME` | Redis Streams consumer name for this process | `worker-{hostname}-{pid}-{thread_id}` | No |
| `WORKER_LEASE_MS` | How long a claimed job may go unacked before another worker may `XAUTOCLAIM` it | `30000` | No |
| `WORKER_BLOCK_MS` | How long `XREADGROUP` blocks waiting for a new job before looping again | `5000` | No |
| `WORKER_RECLAIM_INTERVAL_MS` | How often the run loop checks for stale (reclaimable) entries | `WORKER_LEASE_MS`'s value | No |
| `WORKER_MAX_ATTEMPTS` | Accepted for configuration-surface parity only — **has no effect**. `max_attempts` is a per-job field set by the producer at submission time, not a worker setting. If set, the worker logs a warning at startup. | unset | No |
| `EMBEDDING_DEVICE` | `auto`, `cpu`, or `cuda` | `auto` | No |
| `TORCH_NUM_THREADS` | Torch intra-op thread pool size for this process | `1` | No |
| `TARGET_CACHE_PATH` | Host-local directory for the (non-shared) embedding cache | `./target_cache` | No |
| `SHARED_ARTIFACT_STORE_PATH` | Path to a **genuinely shared mount** enabling the multi-host-safe target cache backend. Unset = host-local only. | unset | No |
| `MEDIA_MAX_BYTES` | Max bytes accepted for one acquired media file | `104857600` (100 MiB) | No |
| `WORKER_OBSERVABILITY_INTERVAL_MS` | Interval between periodic `worker_health` log summaries | `60000` | No |
| `WORKER_RUN_OUTPUT` | Path to write a machine-readable run record (and `<path>.marker` at startup) | unset (no run record written) | No |
| `WORKER_LOG_LEVEL` | Terminal output log intensity level. `INFO`, `DEBUG`. | `INFO` | No |
| 'WORKER_LOG_FORMAT | Terminal output log format. `auto`, `json`, `human`. | `auto` | No |
Notes:

- `TORCH_NUM_THREADS` defaults to `1`, not "however many cores this host
  has." This is deliberate: Phase 11 benchmarking measured a ~15x
  throughput collapse from oversubscribing a host's cores when running
  multiple worker *processes* per host, each left at torch's own
  physical-core-count default. A lone worker on an otherwise-idle host
  pays a real cost for this safe default (measured ~3.6x slower per job
  than 6 threads) — if you know exactly one worker process will run on a
  host, override it explicitly. See `worker/main.py`'s module docstring
  and `docs/architecture/phase-11-performance-benchmarks.md`.
- `SHARED_ARTIFACT_STORE_PATH` and `REDIS_URL` are independent
  infrastructure dependencies — setting one does not imply or configure
  the other. See `docs/architecture/system-architecture.md`, §6.
- `REDIS_URL` credentials are stripped before ever reaching a log line
  (`worker/main.py`'s `_redact_redis_url`) — safe to include a password in
  the URL.

### Example: small local worker

```bash
source .venv/bin/activate
export REDIS_URL=redis://localhost:6379/0
export TARGET_CACHE_PATH=./target_cache
export WORKER_RUN_OUTPUT=./worker_run.json
python -m worker.main
```

Stop it with `Ctrl-C` (`SIGINT`) or `SIGTERM` — both request the same
graceful shutdown: finish the run loop's current blocking read, then
exit. Neither ever force-aborts an in-flight job.

### Example: multiple worker processes on one host

```bash
export TORCH_NUM_THREADS=1      # keep this — see note above
for i in 1 2 3 4; do
    WORKER_CONSUMER_NAME="worker-$i" python -m worker.main &
done
wait
```

## Manage targets

There is no environment variable for the target film — `WorkerConfig.from_env`
(see the table above) is infra/tuning only, and a worker process is
target-agnostic: it just processes whatever jobs arrive on the Redis stream.
The target film is specified in two separate steps instead:

1. Register the target movie once per `(target_id, target_version)` via
   `python -m target.cli add`, below.
2. Reference that `target_id`/`target_version` on each job you submit (see
   "Submit a synthetic/test job" below) — this is what tells a given job
   which registered target to match its candidate against.

Before any job can match, the target it's being checked against must be
registered. The operator-facing entrypoint is a thin CLI over
`target.service.TargetService`:

```bash
python -m target.cli add /path/to/target_movie.mp4 --id movie-123 --version v1
python -m target.cli list
python -m target.cli get movie-123 --version v1
python -m target.cli update-metadata movie-123 --version v1 --set genre=action --unset old_tag
python -m target.cli delete movie-123 --version v1
python -m target.cli build movie-123 --version v1
```

Every subcommand accepts `--json` for machine-readable output instead of
the human-readable default. Exit codes: `0` success, `1` a target-lifecycle
error (invalid `--id`/`--version`, missing/unreadable media, the identity
already exists with different content, target not found, ...), `2` a bad
command line (argparse's own usage-error exit).

`add` is **idempotent** for identical content: registering the same
`(target_id, target_version)` again with byte-identical media is a safe
no-op retry. Registering it again with *different* content raises an error
instead of silently swapping what the target refers to — to publish new
content, register it under a new `target_version`
(`python -m target.cli add new_movie.mp4 --id movie-123 --version v2`); to
change only metadata, use `update-metadata`.

**Important:** this CLI must be run with the same `REDIS_URL` /
`TARGET_CACHE_PATH` / `SHARED_ARTIFACT_STORE_PATH` configuration as the
worker fleet it manages targets for (see the environment variable table
above) — `add`/`delete` publish/remove cache and shared-media artifacts at
whatever paths this process is wired to, and a mismatched configuration
means a worker won't see what the CLI just did (or `delete` will clean up a
cache directory no worker is actually reading from).

Segment embeddings are **not** computed at registration time — by default
they are built lazily, cache-first, on the first job that needs this
`(target_id, target_version)` (see `docs/architecture/system-
architecture.md`, §5, "Target registry and cache"). For anything but a
short target file, build it explicitly instead — see the next section.

### Building target embeddings eagerly

```bash
python -m target.cli build movie-123 --version v1
python -m target.cli build movie-123 --version v1 --json
```

Runs the target's segment-embedding build now, under operator control,
instead of leaving it to happen on whatever job claims this target first.
This is the same cache-first, lock-guarded
`TargetRegistry.get_or_build_segment_embedding` call a worker makes
lazily — `build` does not add a second mechanism, it only lets you run
that call ahead of time (see `docs/architecture/target-eager-build-
implementation.md` for the full design/implementation record).

**Why this matters:** the segment-embedding build decodes the target's
*entire* duration via `ffmpeg`. Runtime worker processing (both a job's
candidate embedding and any lazy target build-on-miss) stays bounded by
the fixed `embedding.frames.DEFAULT_SEGMENT_FFMPEG_TIMEOUT_S` (300s), so
if the *first* job against a target is what triggers its build, a
long target (a full-length movie, say) can exceed that timeout and fail
the job with a media/timeout error, leaving the target cache empty so
every subsequent job repeats the same failure. `target.cli build` is the
one exception: it is an explicit, operator-controlled preprocessing step,
so it runs `ffmpeg` with **no subprocess timeout at all** — a full-length
target is allowed to take as long as it actually takes to decode. Run
`build` once, after `add` and before submitting real jobs, so the target
is fully built (how ever long that takes) at a time of your choosing,
instead of inside a live job.

Unlike `add`/`list`/`get`/`update-metadata`/`delete`, `build` needs the
embedding engine, not just `TargetService` — so it also honors
`EMBEDDING_DEVICE` and `TORCH_NUM_THREADS` (same names, same defaults as
`worker/main.py`, see the environment variable table above), on top of
`REDIS_URL` / `TARGET_CACHE_PATH` / `SHARED_ARTIFACT_STORE_PATH`. It is the
only subcommand that loads the DINOv2 model — every other subcommand stays
free of the torch/transformers/numpy/Pillow dependency chain
(`tests/test_embedding_lazy_import.py`).

**Idempotent, safe to run again:** if a compatible segment embedding
already exists for this exact `(target_id, target_version, content_sha256,
model/preprocessing/sampling config)`, `build` reports `already_built` and
does not touch the model, ffmpeg, or the build lock. There is no
`--force`/rebuild flag — re-running `build` after registering new content
under the same `target_version` is not a supported operation in the first
place (see "`add` is idempotent...", above); to replace a target's media,
register a new `target_version` and `build` that.

Exit codes: `0` success (built or already built), `1` a clear, typed
failure — target not found, unusable/undecodable media
(`UnsupportedMediaError` — never a timeout here, since `build` imposes no
ffmpeg subprocess timeout), a transient inference error
(`InferenceError`, e.g. a momentary OOM — safe to retry), the shared
artifact store being unreachable, or another build already in progress for
this exact target that didn't finish within the poll budget
(`TimeoutError`) — and `2` for a bad command line. A failed build never
leaves a partial or corrupt cache entry behind (the cache write itself is
atomic) and is always safe to retry.

### Deleting a target

`delete` removes the target's own registry record, its target-exclusive
embedding/segment caches, and — only if no other `target_id`/`target_version`
still shares the same content — the underlying shared media blob. It does
**not** touch historical results, and it does **not** check for queued or
in-flight jobs: a job that reaches a since-deleted target fails the same
way a job against a never-registered target already does (a loud,
immediate `PermanentFailure`, not a silent bad match). Delete targets you
know have no jobs genuinely in flight against them if you want to avoid
that failure.

### Bringing an existing Redis instance up to date

`fingerprint:target:index` (what `list`/`get` read) does not exist on a
Redis instance that predates this CLI. Run the one-time, additive migration
once against it:

```bash
python -m target.cli reindex --dry-run   # preview what would be added
python -m target.cli reindex             # actually populate the index
```

Safe to run against an already-migrated instance (finds nothing new) and
never deletes or modifies any existing target record, embedding, cache
entry, job, or result.

### Direct `TargetRegistry`/`TargetService` use (advanced)

The CLI is a thin wrapper over `target.service.TargetService`, which is
itself a thin wrapper over `target.registry.TargetRegistry` — either is a
plain Python API for a caller that isn't a human at a terminal (e.g. a
future HTTP layer):

```python
from redis import Redis
from target.cache import FilesystemEmbeddingCache
from target.registry import TargetRegistry
from target.segment_cache import FilesystemSegmentEmbeddingCache
from target.service import TargetService

redis_client = Redis.from_url("redis://localhost:6379/0", decode_responses=True)
registry = TargetRegistry(
    redis_client,
    FilesystemEmbeddingCache("./target_cache/pooled"),
    FilesystemSegmentEmbeddingCache("./target_cache/segments"),
)
service = TargetService(registry)

record = service.create_target(
    target_id="movie-123",
    target_version="v1",
    media_path="/path/to/target_movie.mp4",
)
print(record.content_sha256)
```

## Submit a synthetic/test job

Recommended order for anything but a trivially short target: `target.cli
add`, then `target.cli build` (see "Building target embeddings eagerly"
above), then submit jobs — so a slow or timeout-prone first build is
caught before any job depends on it, not discovered by a job failing.

The repository has no standalone job-submission CLI; `work_queue.producer.
JobProducer` (bare) and `integration.submission.FingerprintJobSubmitter`
(idempotent, backpressure-aware — the one a real producer should use) are
both plain Python APIs. To exercise the full pipeline end to end locally:

```bash
# 1. Serve a candidate video file over loopback HTTP
cd /path/to/some/dir/with/a/video.mp4
python -m http.server 8123 &
```

```python
# 2. Submit a job against the target registered above
from redis import Redis
from integration.candidate import FingerprintCandidate
from integration.submission import FingerprintJobSubmitter

redis_client = Redis.from_url("redis://localhost:6379/0", decode_responses=True)
submitter = FingerprintJobSubmitter(redis_client)

result = submitter.submit(FingerprintCandidate(
    candidate_url="http://127.0.0.1:8123/video.mp4",
    media_evidence_id="test-evidence-1",
    media_type="video",
    source_domain="127.0.0.1",
    target_id="movie-123",
    target_version="v1",
))
print(result)  # SubmissionResult(outcome=<SubmissionOutcome.ENQUEUED: 'enqueued'>, ...)
```

```bash
# 3. Run a worker to process it (see "Start a worker" above)
python -m worker.main
```

Note: `acquisition/ssrf_guard.py` rejects loopback/private addresses by
default (see `docs/architecture/system-architecture.md`, §7) — a
candidate URL pointed at `127.0.0.1` will be **rejected in production
mode**. This is intentional and correct; it is exactly what the SSRF
protection is for. Use `MediaAcquirer(allow_private_networks=True)` only
in a test/dev script, never in `worker/main.py`'s wiring — which does not
expose this as configurable, on purpose.

## Inspect Redis stream/job state

```bash
redis-cli XLEN fingerprint:jobs:stream:default
redis-cli XINFO GROUPS fingerprint:jobs:stream:default
redis-cli XINFO CONSUMERS fingerprint:jobs:stream:default fingerprinter-workers
redis-cli XPENDING fingerprint:jobs:stream:default fingerprinter-workers

redis-cli HGETALL fingerprint:job:<job_id>:state
redis-cli HGETALL fingerprint:result:<job_id>
redis-cli XRANGE fingerprint:results:stream:default - +

redis-cli ZRANGE fingerprint:retry:delayed:default 0 -1 WITHSCORES
```

Or from Python, via `integration.outcome.resolve_outcome()` for a
higher-level "what happened to this job" read than raw `HGETALL`.

## Run tests

```bash
source .venv/bin/activate
python -m pytest -q
```

Requires a reachable Redis (`redis://localhost:6379/15` by default,
override with `FINGERPRINTER_TEST_REDIS_URL`) and the DINOv2 model
weights cached locally (see `docs/installation.md`). The suite flushes
its Redis DB (15) before and after each test — never point
`FINGERPRINTER_TEST_REDIS_URL` at a database with real data in it.

Run one file or one test:

```bash
python -m pytest tests/test_crash_recovery.py -q
python -m pytest tests/test_worker_main.py::test_config_validation_error_exits_nonzero -q
```

Current baseline on this repository: **369 passed, 0 failed** (see
`docs/development.md` for the exact run this is drawn from).

## Run a controlled pipeline test / benchmark

`benchmarks/` contains real end-to-end pipeline exercises (not pytest —
run as modules, produce JSON results under `benchmarks/results/`). These
load the real DINOv2 model and run real inference — they are
**meaningfully more expensive than the test suite** (multiple minutes,
real CPU/GPU load). See `docs/benchmarks.md` for what each one measures
and how to read its output before running one.

```bash
python -m benchmarks.bench_embedding
python -m benchmarks.bench_matching
python -m benchmarks.bench_integration_overhead
python -m benchmarks.bench_pipeline   # the most expensive of the four
```

## Inspect a worker run JSON

With `WORKER_RUN_OUTPUT=./worker_run.json` set (see "Start a worker"
above), a clean shutdown writes the full run record there; a startup
marker at `./worker_run.json.marker` is removed on that same clean write.
If the marker file still exists and there is no newer, clean run record,
the worker did not shut down cleanly (crash, `SIGKILL`, power loss).

```bash
cat worker_run.json | python -m json.tool
```

Top-level shape (see `docs/architecture/system-architecture.md`, §8, and
`worker/observability.py`'s `build_run_record` for the authoritative
schema):

```json
{
  "metadata": {"worker_id": "...", "hostname": "...", "pid": 0, "schema_version": 1},
  "configuration": { "...": "the full effective WorkerConfig, redacted" },
  "timing": {"started_at": 0.0, "ended_at": 0.0, "uptime_s": 0.0},
  "counters": {"jobs_claimed": 0, "jobs_completed": 0, "...": "..."},
  "error_categories": {"transient_acquisition_failure": 0},
  "latency": {"claim_to_completion_ms": {"count": 0, "p50": null, "p95": null}},
  "pipeline_stage_metrics": {"media_acquisition": {"...": "..."}},
  "redis": {"stream_length": 0, "group_lag": 0, "group_pending": 0},
  "resources": {"rss_peak_bytes": 0, "cpu_time_s": 0.0},
  "shutdown": {"reason": "graceful_shutdown", "clean": true}
}
```

Live monitoring (while a worker runs) is via its structured JSON log
stream — `worker_health` events at `WORKER_OBSERVABILITY_INTERVAL_MS`
intervals — not the run record, which is only written once, at shutdown.
This project does not ship a log viewer or dashboard; pipe the JSON log
lines to whatever your environment already uses to collect/query them.

## Operations API (Control Center Targets page)

`python -m fingerprinter ops serve` (container role `ops`, `fpctl run ops`) is a small HTTPS server (stdlib only) that Control Center's *Targets* page talks to. It uses the same code and audit rows as the CLI (`TargetManager`, `P10System`), so the dashboard and `fpctl cli target ...` cannot disagree.

| Endpoint | Scope | Does |
|---|---|---|
| `GET /v1/health` | read | liveness |
| `GET /v1/targets`, `GET /v1/targets/{id}` | read | the CLI's `target list` / `target show` (envelopes and audit omitted) |
| `POST /v1/targets?title=&kind=&release_year=&alias=&target_id=` | write | body = the media file (octet-stream, streamed to the scratch volume, removed afterwards); same as `target register` |
| `POST /v1/targets/{id}/retire` `{"reason"}` | write | `target retire` |
| `DELETE /v1/targets/{id}?confirm={id}` | write | `target purge` (needs the confirmation) |
| `GET /v1/index` | read | `index status` plus Qdrant collections (points, status, indexed vectors) |
| `GET /v1/matches/summary`, `GET /v1/matches?target_id=\|content_id=` | read | `match summary` / `match show`; every row carries `confidence: unavailable`, `publication: held` (P10-T8 is open). There is no publish endpoint. |

Auth: `Authorization: Bearer <token>`; the token file (`/run/cc-inputs/ops-tokens.json`, written by Control Center) holds only SHA-256 hashes and scopes `ops:read` / `ops:write`. TLS files `ops.pem`/`ops.key` come from the same directory; `--no-tls` exists for tests only. Port `FP_OPS_PORT` (default 18766). Uploads larger than `FP_OPS_MAX_UPLOAD_BYTES` (16 GiB) are refused. Tests: `tests/test_opsapi.py`.
