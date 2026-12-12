# Development

Development of this repository is paused; this guide describes the code as it stands.

## Repository structure

```text
acquisition/    SSRF-guarded HTTP(S) download, ffprobe validation              (V1)
embedding/      DINOv2 model wrapper, frame extraction, embedding config      (V1)
matching/       Segment matching, aggregation, matcher config/thresholds      (V1)
target/         Target identity/registry, local + shared caches, build-on-miss lock, `target.cli` (V1)
integration/    Producer-facing submission API: candidates, idempotency, backpressure, outcome lookup (V1)
work_queue/     Redis Streams job/result contract: keys, schemas, producer, state, results (V1)
worker/         `main.py` (entrypoint), `fingerprint_worker.py` (claim/lease/retry engine),
                `matching_handler.py` / `acquisition_handler.py`, `observability.py`   (V1)
fingerprinter/  V2 encoder, representation registry, target manager, P10 index/matcher, `opsapi.py`
docker/app/     Dockerfile and `fpctl.py`, the container entrypoint
deploy/qdrant/  stand-alone Qdrant compose file for development
scripts/        `p9-env.sh`, `p10-env.sh` (test environments)
tests/          pytest suites: V1, `v2/`, `p10/`, `container/`
benchmarks/     only files that tests and `match params-register` still read
docs/           architecture and operations documents
```

Each production package is documented at module level in its own `.py` files; read the module
docstrings first, they describe current behaviour.

## Documentation map

- [`../README.md`](../README.md): overview and status.
- [`../installation.md`](../installation.md), [`../usage.md`](../usage.md): install and operate.
- [`architecture/system-architecture.md`](architecture/system-architecture.md): the V1 system end to end.
- [`v2-encoder.md`](v2-encoder.md), [`p10-matcher.md`](p10-matcher.md): the V2 encoder and P10 matcher.
- [`docker.md`](docker.md): the container image, compose files and `fpctl`.

## Conventions

These are load-bearing conventions, not style preferences — later code
depends on earlier code following them:

- **Every durable Redis schema carries an explicit, additive
  `*_schema_version` field** (`work_queue.jobs.JOB_SCHEMA_VERSION`,
  `work_queue.results.RESULT_SCHEMA_VERSION`,
  `target.cache.CACHE_ENTRY_SCHEMA_VERSION`,
  `target.segment_cache.SEGMENT_CACHE_ENTRY_SCHEMA_VERSION`). A missing
  field means "written before this field existed" (unambiguous, since
  there is exactly one schema that predates it); a present-but-mismatched
  value is rejected outright, never guessed at.
- **CAS-fenced finalization.** Every terminal Redis write in
  `worker/fingerprint_worker.py` is a Lua script gated on an
  attempt-counter compare-and-swap, so a worker that lost ownership via
  `XAUTOCLAIM` can never clobber the new owner's outcome. See
  `docs/architecture/system-architecture.md`, §3.
- **Status labeling on unvalidated claims.** Provisional thresholds,
  unmeasured defaults, and anything not run against real multi-host/GPU
  hardware are explicitly labeled — `PROVISIONAL HEURISTIC`,
  `ARCHITECTURAL`, `NOT VALIDATED`, `REQUIRES MULTI-HOST VALIDATION`,
  `REQUIRES GPU VALIDATION`, `SIMULATED MULTI-HOST`, `DEFERRED`. Follow
  this convention in new code and docs — do not present a provisional
  number as tuned, and do not claim multi-host/GPU validation that
  hasn't actually happened. See `matching/config.py`'s module docstring
  for the canonical definitions.
- **Content-addressed identity, never filename/path/mtime.**
  `target.identity.sha256_file` hashes bytes, not paths; cache keys derive
  from `target.versioning.cache_entry_key()`, a pure function of target +
  spec identity. No cache key anywhere in this project depends on
  hostname, PID, or local timestamp — required for the shared-storage
  backend (`target/shared_storage.py`) to be correct across hosts.
- **A cache-unavailable exception is never conflated with a cache miss.**
  `SharedArtifactStoreError` (unreachable/unwritable shared mount) is
  always distinct from `None`/`False` (key genuinely absent) — see
  `target/shared_storage.py`'s module docstring. Preserve this
  distinction in any new storage backend.
- **Never log a raw failure message that might embed a media URL.**
  `TransientFailure`/`PermanentFailure.error_type` exists specifically so
  `worker/observability.py` can classify and log a *safe* category
  (`classify_error_type`) without the raw exception message (which may
  contain the candidate's URL) ever reaching structured logs/metrics.

## How to run tests

```bash
source .venv/bin/activate
python -m pytest -q
```

Prerequisites: a **disposable** Redis on port 16380 (the test default is now `redis://127.0.0.1:16380/15`;
`docker run -d --rm --name fp-test-redis -p 127.0.0.1:16380:6379 redis:7.4.2-alpine`). The fixtures `FLUSHDB`, so
`tests/conftest.py` aborts the run if `FINGERPRINTER_TEST_REDIS_URL` points at port 6379 or 16379 (system / dev-stack Redis;
WP1 Run 3 incident A-10). `ffmpeg`/
`ffprobe` on `PATH`, and the DINOv2 model weights pre-cached locally
(`local_files_only=True` — see [`installation.md`](../installation.md)). No network access
is required or attempted by the test suite itself once weights are
cached.

The suite is large; check the pass/fail result of your own run rather than a quoted total. The V2 (`tests/v2`) and P10
(`tests/p10`) suites need `antipiracy-contracts` from `../crawler2/contracts`, and their integration tests need the
Crawler V2 stack (see [`v2-encoder.md`](v2-encoder.md) and [`p10-matcher.md`](p10-matcher.md)).

Run a single file or test:

```bash
python -m pytest tests/test_crash_recovery.py -q
python -m pytest tests/test_worker_observability.py -k health_summary -q
```

## Test suite shape

- `tests/conftest.py` — shared fixtures: a `redis_client` fixture that
  flushes `FINGERPRINTER_TEST_REDIS_URL` (default db 15) before/after
  each test, a `make_job`/`sample_job` factory, and a `media_server`
  fixture (in-process HTTP server, real tiny video/PNG fixtures, no
  external network).
- `tests/media_test_server.py` — the in-process HTTP server behind that
  fixture; simulates slow responses, corrupt bodies, oversized bodies,
  non-media content, and a real ffmpeg-decodable tiny video, so
  acquisition/embedding tests exercise real failure modes without
  needing the public internet.
- `tests/fixtures/` — real, small, checked-in media files
  (`tiny_video.mp4`, `tiny_image.png`) used across acquisition/embedding/
  matching tests.
- One test file roughly per production module (`test_acquisition.py`,
  `test_acquisition_ssrf.py`, `test_embedding.py`, `test_matching.py`,
  `test_target.py`, `test_worker.py`, `test_worker_main.py`,
  `test_worker_observability.py`, `test_crash_recovery.py`, ...) — when
  extending a module, add to (or create) its matching test file rather
  than inventing a new grouping.

## Extending the pipeline

- **A new matching technique** (audio, pHash, watermark, ...) folds into
  `matching.aggregation.combine()` as an additional evidence entry — see
  `matching/aggregation.py`'s module docstring for the seam this was
  built to support. It does not require changing the job/result schema.
- **A new storage backend** (e.g. S3-compatible object storage in place
  of `SharedArtifactStore`'s shared-mount assumption) should implement
  the same three-method interface `target/shared_storage.py` defines
  (`get_bytes`/`put_bytes`/`put_file`/`get_file` plus the
  exists/miss/unavailable failure-semantics contract) rather than
  changing any caller.
- **A new job producer** (beyond the crawler) should call
  `integration.submission.FingerprintJobSubmitter.submit()`, not
  `work_queue.producer.JobProducer` directly, unless you deliberately
  want to bypass idempotency/backpressure.

## Verifying documentation-affecting changes

Anything that changes an environment variable, a Redis key, a default
value, or a public function signature referenced from `docs/` should
update the corresponding doc in the same change — keep the docs in
step with the source.
