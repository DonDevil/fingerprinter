# Anti-Piracy Fingerprinter

The fingerprinter answers one question: **does this piece of candidate media match a registered target video?**
It downloads media, computes DINOv2 visual embeddings, compares them with the target's embeddings using
partial-clip-aware (temporal) matching, and records a match / no-match / failure result.

It does not crawl the web. Discovery is done by [`crawler`](https://github.com/DonDevil/crawler) (V1) and
[`crawler2`](https://github.com/Ultimate-Takedown/crawler2) (V2); the fleet is operated through Control Center
([`control`](https://github.com/Ultimate-Takedown/control)).

> **Development is paused.** This repository is in a documented, stable state; open gates are listed under
> [Status](#status).

## Two generations in one repository

| | **V1 worker** | **V2 encoder + P10 matcher** |
|---|---|---|
| Packages | `worker/`, `embedding/`, `matching/`, `target/`, `work_queue/`, `integration/`, `acquisition/` | `fingerprinter/` |
| Input | Redis Streams jobs `fingerprint:jobs:stream:{high,default,low}` | `encode.requested.v1` events from crawler2 on Redis Streams |
| Producer | the old crawler's `bridge/`, or any Python caller via `FingerprintJobSubmitter` | crawler2 `media-registry` (Scylla outbox → Redis relay) |
| State | Redis only | ScyllaDB (state), MinIO (artifacts), Redis (queues, locks, streams), Qdrant (P10 vector index) |
| Output | `match` / `no_match` / `processing_failure` result hash + results stream | `representation.ready.v1` / `encode.failed.v1`; P10 stores match decisions (`match.found.v1` is **held**) |
| Entry point | `python -m worker.main`, `python -m target.cli` | `python -m fingerprinter …` |

The two paths use different contracts, persistence and target lifecycles. Do not mix them.

```text
V1   Redis stream ─► worker ─► SSRF-guarded download ─► ffprobe ─► DINOv2 segments
                                 ─► target cache (build on miss) ─► temporal match ─► result + results stream

V2   encode.requested.v1 ─► intake ─► scheduler ─► encoder (CPU/GPU) ─► MinIO artifact + Scylla row
                                 ─► representation.ready.v1 / encode.failed.v1
P10  Scylla representations ─► Qdrant index generations ─► ANN candidates ─► temporal verification
                                 ─► stored decisions (publication held)
```

## Repository layout

```text
acquisition/    SSRF-guarded HTTP(S) download, ffprobe validation              (V1)
embedding/      DINOv2 engine and frame extraction                             (V1)
matching/       temporal segment matching and result aggregation               (V1)
target/         target identity/registry, local and shared caches, `target.cli` (V1)
work_queue/     Redis Streams job/result contract                              (V1)
integration/    producer-facing submission API (idempotency, backpressure)     (V1)
worker/         `python -m worker.main` and its handlers                       (V1)
fingerprinter/  V2 encoder, representation registry, target manager, P10 index/matcher, ops API
docker/app/     image Dockerfile and `fpctl`, the container entrypoint
deploy/qdrant/  stand-alone Qdrant compose file for P10 development
scripts/        `p9-env.sh`, `p10-env.sh`: point the test suites at throw-away resources
tests/          pytest suites: V1 (`tests/`), V2 (`tests/v2`), P10 (`tests/p10`), container (`tests/container`)
benchmarks/     only the scripts and result files that tests and `match params-register` still read
docs/           architecture and operations documents (below)
```

## Quick start

| Goal | Start here |
|---|---|
| Run everything in containers (self-hosted or with Control Center) | [`docs/docker.md`](docs/docker.md) |
| Install natively (V1 worker, V2 encoder, GPU, Qdrant) | [`installation.md`](installation.md) |
| Operate it: every CLI command, environment variable and workflow | [`usage.md`](usage.md) |
| Understand the V1 pipeline, job model and SSRF design | [`docs/architecture/system-architecture.md`](docs/architecture/system-architecture.md) |
| V2 encoder: runtime profile, specs, exit codes, precision policy | [`docs/v2-encoder.md`](docs/v2-encoder.md) |
| P10 vector index and matcher | [`docs/p10-matcher.md`](docs/p10-matcher.md) |
| Developing and testing | [`docs/development.md`](docs/development.md) |

Minimal V1 run (CPU):

```bash
python3.12 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
redis-server --daemonize yes
python -m target.cli add path/to/target.mp4 --id target-123 --version v1
REDIS_URL=redis://localhost:6379/0 python -m worker.main
```

## Operations API (Control Center integration)

`python -m fingerprinter ops serve` (container role `ops`) runs a small HTTPS server, default port **18766**,
that Control Center's Targets page uses. Authentication is a bearer token whose SHA-256 is stored in a JSON token
file; reads need the `ops:read` scope and changes need `ops:write`.

| Method and path | Scope | Purpose |
|---|---|---|
| `GET /v1/health` | read | liveness |
| `GET /v1/targets`, `GET /v1/targets/{id}` | read | list and show targets |
| `POST /v1/targets` | write | register a target from an uploaded media file (metadata in the query string) |
| `POST /v1/targets/{id}/retire` | write | retire a target (JSON body `{"reason": …}`) |
| `DELETE /v1/targets/{id}?confirm=…` | write | purge a retired target |
| `GET /v1/index` | read | Qdrant index status |
| `GET /v1/matches/summary`, `GET /v1/matches?target_id=&content_id=` | read | stored match decisions |

Matches are always reported as unconfirmed (`confidence: unavailable`, `publication: held`); the API has no
publish endpoint. Details: [`usage.md`](usage.md#operations-api).

## Status

Terms: **implemented** (code and unit tests), **validated** (measured against the real thing), **simulated**
(only a stand-in environment), **gated** (a project gate is still open).

| Component | State |
|---|---|
| V1 Redis job contract, crash recovery, retry/backoff | implemented, validated on one host |
| V1 SSRF-guarded acquisition | implemented, validated by regression tests (scripted DNS rebinding included) |
| V1 temporal matching | implemented; thresholds (`matching/config.py`) are provisional, not calibrated on labelled data |
| V1 multi-host target-artifact sharing | implemented, **simulated** multi-host only |
| V1 on GPU | implemented, never run on CUDA hardware |
| V2 encoder (CPU FP32, GPU FP32) | implemented and validated for its approved scope; FP16 is **gated** (precision gate failed) |
| V2 in containers, via Control Center on two machines | verified end to end for a real encode, CPU and GPU |
| P10 index and matcher | implemented; the **M3 acceptance gate is not passed** (level-5 equivalence recall 0.933 vs 1.0; capacity, calibration and end-to-end gates open); `match.found.v1` publication is held |
| Operations API | implemented, covered by `tests/test_opsapi.py` |

## Security notes

- **SSRF:** every fetch validates resolved addresses (loopback, private, link-local, reserved and `100.64.0.0/10`
  are refused) on the first URL and on each redirect; the default session pins the connection to the validated
  address. A caller-supplied session is not pinned and `allow_private_networks=True` disables the guard
  (tests only). V2 exceptions (`acquire.ssrf_allow_cidrs`) are for development.
- **Media bounds:** scheme allowlist, bounded redirects, a byte cap enforced on bytes actually written, and
  `ffprobe` validation.
- **Credentials:** V1 strips credentials from `REDIS_URL` before logging. V2 supports Scylla password
  authentication and TLS, Redis ACL users and MinIO credentials through `FINGERPRINTER_*` settings; secrets can be
  passed as `<NAME>_FILE` in containers.
- The container runs as uid 10001 with a read-only root filesystem and no capabilities.

## Known limitations

- Matcher thresholds are provisional; no labelled dataset exists in this project.
- Multi-host operation of V1 target sharing is simulated; V2 multi-host was exercised with one extra machine only.
- FP16 encoding is gated and must not be enabled.
- P10 is not production-ready (M3 not passed); similarity scores are not calibrated probabilities.
- Truncation detection in spec `dinov2-seg/2` recognises only ffmpeg's explicit truncation reports.
- No licence file is present in this repository.

## Related repositories

`crawler2/contracts` (the `antipiracy-contracts` package) is a build-time dependency of the V2 encoder.
Cross-repository coordination notes live in the sibling `workspace` repository.
