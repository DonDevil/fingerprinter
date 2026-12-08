# Anti-Piracy Fingerprinter

## Overview

The Anti-Piracy Fingerprinter is a distributed worker fleet that answers
one question: does this candidate piece of media match a registered
target video? It consumes fingerprint jobs from Redis, downloads the
candidate, computes a DINOv2 visual embedding, compares it against a
registered target's embeddings using a temporal (partial-clip-aware)
matching algorithm, and writes back a match / no-match / processing-failure
result.

This repository implements fingerprinting only. It does not crawl the
web, discover URLs, or maintain a URL frontier — that is a separate,
independently-deployable project. See
[Repository structure](#repository-structure) and
[Relationship to the crawler](#relationship-to-the-crawler) below.

## Architecture

```
Redis Stream (fingerprint:jobs:stream:{priority})
        │  XREADGROUP, consumer group "fingerprinter-workers"
        ▼
   Worker (claim / lease / retry / crash-recovery)
        │
        ▼
   MediaAcquirer  →  DINOv2EmbeddingEngine  →  TargetRegistry
   (SSRF-hardened     (candidate + target       (cache-first,
    download)          embeddings)               build-on-miss
                                                   under a Redis lock)
        │
        ▼
   Temporal segment matching  →  Result aggregation
        │
        ▼
   Redis: result hash + job state + results stream (atomic commit)
```

Full detail — the Redis Streams job model, crash recovery, distributed
target-artifact storage, SSRF hardening, and observability — is in
[`docs/architecture/system-architecture.md`](docs/architecture/system-architecture.md).

## Repository structure

```text
acquisition/    HTTP(S) media download, SSRF guard, ffprobe validation
embedding/      DINOv2 model wrapper, frame extraction
matching/       Segment matching, result aggregation, thresholds
target/         Target identity/registry, local + shared embedding caches
integration/    Crawler-facing submission API (idempotency, backpressure)
work_queue/     Redis Streams job/result contract
worker/         Production worker process (worker/main.py is the entrypoint)
tests/          pytest suite
benchmarks/     Manual (non-pytest) performance benchmarks + saved results
docs/           Documentation (see below)
old/            Pre-Redis-architecture prototype — research/reference only,
                 not used in production (see docs/design/design-proposal-1.md)
```

## Fingerprinter overview

- **Input:** a Redis Streams job (`fingerprint:jobs:stream:{priority}`) —
  a candidate media URL, a `(target_id, target_version)` to check it
  against, and which technique(s) to run.
- **Pipeline:** SSRF-hardened download → media validation (`ffprobe`) →
  DINOv2 segment embedding of the candidate → cache-first, build-on-miss
  segment embedding of the target → temporal segment matching → result
  aggregation.
- **Output:** an atomically-committed `Result` (`match` / `no_match` /
  `processing_failure`) written to a Redis hash and summarized onto a
  results stream, correlated back to the caller's own
  `media_evidence_id`.
- **Coordination surface:** Redis only — no shared filesystem assumption
  between workers (except the *optional*, explicitly-configured shared
  artifact store for multi-host target-cache sharing), no direct imports
  across repository boundaries.

## Relationship to the crawler

The crawler is a **separate repository** (`../crawler` in this project's layout), with its own git history
and its own installation/usage docs. It discovers candidate URLs and records media evidence; this repository
consumes fingerprint jobs and determines matches. **They are wired together (reconciled 2026-12-04):** the
crawler repository contains the bridge this document previously described as missing --
`python -m bridge.main` forwards `evidence:jobs:queue` entries onto this repository's
`fingerprint:jobs:stream:{priority}` contract (Phase 4), and `python -m bridge.result_consumer_main` reads
`fingerprint:results:stream:{priority}` back and completes the crawler-side job (Phase 5). This repository
still exposes `integration.submission.FingerprintJobSubmitter` as the submission API for any other producer.
The bridge only reaches the **V1 worker**; Crawler V2 talks to the V2 encoder through the shared
`antipiracy-contracts` events instead (see "V2 encoder package" below). See
[`docs/architecture/system-architecture.md`, §9](docs/architecture/system-architecture.md#9-relationship-to-the-crawler-repository).

## Current status

Implemented, tested end to end on one host: the Redis Streams job
contract (claim/lease/retry/crash-recovery), SSRF-hardened media
acquisition, DINOv2 embedding, temporal segment matching, result
aggregation, a production worker process with structured observability,
and a simulated-multi-host distributed target-artifact cache. **Not yet
validated:** real multi-host deployment (only simulated in-process today)
and GPU execution (implemented by code inspection, never run against real
CUDA hardware in this project's own benchmarking). See the
[production status table](#production-status) below for the
component-by-component breakdown.

## V2 encoder package (crawler2 P9)

The package `fingerprinter/` is the V2 media-centric encoder,
representation registry and target manager built in crawler2's phase P9.
It runs beside V1 and does not change it: the sections of this README
outside this one describe V1 only.

- **Scope:** P9 is complete for its approved scope.
- **Deployment:** P9 is not production-deployed.
- **Precision:** FP32 is the default. FP16 stays gated because its precision
  gate failed.
- **Setup and operation:** for setup, the CLI, tests, benchmarks and
  limitations, see [`docs/v2-encoder.md`](docs/v2-encoder.md).
- **Design and evidence:** the design, decisions and gate evidence live in
  the crawler2 repository.

## V2 vector index and matcher (crawler2 P10)

- **Status (2026-10-21):** implemented on branch `p10-impl` under the
  operator's authorization; 148 tests pass on the real stack. **M3 is not
  passed:** level-5 equivalence recall fails (0.933 against 1.0), and E-R1
  capacity, calibration and the V1 end-to-end comparison on N-SOAK are
  blocked on hardware, labelled data or owner decisions. `match.found`
  publication is held.
- **Setup and operation:** [`docs/p10-matcher.md`](docs/p10-matcher.md).
- **Documents:** [`docs/phases/p10-vector-index-matcher/`](docs/phases/p10-vector-index-matcher/README.md)
  (audit, design, decisions, validation and gate table, proposed ADR-028).

## Quick start

```bash
# 1. Install (see docs/installation.md for full detail, including how to
#    pre-cache the DINOv2 model weights and set up ffmpeg/ffprobe)
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

# 2. Start Redis (or point REDIS_URL at an existing one)
redis-server --daemonize yes
redis-cli ping   # -> PONG

# 3. Verify the install
python -m pytest -q --ignore=tests/v2 --ignore=tests/p10   # V1 suite; expect: 453 passed (needs a disposable Redis on :16380)

# 4. Start a worker
export REDIS_URL=redis://localhost:6379/0
python -m worker.main
```

See [`docs/usage.md`](docs/usage.md) for registering a target, submitting
a synthetic job, and inspecting Redis/worker state.

## Docker

The whole fingerprinter (V2 encoder roles, P10 matcher, V1 worker) runs from one image, `fingerprinter-app`
(`docker/app/Dockerfile`, entrypoint `docker/app/fpctl.py`): self-hosted on one machine
(`docker-compose.yml`), split into one container per role, with extra encoder hosts
(`docker-compose.worker.yml`, optional GPU) and managed by Control Center's host agent and Master Control. Build,
shapes, configuration, status/metrics and limits: [`docs/docker.md`](docs/docker.md).

## Installation

Full system requirements (Python, Redis, ffmpeg/ffprobe, GPU), the
DINOv2 model-weight pre-caching step, and Redis setup/verification:
[`docs/installation.md`](docs/installation.md).

## Usage

Starting a worker, every environment variable it reads, registering a
target, submitting a job, inspecting Redis stream/job state, and reading
a worker's run-record JSON: [`docs/usage.md`](docs/usage.md).

## Testing

```bash
python -m pytest -q
```

V1 baseline, re-run 2026-12-04 on a disposable Redis (`--ignore=tests/v2 --ignore=tests/p10`): **453 passed, 0 failed, 0 skipped** (the earlier "269" figure predates the integration, target-eager-build and observability work). The V2 (`tests/v2`) and P10 (`tests/p10`) suites additionally need `antipiracy-contracts` installed from `../crawler2/contracts`; see `docs/v2-encoder.md` and `docs/p10-matcher.md`. Requires a
reachable Redis (test database 15 by default), `ffmpeg`/`ffprobe` on
`PATH`, and cached DINOv2 model weights — see
[`docs/development.md`](docs/development.md#how-to-run-tests).

## Benchmarking

```bash
python -m benchmarks.bench_embedding      # cheapest
python -m benchmarks.bench_matching
python -m benchmarks.bench_integration_overhead
python -m benchmarks.bench_pipeline       # most expensive, full pipeline
```

What each measures, how to read the output, and why no GPU numbers exist
yet: [`docs/benchmarks.md`](docs/benchmarks.md).

## Security notes

- **SSRF hardening:** outbound media fetches validate the resolved
  destination address (rejecting loopback/private/link-local/reserved
  ranges) on the initial URL and every redirect hop. `MediaAcquirer`'s
  default-created session also pins each connection to a validated address,
  closing the DNS-rebinding gap for that path. A caller-supplied session is
  not modified, and the explicit private-network opt-out disables these
  protections; see
  [`docs/architecture/system-architecture.md`, §7](docs/architecture/system-architecture.md#7-ssrf-outbound-fetch-security).
- **Media bounds:** scheme allowlist, bounded redirects, a hard byte cap
  enforced against actual bytes written, and `ffprobe`-based validation
  that downloaded bytes decode as real media.
- **Redis credentials** in `REDIS_URL` are stripped before ever reaching
  a log line.
- **No built-in Redis auth/TLS configuration** — this project uses
  whatever `REDIS_URL` you provide; securing the Redis deployment itself
  (auth, ACLs, network access control, TLS) is an operator responsibility
  not automated here.

## Known limitations

- Matcher thresholds (`matching/config.py`) are provisional heuristics,
  not calibrated against a labeled dataset — no such dataset exists in
  this project yet.
- Multi-host distributed target-artifact storage is implemented and
  covered by a **simulated** multi-host test, not a real multi-host
  deployment.
- GPU (`EMBEDDING_DEVICE=cuda`) execution is implemented and correct by
  code inspection but has never been run against real CUDA hardware in
  this project's own benchmarking — no GPU performance numbers exist.
- The crawler-to-V1 bridge lives in the crawler repository (`bridge/`), not here; it has been validated
  against a real V1 worker (delivery and claim) but not under sustained production load —
  see [Relationship to the crawler](#relationship-to-the-crawler).
- Backpressure/idempotency defaults (`DEFAULT_MAX_OUTSTANDING_JOBS`,
  submission-marker TTL) are provisional, not load-tested against real
  multi-host throughput.

## Production status

Precise terminology used below: **IMPLEMENTED** (code exists, unit-tested),
**VALIDATED** (measured/confirmed against the real thing it claims),
**SIMULATED** (validated only in a stand-in for the real environment —
e.g. multiple objects in one process standing in for separate hosts),
**REQUIRES MULTI-HOST VALIDATION**, **REQUIRES GPU VALIDATION**,
**DEFERRED** (explicitly out of scope so far). A component is never
called production-validated merely because its unit tests pass.

| Component | Current state | Production-ready status | Remaining validation | Docs |
|---|---|---|---|---|
| Redis job contract (claim/lease/retry/crash-recovery) | IMPLEMENTED, unit + integration tested | VALIDATED (single-host, automated tests) | Real multi-host throughput/latency under sustained load | [system-architecture.md §3](docs/architecture/system-architecture.md#3-redis-streams-job-model) |
| SQLite backend | Not used by this repository at all — SQLite is explicitly excluded from production per the founding design proposal | N/A | N/A | [design-proposal-1.md](docs/design/design-proposal-1.md) |
| Media acquisition | IMPLEMENTED (scheme allowlist, size/redirect bounds, ffprobe validation) | VALIDATED (automated tests against real fixtures) | — | [system-architecture.md §5](docs/architecture/system-architecture.md#5-matching-pipeline-detail) |
| SSRF protection | IMPLEMENTED (resolved-address validation on every hop; default-created sessions pin connections to validated addresses) | VALIDATED by deterministic regression tests, including a scripted DNS-rebinding attempt against a local server; not live external-network validation | Caller-supplied sessions are not pinned; private-network opt-out disables the guard and pinning | [system-architecture.md §7](docs/architecture/system-architecture.md#7-ssrf-outbound-fetch-security) |
| DINOv2 embedding (CPU) | IMPLEMENTED | VALIDATED (automated tests, benchmarked) | — | [system-architecture.md §5](docs/architecture/system-architecture.md#5-matching-pipeline-detail), [benchmarks.md](docs/benchmarks.md) |
| DINOv2 embedding (GPU) | IMPLEMENTED (device selection + inference hygiene). The **V2 encoder** has real-GPU evidence (P9: GPU FP32 6.59× CPU FP32 on RTX 2050, CUDA-vs-CPU cosine 1.0 on C-PREC; 9.02× on RTX 3050). | **V1 worker path: REQUIRES GPU VALIDATION** — no V1-specific CUDA run exists; V2: validated for FP32 (FP16 gated) | Run against real GPU hardware, capture benchmark numbers | [installation.md](docs/installation.md#optional-gpu-setup), [benchmarks.md](docs/benchmarks.md#gpu-benchmarking) |
| Temporal segment matching | IMPLEMENTED, unit tested | VALIDATED for algorithm correctness against synthetic cases; thresholds are PROVISIONAL HEURISTICS, **not** calibrated against labeled real-world data | Calibration against a labeled dataset (does not exist yet) | [system-architecture.md §5](docs/architecture/system-architecture.md#5-matching-pipeline-detail), `matching/config.py` |
| Result aggregation | IMPLEMENTED, unit tested (single technique: DINOv2 temporal) | VALIDATED for the one technique that exists | Extend when a second technique is added | [system-architecture.md §5](docs/architecture/system-architecture.md#5-matching-pipeline-detail) |
| Target artifact storage — single host | IMPLEMENTED | VALIDATED | — | [system-architecture.md §6](docs/architecture/system-architecture.md#6-distributed-target-artifact-storage-phase-13d) |
| Target artifact storage — multi-host | IMPLEMENTED (shared, content-addressed blob store) | **SIMULATED MULTI-HOST** only (multiple registry instances, one process, one shared directory) | **REQUIRES MULTI-HOST VALIDATION** against genuinely separate machines and a real shared network filesystem | [system-architecture.md §6](docs/architecture/system-architecture.md#6-distributed-target-artifact-storage-phase-13d), [phase-13d-distributed-target-artifacts.md](docs/architecture/phase-13d-distributed-target-artifacts.md) |
| Worker process / deployment | IMPLEMENTED (`worker/main.py`, env-var configuration, structured shutdown) | VALIDATED (single-host, automated tests) | Real multi-host fleet operation | [usage.md](docs/usage.md#start-a-worker) |
| Observability (logs, counters, health summary, run record) | IMPLEMENTED, worker-local only | VALIDATED (automated tests) | Fleet-wide aggregation is explicitly DEFERRED (no dashboard/metrics backend by design) | [system-architecture.md §8](docs/architecture/system-architecture.md#8-observability) |
| Crawler integration (submission API) | IMPLEMENTED (`integration/`: idempotency, backpressure, outcome lookup); the crawler repository's `bridge/` (Phase 4/5) is the consumer of its evidence-job queue | VALIDATED (automated tests) for the API itself | Backpressure/idempotency defaults are PROVISIONAL, not load-tested | [system-architecture.md §9](docs/architecture/system-architecture.md#9-relationship-to-the-crawler-repository) |
| Crash recovery (`XAUTOCLAIM`, attempt fencing) | IMPLEMENTED, unit tested | VALIDATED (automated tests simulate worker death) | Real multi-host crash scenarios | `tests/test_crash_recovery.py`, [system-architecture.md §3](docs/architecture/system-architecture.md#3-redis-streams-job-model) |
| Retry system (exponential backoff) | IMPLEMENTED, unit tested | VALIDATED | — | [system-architecture.md §3](docs/architecture/system-architecture.md#3-redis-streams-job-model) |

## Architecture documentation

- [`docs/architecture/system-architecture.md`](docs/architecture/system-architecture.md) — the current system, end to end. Start here.
- [`docs/architecture/phase-13-production-hardening.md`](docs/architecture/phase-13-production-hardening.md), [phase-13d-multi-host-target-cache-audit.md](docs/architecture/phase-13d-multi-host-target-cache-audit.md), [phase-13d-distributed-target-artifacts.md](docs/architecture/phase-13d-distributed-target-artifacts.md), [phase-13e-health-summary-interval-fix.md](docs/architecture/phase-13e-health-summary-interval-fix.md) — the most recent production-hardening phase.
- [`docs/architecture/phase-12-crawler-fingerprinter-integration.md`](docs/architecture/phase-12-crawler-fingerprinter-integration.md) — the crawler integration boundary.
- [`docs/architecture/phase-11-performance-benchmarks.md`](docs/architecture/phase-11-performance-benchmarks.md) — the CPU-thread-oversubscription finding behind `TORCH_NUM_THREADS`.
- [`docs/architecture/phase-10-multi-technique-aggregation.md`](docs/architecture/phase-10-multi-technique-aggregation.md) — the matching handler.
- [`docs/architecture/history/`](docs/architecture/history/) — phases 1-9, preserved for their reasoning.
- [`docs/design/design-proposal-1.md`](docs/design/design-proposal-1.md) — the founding architecture proposal.

## Development/documentation links

- [`docs/installation.md`](docs/installation.md)
- [`docs/usage.md`](docs/usage.md)
- [`docs/development.md`](docs/development.md)
- [`docs/benchmarks.md`](docs/benchmarks.md)
- [`docs/v2-encoder.md`](docs/v2-encoder.md) — V2 encoder package (P9)

## License

No license file is currently present in this repository.

## Project workspace

Cross-repository coordination lives in the sibling repository `workspace/` (`../workspace/`, i.e. `~/anti_piracy/workspace`), not here: the master blocker register (`project/blocker-register/TDS-Blocks-gpt.odt`), current blocker status (`PROJECT_STATUS.md`), hardware records, shared benchmark evidence (`benchmarks/`, `monitoring/`), dataset manifests and the multi-machine/synchronisation procedures. Start with `workspace/CLAUDE_WORKSPACE_GUIDE.md`.
Component-specific code, tests and implementation docs stay in this repository. `control_center/` is a separate future repository and is intentionally not part of the workspace.
