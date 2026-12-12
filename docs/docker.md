# Running the fingerprinter in containers

One image, `fingerprinter-app`, runs **every** fingerprinter program: the V2 encoder roles (intake, scheduler,
encoder, reconciler/publisher), the P10 matcher roles (matcher, matcher maintenance) and, if you want it, the V1
Redis-streams worker. It works in three ways:

| You want | Use |
|---|---|
| everything on one machine, self-hosted | `docker-compose.yml`, shape **single** (one container, all roles) |
| one container per role, scale the encoder | `docker-compose.yml`, shape **split** |
| more encoder capacity on other machines (CPU or GPU) | `docker-compose.worker.yml` on each of them |
| the dashboard (Control Center) starts and watches it | a *fingerprinter workgroup* in Master Control; the host agent creates the containers from this image |

Everything below describes what is in the repository; nothing here needs the dashboard.

## 1. What is in the image and why

* `docker/app/Dockerfile`, `docker/app/fpctl.py`, `.dockerignore`.
* **Ubuntu 24.04**, Python 3.12.3, **system ffmpeg `7:6.1.1-3ubuntu5`**, the **CUDA-13.0 torch wheel** and the pinned
  `facebook/dinov2-base` files. These are the components of runtime profile `rt-1`
  ([`v2-encoder.md`](v2-encoder.md) §3): an encoder whose runtime differs from the recorded profile **refuses
  work (exit 78)**. So the same image must run on every host of one deployment. The image carries the CUDA build of torch
  also for CPU-only hosts (it runs on CPU too); a CPU-only torch would be a different runtime and need its own profile.
* Dependencies are exactly `requirements-p9.lock` (minus pytest). `antipiracy-contracts` is another repository
  (`../crawler2/contracts`) and enters the build as the named context `contracts`.
* The model is **baked in** (three files, hashed into the profile). The encoder loads it with `local_files_only=True`;
  there is no network access to Hugging Face at run time. The cache lives under the service user's `$HOME`
  because `runtime.py` hashes `~/.cache/huggingface/hub`.
* Runs as uid/gid **10001**, read-only root filesystem, no capabilities, `no-new-privileges`. Writable paths: a
  scratch volume at `/var/lib/fingerprinter/scratch` and a tmpfs `/tmp`.
* Size: about 10 GB (torch + the NVIDIA libraries). Build time is dominated by downloading them.

```bash
cd ~/anti_piracy/fingerprinter
docker build -f docker/app/Dockerfile --build-context contracts=../crawler2/contracts \
             --build-arg GIT_REVISION=$(git rev-parse --short HEAD) -t localhost/fingerprinter-app:dev .
# or: docker compose build
```

Image tags other than `latest` are required by Control Center's host agent; use a pinned tag (`:dev` locally, a
revision tag or digest in production).

## 2. `fpctl`, the entrypoint

The fingerprinter has no daemon: each role is `python -m fingerprinter <tool> <cmd>`. `fpctl` is the one program the
container runs; it contains no fingerprinting logic.

| Command | What it does |
|---|---|
| `fpctl run <role>[,<role>…]` | supervises the role process(es); serves status on `:9121`; writes the status file the health check reads |
| `fpctl init` | one-shot idempotent bootstrap (§4) |
| `fpctl healthcheck` | the Docker `HEALTHCHECK`: one JSON line, exit 0/1 |
| `fpctl status` | the same document, pretty |
| `fpctl cli …` | `python -m fingerprinter …` with the container's environment (your operator console: `docker compose exec fingerprinter fpctl cli --json intake status`) |

Roles: `intake`, `scheduler`, `encoder`, `reconciler`, `matcher`, `matcher-reconcile`, `ops`, `v1-worker`; groups: `core`
(intake + scheduler + encoder + reconciler) and `full` (core + matcher + matcher-reconcile). `ops` is the
[operations API](../usage.md#operations-api) for Control Center's Targets page; it is in no group and is started only
by Control Center (token and TLS files in `/run/cc-inputs`).

**Exit-code policy** (the encoder's exit codes are in [`v2-encoder.md`](v2-encoder.md) §5):

| `encoder run` exit | `fpctl` does |
|---|---|
| 0 | the container exits 0 |
| 75 controlled (single-item OOM, GPU lease lost, RSS limit) | the container exits 75; Docker restarts it |
| 70 device error | runs a trivial CUDA operation; if the device answers, exit 70 (Docker restarts); if not, **holds** (below) |
| 73 another process owns this host's GPU | **holds**, retries every `FP_BLOCKED_RETRY_S` (300) |
| 69 CUDA/model unavailable, 78 runtime or golden-check refusal | **holds forever** until the container is recreated: "do not retry blindly" |
| any other role exits non-zero | the other roles in the container get SIGTERM; the container exits with that code |

*Holding* means the container stays up and **unhealthy** with the reason in the status, instead of crash-looping a
restart policy against an environment that needs a human.

SIGTERM is forwarded to every role (the encoder stops claiming and lets in-flight attempts finish within
`encoder.shutdown_grace_s` = 60 s; the rest return to the queue). Give containers `stop_grace_period` ≥ 100 s; the
compose files do. Control Center's graceful stop uses 30 s: an encoder with a long attempt in flight is then killed and its
work recovered by lease expiry (crash recovery is designed for this, it costs repeat work, not correctness).

## 3. Self-hosting: `docker-compose.yml`

```bash
cp .env.example .env     # set REDIS_PASSWORD, MINIO_ROOT_USER, MINIO_ROOT_PASSWORD, QDRANT_API_KEY
docker compose build
docker compose up -d     # COMPOSE_PROFILES=backends,single  (the default in .env.example)
docker compose ps        # `init` exits 0 after bootstrapping; `fingerprinter` becomes healthy
docker compose exec fingerprinter fpctl status
```

| Profile | Contents |
|---|---|
| `backends` | Redis 7.4 (password), Scylla 6.2, MinIO, Qdrant 1.15 (API key): the same pinned images as crawler2 and the fingerprinter's index stack; published to `${BACKEND_BIND:-127.0.0.1}` only, on host ports 26379 (Redis), 29042 (Scylla), 29000 (MinIO) and 26333 (Qdrant) unless `*_HOST_PORT` overrides them |
| `single` | `init` + one `fingerprinter` container with `FP_SINGLE_ROLES` (default `full`) |
| `split` | `init` + `intake`, `scheduler`, `reconciler`, `encoder`, `matcher`, `matcher-reconcile`, each its own container (`docker compose up -d --scale encoder=3`; give each a distinct `FP_HOST_ID` only if they are on different hosts, see §5) |

**GPU:** `docker compose -f docker-compose.yml -f docker-compose.gpu.yml up -d` (NVIDIA driver + Container Toolkit
on the host). `init` runs the CUDA golden check (`runtime admit-cuda`) when it can see the GPU. One GPU encoder per host.

**Existing backends instead of the bundled ones:** drop `backends` from `COMPOSE_PROFILES` and set the `FP_*`
addresses in `.env` (see `.env.example`). The fingerprinter must reach **the same Redis as the crawler**: crawler2
publishes `events:encode.requested.v1` there and the fingerprinter reads it, and publishes
`representation.ready.v1`… back on the same server. Use a distinct `FP_REDIS_PREFIX` for the fingerprinter's own keys.

**Settings.** Every `FINGERPRINTER_<SECTION>__<FIELD>` variable (`fingerprinter/config.py`) can be set on any
container (add it to the service's `environment:`). The compose files expose the ones that differ per
deployment. Secrets may be given as `<NAME>_FILE=/path` (read at start). Empty values mean "not set".

Security settings: `scylla.username/password/tls_enabled/tls_ca_file/tls_server_name` and `redis.username`
(Scylla `PasswordAuthenticator`, TLS, Redis ACL users). The bundled Scylla runs without authentication, like crawler2's
development stack.

## 4. `fpctl init` (bootstrap)

Idempotent; run on every deploy (compose runs it as the `init` service; Control Center's *Initialize fingerprinter*
button runs it as a one-shot container). Steps, each `done` / `already` / `skipped` / `FAILED`:

1. wait for Scylla, Redis, MinIO; 2. `migrate` (keyspace, tables, buckets, stream registry); 3. `runtime init-profile`
(creates `rt-1` from this image; "already" if another host created it first); 4. `runtime admit-cuda` (only when a GPU
is visible; otherwise *skipped* — run `fpctl init` once on a GPU host); 5. `spec add --builtin dinov2-seg/2` and
`spec set-default` (only if there is no default); 6. `intake init` (`FP_INTAKE_INIT`: `from-start` (default),
`from-now` (records a gap), `skip`); 7. matcher: `matcher migrate`, `match params-register`, `index init`,
`index rebuild --promote` for both roles (disable with `FP_ENABLE_MATCHER=0`).

The first `intake init --from-start` is the choice that loses no crawler events; `from-now` records an intake gap
that must be accepted or replayed ([`v2-encoder.md`](v2-encoder.md), [crawler2 operations runbook](../../crawler2/docs/architecture/fingerprinter-encoder.md)).

## 5. Distributed: more encoders on other machines

1. On the central host run the stack with `BACKEND_BIND=<its LAN address>` (or use your existing backends), real
   passwords, and a firewall that admits only your hosts. **Scylla is not authenticated in the bundled stack**; for an
   untrusted network give it `PasswordAuthenticator` and TLS and set `FP_SCYLLA_USERNAME/PASSWORD/TLS`.
2. Copy the **same image** to the worker host (`docker save | docker load`, or a registry). A different build is refused (exit 78).
3. On the worker: `cp .env.worker.example .env`, fill in the central addresses and a **unique `FP_HOST_ID`**, then
   `docker compose -f docker-compose.worker.yml up -d` (GPU: add `-f docker-compose.worker.gpu.yml`).

Correctness never depends on a host: work is claimed by Scylla/Redis leases, attempts are fenced, and a dead worker's
work returns to the queue when its lease expires. `FP_HOST_ID` names the host's GPU lease (`fp:gpu:<host_id>`): two
GPU encoders with the same id on different machines would fight for one lease. Intake, scheduler and reconciler are
single-owner roles (intake takes a Scylla lease; a second one waits): keep them on the central host.

## 6. What the container reports (the frontend's data)

Three channels, all read-only, none needing a route into the container:

1. **Health-check line** → `docker inspect` → host agent. `fpctl healthcheck` prints one JSON line (≤ 3.5 KB) every 30 s;
   Docker keeps the newest outputs, and the Control Center host agent returns the latest one in `docker.inspect`
   (`health_output`, `health_checked_at`). Master Control parses it and serves it as `GET
   /api/v1/workgroups/{id}/services/{sid}/app-status` (two-step poll like the logs); the dashboard shows it under the service.
2. **Logs** → `docker logs` → host agent `docker.logs` (JSON lines from the roles and from `fpctl`).
3. **HTTP** on `:9121` (the compose files publish it to loopback as host port `FP_STATUS_HOST_PORT`, default 19121): `/healthz` (200/503, no auth), `/status` (the same
   document), `/metrics` (Prometheus: every role's `fingerprinter_*` metrics (roles listen on loopback ports `FP_METRICS_PORT`=9130 and up, internal to the container) with a `role` label, plus `fpctl_up`,
   `fpctl_child_up`, `fpctl_uptime_seconds`). Set `FP_STATUS_TOKEN` to require `Authorization: Bearer …` for the last two.

The status document (`schema` 1):

```json
{"schema":1,"ok":true,"state":"running","reason":null,"host_id":"fp-1","roles":["intake","scheduler","encoder"],
 "image_revision":"abc1234","uptime_s":3600,"ts":1790000000,
 "children":[{"role":"encoder","pid":12,"state":"running","exit_code":null,"metrics_port":9122}],
 "last_exit":{"role":"encoder","exit_code":75,"meaning":"controlled exit …","at":1790000000,"encoder_report":{…}},
 "dependencies":[{"name":"scylla","reachable":true}], "device":{"requested":"auto","gpus":[{"name":"…","utilization_pct":"37"}]},
 "pipeline":{"intake":{"mode":"RUNNING","lag_entries":0,"open_gaps":0,"healthy":true},"queue_depth":0,
             "publisher":[…],"default_spec":{"spec_digest":"…"},"matcher":{"capacity":{…},"specs":{…}}}}
```

`state` is `starting | running | blocked | stopping | stopped`; `ok` is true only when `running` and every role is up.
`pipeline` is sampled every 60 s by containers that run `intake` or `reconciler` (`FP_PIPELINE_STATUS_INTERVAL_S`;
`0` disables) from cheap reads only (no table scans); the encoder and matcher containers report process facts only.
Counts of requests by state (`encode status`) scan a table and are deliberately **not** in the periodic sample:
run `fpctl cli --json encode status` when you need them.

## 7. Control Center (host agent + Master Control)

The host agent needs no change to *create and manage* the containers: `HOSTAGENT_APPROVED_IMAGES` must list
`localhost/fingerprinter-app` (agent compose: `docker-compose.deploy.yml`), the image must exist on that host, and the
agent must be one built after the change that adds `health_output` to `docker.inspect`
(`docker compose up -d --build --no-deps hostagent`). In Master Control: Production or Testing → *Fingerprinter* →
workgroup → **Initialize fingerprinter** once → start the services. Add *Encoder* services on other hosts for scale-out; set an
encoder's *Device* to `cuda` on a GPU host (the agent's NVIDIA runtime is checked before the container is created).
Master Control sets: Redis prefix = the workgroup's namespace, the Scylla keyspace, the two MinIO buckets, the Qdrant
URL/API key and a collection prefix, `FINGERPRINTER_HOST_ID` = the **host's name**, and every credential sealed for the agent.

## 8. Security notes

* No secret is in the image, in `docker inspect` output of Control Center containers (they arrive sealed and are
  masked in logs), or in any status document (the status code never reads credentials).
* The status port is not authenticated unless `FP_STATUS_TOKEN` is set; it is published to loopback only. Do not publish it to a network.
* SSRF protection of media downloads is unchanged (`acquisition/ssrf_guard.py`); `acquire.ssrf_allow_cidrs` stays empty.
* A container can reach whatever the Docker network can: put the backends on a network only the fingerprinter and crawler share.

## 9. Known limitations

* **The image is ~10 GB** and the CUDA wheels are downloaded from `download.pytorch.org` and `pypi.nvidia.com` at build time.
* **Multi-host operation is validated here only as far as the test in §10**; the repository's own status table still says multi-machine is *not production-validated*.
* A **private-CA Scylla TLS** setup needs the CA file inside the container; Control Center does not deliver one yet (system trust store only).
* The Qdrant collection prefix must match `^[a-z][a-z0-9]{0,15}$`; Control Center reduces the workgroup's collection name to that.
* `fpctl` cannot change the encoder's settings at run time; changing `FINGERPRINTER_*` means recreating the container.
* The V1 worker role (`v1-worker`) needs `REDIS_URL` and the V1 configuration of [`usage.md`](../usage.md); it is included for completeness and has no status beyond process facts.

## 10. What has been verified

Verified on laptops (no GPU in the first run), with a throw-away compose project and with Control Center on two machines:

| Check | Result |
|---|---|
| Image build with the digest-pinned base, lock file and baked model | passed |
| `fpctl init` on empty backends, and a second time (idempotent) | passed; `admit_cuda` skipped without a GPU |
| Shape **single** and shape **split** from clean volumes | healthy; `/healthz`, `/status`, `/metrics` answer; health-check JSON visible in `docker inspect` |
| End-to-end encode of a 12 s clip in both shapes | request reached READY |
| SIGTERM on an idle container | exit 0 in 2 s |
| `tests/container` (`fpctl` exit-code policy, hold on 78, SIGTERM forwarding, status server and token, metrics merge, stale health check) | passed |
| Image moved between machines (`docker save` / `docker load`), Control Center *Initialize fingerprinter* and *Start* on the second host with authenticated Scylla | passed |
| A real encode (5 s public clip) through the deployed service | outcome `done` on CPU; a representation row exists; the index reserved one point |
| GPU encoder service (`device=cuda`, RTX 2050) on the second host, same workgroup | healthy, calibrated, backed off cleanly on out-of-memory; a third clip encoded on the GPU in 1.0 s |
| `fpctl init` with the GPU requested (RTX 3050) | `admit_cuda` done |

Not verified: the crawler-to-fingerprinter hand-off in containers; the V1 worker role; draining an encoder with work in
flight; result publishing back to crawler2 (publishers hold while no `media-registry` consumer group exists); Scylla
TLS against a real secured node. Stopping an all-in-one container also stops its intake and scheduler, so a separate
encoder alone does not drain the queue. The container's SSRF guard blocks private LAN addresses, so a real encode needs a
public URL (the dashboard does not expose `FINGERPRINTER_ACQUIRE__SSRF_ALLOW_CIDRS`).
