# Docker container: what was verified (2026-12-08)

Environment: one laptop, Docker with a throwaway compose project (`fptest`, own network and volumes, loopback and
bridge only; no GPU on this host; no internet use beyond the image build). Image built from this tree as
`localhost/fingerprinter-app:dev` (about 9.6 GB). The live crawler2 stack was not touched.

| Check | Result |
|---|---|
| Image builds (digest-pinned base, lock file, baked model) | passed |
| `fpctl init` on empty backends: migrate, runtime profile (cpu), spec, intake, matcher tables, index | passed; `admit_cuda` skipped (no GPU) |
| `fpctl init` a second time | passed, idempotent (found and fixed a kwarg collision in the "already" path) |
| Shape **single** (`full` roles in one container) | healthy; `/healthz`, `/status`, `/metrics` answer; health-check JSON visible in `docker inspect` |
| Shape **split** (six role containers) from clean volumes | all healthy; `init` exit 0 |
| End-to-end encode of a 12 s test clip served over the local Docker network, in both shapes | request reached READY |
| SIGTERM on an idle container | exit 0 in 2 s |
| Unit tests of `fpctl` (`tests/container`, 13) | passed; they cover exit-code policy, hold on 78, SIGTERM forwarding, status server and token, metrics merge, stale health check |
| Host agent suite (146) and Master Control suite (126), frontend type-check and unit tests | passed |

A port collision was found and fixed during this run: the status port (9121) overlapped the role metrics ports; role
metrics now start at 9130.

**Not verified:** GPU encoder (no GPU on the test host); the V1 worker role; draining an encoder with work in flight;
the Scylla authentication and TLS options against a real secured node (the unit-level wiring exists, not a live
test; the later addendum covers Scylla authentication through Control Center); two hosts sharing one deployment
(only the compose syntax of `docker-compose.worker.yml` was checked; the Control Center run below used one container
on a second machine); result publishing back to crawler2 (the publishers correctly hold while no `media-registry` consumer group
exists on the shared Redis).

## Addendum: through Control Center on two machines (2026-12-08)

Master Control on one laptop, a second laptop as the host (its own agent, Redis, Scylla with authentication, MinIO and Qdrant provisioned by Master Control), all on the LAN.

| Check | Result |
|---|---|
| Image moved between machines over the LAN (`docker save` streamed, `docker load`), same image ID on both | passed |
| Master Control *Initialize fingerprinter* on the testing workgroup (one-shot `fpctl init` against authenticated Scylla, Redis, MinIO, Qdrant) | passed; every step done, `admit_cuda` skipped (no GPU requested for the one-shot) |
| *Start* of the all-in-one **Fingerprinter** service on the other host | passed: container running and healthy, six roles up, four dependencies reachable |
| `GET /workgroups/{id}/services/{sid}/app-status` (docker.inspect with `health_output` through the rebuilt agent) | passed: container facts and the application's own status document, including intake and index capacity |
| Two bugs found only by this run | an init wait of 900 s above the agent's maximum of 600 (fixed); the dashboard read `limit` where the field is `max_points` (fixed) |
| A real encode through the deployed service: one 5 s public (CC0) clip, request published to the managed Redis with its own credential | passed: `encode_attempt_log` shows outcome `done`, device `cpu`, host `Dhanush-Ubuntu`, 7.1 s; a `representations` row exists; the index reserved one point |
| NitKit's GPU in Control Center: NVIDIA container toolkit 1.20.2 installed, `nvidia` runtime added to Docker by a config reload (no container restarted), the agent recreated with the GPU overlay | the host now reports `nvidia_runtime: true` and the GPU `detected_healthy` |

| `fpctl init` with the GPU requested (Initialize with `gpu: true`) on the first host | passed: `admit_cuda` done (RTX 3050) |
| Docker needed a full daemon restart on the second host before the `nvidia` device driver was usable (a config reload registers the runtime but not the driver) | after the restart every container returned healthy |
| Encoder service with `device=cuda` on the second host (RTX 2050, 4 GB, shared with a desktop process), same workgroup as the first host | passed: container healthy, device reported, calibrated on the GPU, backed off cleanly on out-of-memory warnings |
| Third clip (330 KB public) with both hosts' encoders present | encoded on the second host: device `cuda`, 1.0 s (the first two clips: 7.1 s and 60.1 s on the first host's CPU) |

Found by this run and fixed in Master Control: a service whose first create failed could not be started again (it tried to start a container that did not exist); a database lock could leak a data-browser stream slot; the SQLite wait is now 30 s.

A real encode needed a public URL: the container's SSRF guard blocks private LAN addresses, and the dashboard does not expose `FINGERPRINTER_ACQUIRE__SSRF_ALLOW_CIDRS`.

**Not verified here:** the crawler-to-fingerprinter hand-off; the V1 worker role; draining an encoder with work in flight; result publishing back to crawler2. Stopping the all-in-one container also stops its intake and scheduler, so a separate encoder alone does not drain the queue.
