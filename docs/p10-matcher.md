# P10 vector index and matcher (`fingerprinter/`, phase P10)

Local guide for developing, testing and running the P10 matcher: the
derived vector index (Qdrant), matching in both directions with ANN
candidate reduction and temporal verification, index generations, the
mutation/recovery protocol and the P10 reconciler.

**Status:** implemented; the unit and integration suites (`tests/p10`) pass against the real
stack. **The M3 exit gate is not passed:** level-5 equivalence recall fails (0.933 against 1.0),
and capacity (E-R1), calibration and the V1 end-to-end comparison are blocked on hardware,
labelled data or owner decisions. `match.found` publication is held and no technique version
is calibrated. The same status holds for FP-05 (payload-field and score-threshold search
optimisations, merged in code, E-R1 re-benchmark gate not met).

## 1. Boundaries

- P10 code lives in `fingerprinter/` next to P9 and reads P9 tables only
  (`representations`, `representations_by_spec`, `targets`,
  `target_representations`); it writes only its own tables
  (`fingerprinter/p10db.py`), its own `stream_registry` row
  (`match.found.v1`) and `retire_guard(spec, 'p10-index')`.
- No crawler2 code or contract changes; `match.found` 1.0 is used as is.
- V1 (`matching/`, `worker/`, …) is untouched.

## 2. The index service (dev)

Qdrant 1.15.1, pinned by digest, owned by the fingerprinter
(`deploy/qdrant/compose.yaml`): loopback ports 16333 (HTTP) and 16334
(gRPC), API key, hard 1.5 GiB memory limit with no swap, 2 CPUs.

```bash
cd ~/anti_piracy/fingerprinter
umask 077; printf 'FINGERPRINTER_INDEX__API_KEY=%s\n' "$(head -c 24 /dev/urandom | base64 | tr -d '/+=')" > deploy/qdrant/.env
sg docker -c "docker compose -f deploy/qdrant/compose.yaml --env-file deploy/qdrant/.env up -d"
```

`deploy/qdrant/.env` is untracked (`.gitignore`). The index is derived
state: deleting the volume loses nothing an `index rebuild` cannot restore.

## 3. Configuration

`FINGERPRINTER_<SECTION>__<FIELD>` as for P9 (`fingerprinter/config.py`).
P10 sections: `index` (Qdrant URL/key, capacity ledger, generation timing),
`matching` (candidate policy, verification, tasks, publication) and
`matcher_reconcile` (backstop scans, repairs, audits). Start-up refuses
inconsistent bounds (e.g. `index.max_points` other than the provisional
250,000 unless `index.max_points_evidence` is the path of a **passing,
gate-eligible E-R1 report** whose measured total is ≥ the value (CAP-8),
`drain_grace_s` below `2 × active_ttl_s + task_lease_s`, `k0 > k_max`, an
unknown `matching.equivalence_rule`). `matcher run` also refuses to start
when a candidate floor exceeds the configured technique's `s_seg` (a floor
above `s_seg` would drop confirmable pairs).

Notable defaults: `index.search_ef` 384 (minimum HNSW ef; with ef = k, queries inside dense
near-duplicate clusters missed their own neighbourhood), `matching.k_max_b`
4096 (a target segment of a much-copied film has up to 3,208 true
neighbours ≥ 0.70 at 19x; 512 saturated every direction-B run), and the
adapter requests uncompressed responses (`accept-encoding: identity`;
gzip made small searches take ≈ 40 ms). `matching.equivalence_rule`
selects an immutable equivalence rule version (`equiv/v1` default,
`equiv/v2` registered; links of a non-v1 rule are keyed
`<technique>+<rule>`).

`matching.lowinfo_max_attempts`
(default 5) — consecutive failed low-information refreshes before the refresh
row is BLOCKED (`fingerprinter_lowinfo_refresh_failures_total`); the filter
itself stays disabled (`matching.lowinfo_enabled = false`).

## 4. Tests

```bash
cd ~/anti_piracy/fingerprinter
env/bin/python -m pytest -p no:cacheprovider tests/p10 -q          # unit tests only (integration skip)
. scripts/p10-env.sh                                                # crawler2 stack + dev Qdrant
env/bin/python -m pytest -p no:cacheprovider tests/p10 -q          # unit + integration against the real pinned services
```

`scripts/p10-env.sh` uses keyspace `fingerprinter_it_p10`, Redis prefix
`fpit10:` and buckets `fp-it10-*`; every test wipes that keyspace, uses its
own collection prefix (`index.collection_prefix`) and deletes the Qdrant
collections it created. Several deployments may share one Qdrant instance
only with distinct `FINGERPRINTER_INDEX__COLLECTION_PREFIX` values; the capacity ledger assumes one deployment per instance.

## 5. Evaluation harness

The P10 evaluation and capacity scripts (ANN recall, E-R1 capacity, equivalence tuning, M3 live run) were
used to produce the gate evidence and are no longer kept here. Two result files remain because
code and tests read them: `benchmarks/p10-index/results/tune-eval.json` (the calibration input of
`match params-register`) and `benchmarks/p10-index/results/equiv-tune.json` (read by
`tests/p10/test_verify.py`). Vector caches and per-pair logs live outside git in
`~/anti_piracy/datasets/p10/`.

Search-side optimisations in the code (FP-05): candidate searches request only the payload keys they use
(`SearchRequest.payload_fields`; `CANDIDATE_PAYLOAD_FIELDS`, `LOWINFO_WITNESS_FIELDS`) and push the policy floor into
Qdrant as `score_threshold` (`candidates.py`). Stored payloads, collection configuration and
`index.max_points` (250,000, provisional) are unchanged. Tests: `tests/p10/test_fp05_payload_fields.py`.

## 6. Modules

| Module | Responsibility |
|---|---|
| `vindex.py` | `VectorIndex` protocol, `QdrantIndex` REST adapter, point ids, seq-bounded filters, typed errors |
| `p10db.py` | P10 tables, additive columns |
| `p10ctx.py` | shared context, subjects, the one liveness predicate, SHA-verified artifact LRU |
| `generations.py` | generation state machine, reader pointer (static column), promotion batch, build lease |
| `capacity.py` | capacity ledger: reservation before writes, rebuild admission batch, audit (the only lowering path) |
| `indexing.py` | mutation protocol with pre-count, builder / catch-up / validation / manifest digests, verification pass, DRAINING retirement |
| `recovery.py` | `index_repairs` occurrences, repair, run bumps, close/resolve, `recovery_open` / `recovery_unresolved`, `settled` |
| `candidates.py` | pinned search step with deadline, adaptive k, per-hit exclusion, grouping, caps, saturation |
| `verify.py` | `temporal/v2`, `equiv/v1` |
| `confidence.py` | immutable technique versions, calibration status, confidence |
| `lowinfo.py` | `lowinfo/v1` records, usable-flag check, refresh, full recomputation — implemented, **not enabled** |
| `matching.py` | run-fenced tasks, due index/queue, run steps, match/equivalence commits via intents, held `match.found` |
| `discovery.py` | hint reader, `reps` and `targets` backstop scans |
| `p10system.py` | wiring, P10 reconciler passes, `matcher run` loop, `index init/drop`, status |
| `p10cli.py` | operator commands |

## 7. Operating the matcher

First-time setup of a keyspace that already has the P9 schema and a default spec:

```bash
python -m fingerprinter matcher migrate                          # P10 tables, match.found.v1 registry row (held), ledger
python -m fingerprinter match params-register --version 2.1 --from benchmarks/p10-index/results/tune-eval.json
python -m fingerprinter index init --spec <spec digest>          # retire_guard(spec, 'p10-index')
python -m fingerprinter index rebuild --spec <digest> --role target --promote   # target role first
python -m fingerprinter index rebuild --spec <digest> --role media --promote
```

Service roles: `python -m fingerprinter matcher run` (task workers) and
`python -m fingerprinter matcher reconcile` (hint reader, backstop scans,
intents, verification, generations, repairs, capacity audit; `--once` for one
forced pass). P9's `reconcile run` is not involved. Stopping both stops P10;
P9 is unaffected.

| Command | Purpose |
|---|---|
| `index status` | generations, pointer, entry states (incl. `BLOCKED:capacity`), ledger, recovery counters |
| `index check --spec D --role R [--generation G]` | verification pass + manifest digest vs. the artifact-only digest (exit 1 on a difference or a short subject) |
| `index audit --spec D --role R --generation G` | request a per-subject audit (`audit_state = REQUESTED`) |
| `index activate …` | promote a READY generation (single LWT batch, detection-fenced) |
| `index drop --spec D` | retire and delete every generation, remove intents and the retire guard |
| `match status <subject> --spec D` | `settled` or `provisional` with reasons (exit 1 when provisional) |
| `match summary`, `match show --content C | --target T` | task states, stored decisions, unpublished count |
| `match rerun|retry <subject> --spec D --kind K [--raise-cap N]` | audited run bump (retry of a FAILED task) |
| `match publish-held --version V` | release held decisions — refused unless the technique version is CALIBRATED |
| `equivalence show|revoke` | level-5 links (revocation keeps the evidence) |
| `lowinfo status|refresh --spec D` | classification records (no effect while `matching.lowinfo_enabled = false`) |

## 8. What an operator sees

| Situation | Where |
|---|---|
| no match, settled | `match status` → `settled` (own runs DONE, `recovery_open = 0`, `recovery_unresolved = 0`) |
| incomplete search | task `INCOMPLETE` with `incomplete_reason` (`saturated_segments=n`, `candidate_cap truncated=n`, `verification_failed=n`); `match status` → `provisional (…)`; `fingerprinter_match_incomplete_total` |
| index down / generation missing / capacity | task `WAITING_INDEX` with `waiting_reason` `unavailable` / `missing` / `capacity`; `fingerprinter_match_waiting_index_total`, `fingerprinter_index_unavailable_total` |
| capacity rejection | entry `BLOCKED:capacity`; rebuild returns `CAPACITY_BLOCKED` with the requirement; `fingerprinter_index_capacity_blocked_total` |
| stale / orphan / dead-subject points | `fingerprinter_index_verify_stale_total`, `…_orphans_total`, `…_stale_candidates_total`; candidates `DROPPED` |
| recovery in progress | `index_repairs` rows OPEN/REPAIRED/RERUN_PENDING; `fingerprinter_match_recovery_open`; generation `suspect_since` |
| unresolved recovery | CLOSED rows with `resolution = PENDING`; `fingerprinter_match_recovery_unresolved`; every negative of the spec provisional |
| held publication | `matches.published_at` null; `match summary` → `unpublished`; `fingerprinter_match_unpublished_uncalibrated` |
| subject's own data invalid | task `FAILED` with `failure` (`artifact_corrupt`, `artifact_missing`, `invalid_vector`), error log line |
| rebuild progress / failure | `index status` generation states; `fingerprinter_index_build_progress`; FAILED generation with `failure` |
| repairs not succeeding | OPEN `index_repairs` rows at `matcher_reconcile.repair_max_attempts`; `fingerprinter_index_repairs_blocked{role}` |
| low-information refresh | `lowinfo status`: refresh state `DONE` / `TRUNCATED` (a PARTIAL record) / `WAITING_INDEX` (a member not yet applied) / `PENDING` / `BLOCKED` (`attempts`, `last_error`) |

Structured JSON log lines (`fingerprinter.matching`, `.recovery`, `.indexing`,
`.discovery`) carry subject, kind, spec, run and generation; no media
content or credentials are logged.

## 9. Troubleshooting

- *Tasks stay `WAITING_INDEX(missing)`*: the spec/role has no ACTIVE generation — run `index rebuild … --promote`.
- *`CAPACITY_BLOCKED`*: the projected generation does not fit `max_points − margin`; the limit may only be raised to a value measured by E-R1 (`index.max_points_evidence`).
- *`index check` reports a manifest mismatch*: the generation differs from the artifacts; rebuild (a new generation number), never edit points by hand.
- *Rebuild stays CATCHING_UP with `CAPACITY_BLOCKED` and `blocked_rows`*: subjects beyond the generation's admission could not reserve ledger capacity; free capacity (retire an old generation, `index drop --generation`, let the audit run) and rerun the build — never promoted with blocked rows.
- *`lowinfo` refresh BLOCKED*: it failed `matching.lowinfo_max_attempts` times in a row (it is still retried); read `last_error`, fix the index/storage cause, or run `lowinfo refresh --spec D`. Matching is unaffected while the filter is disabled.
- *`match publish-held` refused*: the technique version is not CALIBRATED (2.1 is UNAVAILABLE).
