# Phase 1 validation - 2026-11-22

## Completed local checks

- Re-read all eight PDF page content streams and every starter text asset before
  implementing. ZIP CRC passed; original PDF/ZIP hashes match source-manifest.json.
  Visual PDF rendering was unavailable with installed tools.
- Full extraction preflight passed. Restored 19 original members under vendor and
  copied 13 source CSVs byte-for-byte. Repeat restore reports 0 files, no overwrites.
- uv 0.13.7 resolved uv.lock and installed 22 lightweight development packages into
  .venv using managed CPython 3.11.18. No runtime Python dependencies installed.
  `uv sync --locked` and `uv lock --check` passed.
- `uv run --locked python -m pytest`: 12 passed, including malicious path rejection,
  all-collision preflight, idempotent restoration, source hashes, structure,
  Compose limits and settings/secret handling.
- `uv run --locked python -m ruff check .` and
  `uv run --locked python -m black --check .`: passed.
- `uv run --locked python -m pre_commit validate-config`: passed. Git hooks were
  not installed. CI has been prepared but not executed on GitHub.
- `docker compose config --quiet`: passed with a process-local validation password;
  `docker compose config --services`: postgres only. The placeholder is not a
  database credential and is never saved as one.
- Git ignore checks passed for .env, .venv, original ZIP/PDF, vendor, source CSVs,
  generated model artifacts and streaming checkpoints. No remote exists.

## Environment limitations

Git's newly created .git directory is owned by the managed sandbox identity.
Windows denied an attempt to set only that directory's owner to the normal user.
Use the exact-path command-scoped safe.directory option documented in README;
no global Git configuration was altered.

Windows application control intermittently blocked console launchers and a Black
extension import. Standard Python module invocations subsequently passed. A
pre-existing system pytest temporary directory was inaccessible; the successful
run used PYTEST_DEBUG_TEMPROOT pointing to the project's ignored tmp directory.

Docker reports 3,998,908,416 bytes total memory (3.72 GiB). During image download,
Windows free physical memory was about 0.78 GiB. This supports staged future
service operation; it is not proof that the complete assignment fits concurrently.

## PostgreSQL runtime checks

- Started only postgres using `docker compose up -d --wait postgres`; healthy.
- Image validated: postgres:16.6-bookworm, now pinned in Compose to
  sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36.
- Reapplied init.sql successfully. Then reran its DDL inside verify.sql's populated
  fixture transaction, stripping only the outer BEGIN/COMMIT of init.sql. Existing
  fixtures survived; all primary/FK/check constraints and replay/upsert checks passed.
- Verification rejected duplicate customers, orphan daily rows, mismatched risk
  levels, NaN probabilities, inconsistent live flags and infinite usage.
- Fixtures rolled back. All four application tables contain 0 rows, as expected
  before ingestion. The analytics schema exists without a premature Gold relation.
- Observed database memory: 26.07 MiB after startup and 29.15 MiB during verification,
  within the 384 MiB hard limit. These are idle/foundation measurements, not load tests.
- Saved the generated database password to ignored .env without exposing it in logs.
  Reuse this .env with the existing volume; changing its password alone does not
  change an initialized PostgreSQL role's password.
- Stopped PostgreSQL after testing: Exited (0). Container, named volume and image
  remain intact. No later-phase services were launched; no resources were deleted.

The additional populated-schema rerun can be reproduced in PowerShell while the
database is running:

```powershell
$body = [regex]::Replace((Get-Content -Raw infra/init.sql), '(?m)^(BEGIN|COMMIT);\r?$', '')
$verify = (Get-Content -Raw infra/verify.sql).Replace('DO $$', ($body + [Environment]::NewLine + 'DO $$'))
$verify | docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1'
```

# Phase 2 recovery and verification - 2026-11-23

Decision: **WARN**. Fixture and prepared-subset integration pass; full-data
Spark/PostgreSQL integration remains unexecuted because the existing memory gate
fails. No genuine remaining Spark failure was found, so implementation was retained.

## Recovery

Branch: feature/repository-foundation; HEAD: a171329. Existing Phase 2 tracked
changes and untracked implementation files were preserved. No commit, push,
merge, reset, clean, stash, pruning, source replacement or volume removal occurred.
The previous corrected run completed: 41 passed in 79.63 seconds, exit 0,
OOMKilled=false. Its original subset load inserted 200 customers and 201 daily
rows; its rerun inserted zero. All original logs remain under runtime/.
Docker Desktop was stopped at recovery; it was started, existing images and
containers inventoried, and only the existing PostgreSQL container restarted.

## Fresh checks actually executed

- Linux batch pytest: **41 passed, 0 skipped, 0 failed**, 76.17 seconds.
  Breakdown: dataset 19, foundation 12, PostgreSQL ingestion 4, Spark 6
  (one Spark test also exercises PostgreSQL). This is one suite, not additive
  counts for separate Spark and PostgreSQL suites.
- Windows pytest: **31 passed, 10 skipped, 0 failed**, 1.36 seconds in the
  recorded run. Integration flags are absent on Windows; skips are not passes.
- Ruff check passed. Black check passed in Linux: 14 files unchanged.
  The initial Windows Black attempt was blocked by Application Control on a
  compiled extension; the existing Linux image supplied successful verification.
- uv lock --check --offline passed: 29 packages resolved. Base and batch-overlay
  Compose config --quiet passed. Git diff --check passed.
- Independent streaming subset validation and CSV group counting confirmed
  **200 profiles, 272 unique events, 201 customer-day groups**, zero errors.
  No expected counts were changed.
- Both fresh subset executions exited 0, took 20.52 seconds each, and reused
  identical Silver manifests and Parquet checksums. Each consumed 200 customer
  rows and 201 daily rows and inserted **0/0** because the prior load exists.
  Thus this recovery verified replay twice; the original first-load evidence
  remains in subset-first.log rather than being presented as a fresh insertion.
- All 13 full-source CSV and Bronze checksum pairs match source-validation.json,
  retaining the validated 120,000 profiles / 1,020,000 historical events.
  This checksum reconciliation is not a full-data Spark integration run.

## Database and resources

Before and after replay: raw.customers **200**, raw.daily_activity **201**,
raw.live_events **0**, serving.predictions **0**. SUM(event_count) = **272**.

Verified batch limits: 512 PIDs, 1 CPU, 1,610,612,736-byte memory and equal swap
limit. JAVA_TOOL_OPTIONS=-XX:ActiveProcessorCount=1 -Xss512k. Spark uses local[1],
512 MiB driver, four shuffle partitions, dispatcher/client/server thread pools
of two, 16 MiB input partitions, no automatic broadcast, adaptive execution or UI.
Fresh integration container exited 0 with OOMKilled=false; sampled memory peak
569,481,625 bytes. Subset peaks: 346,973,798 / 344,037,785 bytes; neither run
triggered the existing low-memory abort. PostgreSQL used 42.34 MiB / 384 MiB
at the final sample. Samples are observations, not guaranteed absolute peaks.

Full-data gate: host available **927,215,616 bytes**, below required
**1,610,612,736 bytes**; WSL available **3,102,576,640 bytes**, above required
**2,147,483,648 bytes**. Full-data Spark/load and its rerun were **NOT RUN**.
Host total: 8,373,600,256 bytes; WSL/Docker total: 3,998,904,320 bytes.
WSL reports 1 GiB swap, unused at the final sample; batch gets no extra swap.

After verification PostgreSQL was stopped cleanly (exit 0) to release memory.
All four fresh check containers exited 0; the original failed container remains
for diagnosis. All images and the named postgres_data volume remain intact.
Docker Desktop remains running. No later-phase services were implemented.

## Evidence and reproduction

Fresh evidence (ignored local files; no credentials recorded):

- runtime/recovery-integration.log and recovery-integration-metrics.json
- runtime/recovery-subset-first.log / recovery-subset-rerun.log and their metrics
- runtime/recovery-subset-source-validation.json
- runtime/recovery-full-source-checksums.json
- runtime/recovery-full-run-gate.json and recovery-summary.json
- runtime/recovery-20261123-{startup,inventory,postgres,quality,black,db-before,final-state}.log

The original runtime/run_checked_fixed.py records exact Compose commands, polls
host memory, saves container memory samples, aborts below 300 MiB host available,
and permits full execution only above both existing memory thresholds. Recovery
executed the same collector with new recovery-* labels and gate filename in
memory, leaving the original script and evidence unchanged. To repeat, use new
unique labels/filenames; its exclusive-create writes intentionally reject reuse.
README documents the direct fixture and full-source commands. Start the existing
PostgreSQL container before replay; keep the existing .env and volume.

Remaining blocker: enough host memory to pass the unchanged full-data gate and
then execute full-data Spark publication, atomic raw load and idempotent rerun.
Do not infer full-data success from fixture/subset results. CI remains unexecuted.


## Full-data eligibility recheck - 2026-11-23T12:17:43.883386+00:00

Decision: **WARN**. Full-data batch integration and its idempotent rerun were
**NOT RUN** because the unchanged host memory gate failed. Available host RAM:
**1,385,336,832 bytes**; required: **1,610,612,736 bytes**.
WSL available RAM: **3,171,983,360 bytes**; required:
**2,147,483,648 bytes**. No thresholds or WSL settings changed.

Branch remains feature/repository-foundation at a171329; all existing tracked
and untracked Phase 2 changes remain. Docker batch image and PostgreSQL named
volume are present; PostgreSQL remains stopped with exit 0. The prior successful
integration container still reports exit 0, OOMKilled=false, 512 PIDs and
1,610,612,736-byte memory/swap limits. No containers were started in this recheck.
Prior runtime evidence files were inventoried with sizes and SHA-256 hashes in
`runtime/full-data-recheck-20261123T121744346947Z.json`.

No tests or database queries were rerun. The previously verified 41 passing
integration tests and database counts (200 customers, 201 daily rows representing
272 events) remain prior evidence, not new measurements. Full-data counts, Silver
reconciliation and database replay remain unverified pending sufficient memory.
No implementation, source data, Git history or Docker resources were changed.


## Phase 2 finalization - 2026-11-23

Decision: **WARN** overall; the finalization checks pass and the implementation is
ready for the authorized local Phase 2 commit. Full-data Spark/PostgreSQL
integration remains **NOT TESTED**; no full batch was invoked during finalization.
The latest full-gate check initially observed 1,816,584,192 bytes host available
and 3,247,579,136 bytes WSL available, meeting the unchanged thresholds at that
instant. This eligibility measurement is not full-data execution evidence and
does not invalidate the earlier failed gate measurements.

Completion records now use a unique same-directory pending file, flush/fsync and
os.replace. Pending files are ignored. Malformed/incomplete completion records
are preserved under unique invalid-marker names and a fresh attempt may be built;
completed outputs with changed/unlisted Parquet are refused. No existing attempt
is deleted. The completion helper is included in the Silver code fingerprint,
so this change does not overwrite or silently reuse the previous code's output.

The tracked scripts/run_integration.py replaces reliance on the ignored prototype
for future runs. From the Windows host run:

```powershell
uv run --locked python -m scripts.run_integration check
docker compose up -d --wait postgres
uv run --locked python -m scripts.run_integration tests
# Optional full-data batch and rerun; NOT executed in this finalization:
uv run --locked python -m scripts.run_integration full
docker compose stop postgres
```

Full-data gates remain host >= 1,610,612,736 bytes and WSL >= 2,147,483,648
bytes, checked again before each full run. A separate fixture admission gate
requires 768 MiB host / 1 GiB WSL. During either run host free memory below
300 MiB, a failed host probe or unhealthy PostgreSQL aborts the owned batch
container. The default WSL distribution is used; host RAM is explicitly measured
on Windows. No credentials or machine-specific filesystem path is hardcoded.
Evidence goes to unique ignored runtime/integration-<id>/ directories.

New targeted checks: **17 passed** (11 completion-record/interruption cases, six
runner gate/monitor cases). Windows fast suite: **48 passed, 10 expected
integration skips**, 1.61 seconds. Fresh Linux Docker suite: **58 passed,
0 skipped, 0 failed**, 79.39 seconds. These targeted cases are included in the
58-test suite, not additional independent coverage counts.

Ruff, Linux Black (18 files unchanged), uv lock --check --offline, base/overlay
Compose config --quiet and Git whitespace checks passed after formatting. An
initial line-length finding was fixed. An initial runner invocation refused
PostgreSQL while its health check was still starting; after waiting for health,
the monitored suite passed. No required check remains failed.

Monitored suite evidence: runtime/integration-14501e1fc48a49cfbd177dcc80ce39f1/.
Sampled peak memory **565,287,321 bytes**, max PIDs
**276**, minimum sampled host availability
**833,757,184 bytes**. PostgreSQL was healthy throughout;
container exit 0, OOM=false, PID limit 512 and memory limit 1,610,612,736 bytes.
Samples are observations rather than absolute peaks.

Post-test database query: customers 200, daily_activity 201, represented events
272, live_events 0, predictions 0. Tests used rollback-only isolated schemas;
no fresh real-subset replay was needed for this finalization. The previous real
subset ingestion/replay evidence remains historical. PostgreSQL was stopped
cleanly after checks; all containers, images and persistent volumes were retained.

Rechecked original PDF/ZIP, all 19 restored starter members, all 13 source CSVs
and corresponding Bronze checksums: unchanged. Git ignore audit covered 120
local artifacts; all ignored, including secrets, source datasets, Parquet and
runtime evidence. No actual .env secret value or common credential pattern was
found in reviewed commit candidates. Evidence also includes runtime/finalize-
quality-20261123.log, finalize-quality-exits-20261123.json, finalize-hygiene-
20261123.json, finalize-db-state-20261123.log and finalize-integration-summary-
20261123.json. No GitHub CI, full-data run or later-phase implementation is claimed.
