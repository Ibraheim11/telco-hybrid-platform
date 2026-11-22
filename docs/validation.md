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
