# Instructor input distribution

Decision: do not commit the supplied PDF, ZIP, extracted instructor code or CSVs.
Distribute the original ZIP/PDF separately through the course's authorized channel.
This avoids copying course materials into a future public repository and avoids
dataset duplication in Git. No remote is configured in Phase 1.

`source-manifest.json` records original names, exact sizes and SHA-256 checksums,
including every ZIP member. Place the unchanged originals at the repository root,
then run `uv run --locked python -m scripts.restore_starter`.
The archive is fully checked before writes: hash, CRC, inventory, expansion bound,
safe paths, link destinations and collisions. Existing identical files are skipped;
different files abort before extraction. No instructor code is executed.

The complete original tree is restored under `vendor/starter/Telecom_Churn/`.
The 13 CSVs are also copied byte-for-byte to the assignment's `data/source/`.
The generator and instructor config remain only in vendor; do not execute them.
Future application code belongs in the top-level app directory.

Source CSVs contain 120,000 profiles and 12 x 85,000 events, dated 2026-11-09
through 2026-11-20. Keep them unchanged. Bronze/Silver/checkpoints/artifacts are
separate, ignored runtime outputs. Phase 2 adds scripts/validate_dataset.py and
immutable Bronze/Silver processing; the manifest still verifies source provenance.
