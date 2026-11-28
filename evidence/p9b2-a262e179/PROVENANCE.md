# Phase 9B.2A evidence provenance addendum

This records a genuine synthetic-fixture integration run, not an original
instructor-data run. Execution project: `p9b2-a262e179`.
Source commit: `972d7c29d4a66435e829cc6d7a01bd399fa9b219`.

## Observed scope

The run used 80 synthetic customers and 160 historical customer-day rows.
It exercised real Spark historical ETL, PostgreSQL, dbt build (43/43) and
subsequent tests (40/40), synthetic fitted-model publication, real Kafka
publication, and real Spark Structured Streaming. Duplicate replay left one
stored live event; worker reruns retained one latest stored prediction.
Real FastAPI and Streamlit checks were performed. Perfect synthetic holdout
metrics do not imply real-world model performance.

## Provenance caveats

- `fixture-recipe.txt` is an excerpt, not a standalone executable script.
- `phase9b2_verify.py` is the final corrected script, not all earlier versions.
- Screenshot inventory timestamps indicate file collection, not independently
  verified capture times. Neither screenshot has an EXIF capture timestamp.
- `preflight-and-limitations.json` is a reconstructed summary.
- The root-image TLS failure transcript is not included in this package.
- The earlier historical UI retry alone does not prove successful form
  submission. Corrected submission evidence is in `api-ui-live.txt`.

## Screenshot interpretation

`streamlit-stored.jpg` shows readiness and one stored customer with approximately
5.3% average stored probability. The detailed table lies below the captured
viewport. `streamlit-manual.jpg` shows twelve manual inputs and an 87.8% High
result for a separate manual input. These are different inference examples and
must not be presented as the same prediction.

## Remaining limitations

Both Airflow DAGs have NOT been executed in this evidence run. No Airflow run
IDs or DAG-success screenshots exist in this package. Root Docker image build
is NOT VERIFIED. Original instructor data and the trusted original fitted model
were unavailable in the cloud run. None of these results establishes original
instructor-data end-to-end execution or original-model performance.

## Integrity and preservation

Raw transcripts and screenshots are preserved unchanged. `inventory.json`
contains hashes for the original 29 reviewed entries; the inventory itself is
the thirtieth reviewed file. Its SHA-256 is
`dce0eb32936d700bd9f981b750e5d7149ae4ed3d6f7d313fd6dfcfb9737c3816`.
Those original 30 files total 241,324 bytes.

This addendum is intentionally outside the original inventory and is separately
identified as `PROVENANCE.md`; the original inventory has not been modified.
The 21 ignored duplicate `.log` files and private runtime artifacts are excluded
from this preservation commit.
