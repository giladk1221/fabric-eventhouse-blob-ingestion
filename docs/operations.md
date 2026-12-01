# Monitoring and recovery

## Start in Fabric Monitor hub

Open **Monitor hub → the pipeline run → the Notebook activity**. The run stays active while the notebook verifies Eventhouse data. A queue acknowledgement alone cannot make it report ingestion success.

| Activity outcome | Notebook result | Meaning |
|---|---|---|
| Succeeded | `VERIFIED` | Expected rows and exact uniqueness checks passed |
| Succeeded | `WAITING_FOR_BATCH` | Threshold not reached; zero files submitted |
| Succeeded | `ALREADY_VERIFIED` | Verified files skipped; zero files resubmitted |
| Succeeded | `NO_READY_MANIFESTS` | Nothing ready in this prefix |
| Failed | Error / timeout | Submission, authorization, validation or reconciliation needs attention |

The notebook prints a compact outcome and returns file/row counts and timings in its exit result. A timeout exposes the count and first 20 unverified source-file IDs in the activity error. Configure pipeline-failure and data-freshness alerts in your operational tooling.

## Actual Monitor hub screenshots

Captured from the live validation workspace on 1 December 2026. These show Fabric's run-level status, not a simulated dashboard or per-file status table.

**Successful configurable-batch run:** both the pipeline and its notebook completed successfully. The notebook verified 100 files and one million rows before completing.

![Fabric Monitor hub showing the successful pipeline and notebook](../assets/monitor-hub-success.jpg)

**10,000-file recovery test:** the submission notebook deliberately failed after recording every request. The recovery notebook then verified the data with zero resubmissions, and the recovery-validation pipeline succeeded. The red failure below is the intentional fault injection, not a failed data-validation result.

![Fabric Monitor hub showing the intentional failure followed by successful recovery](../assets/monitor-hub-recovery.jpg)

## View individual files without browsing Storage

Run the **status pipeline** created by `tools/deploy.py`, then open its notebook run output. [`notebooks/ingestion_status.ipynb`](../notebooks/ingestion_status.ipynb) renders:

- A manifest summary with state, submitted files, verified rows and last update.
- A table of files requiring attention: source-file ID, destination table, expected/observed rows and queue acknowledgement.

Use the ingestion pipeline for ingestion pass/fail. The read-only status pipeline succeeds when it retrieves its view, even if that view contains files requiring attention. It runs using the same workspace-identity connection. The default view reads up to 50 checkpoint manifests and reports truncation. It is a bounded operational view, not an unlimited historical audit dashboard. Change the displayed filter to include verified files when needed. This is a reference notebook view; Fabric does not automatically create a native SDK per-file monitoring page.

The storage records are an implementation detail. By default they live in `_ingestion/` in the **existing container**; no additional control container is required. They provide restart state and a run lease, not payload staging.

## Recovery rules

`NEW → SUBMITTING → SUBMITTED → VERIFIED`

- `SUBMITTING` is written before queue submission. Queue acknowledgements are checkpointed in groups of 100.
- `SUBMITTED` means all SDK calls acknowledged; it does not mean the rows arrived.
- A restart reconciles pending data without blind resubmission. Verified manifests are skipped.
- An incomplete or ambiguous batch fails closed. Preserve original IDs/manifests/checkpoints and investigate before manually authorizing a retry. A timeout does not prove an earlier request cannot arrive later.
- A 60-second lease, renewed every 20 seconds, prevents overlapping runs using the same control location and destination configuration. It is not an unlimited exactly-once guarantee.

Check mapping/parsing errors, source availability, SAS expiry and backlog. [`config/diagnostics.kql`](../config/diagnostics.kql) and [`tools/diagnostics.py`](../tools/diagnostics.py) provide sanitized troubleshooting. The SDK helper peeks at a bounded number of failure reports; it is not a durable complete collector. `.show ingestion failures` also excludes some stages. Per-file row reconciliation is the completion authority.

Retain originals/manifests through verification and the agreed replay period; retain checkpoints through the permitted replay horizon. Never reuse a source-file ID for changed content. File replacement is not an Eventhouse row upsert.

[Microsoft ingestion-status semantics](https://learn.microsoft.com/en-us/kusto/api/netfx/kusto-ingest-client-status?view=microsoft-fabric) · [Failure-command coverage](https://learn.microsoft.com/en-us/kusto/management/ingestion-failures?view=microsoft-fabric)
