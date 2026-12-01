# File status and recovery

## See the outcome of each file in Fabric

Open **Monitor hub → notebook run → Item snapshots**. The ingestion notebook renders its file-status view on success or failure. Scroll to the **File ingestion status** output. When using the editable notebook viewer, **View → Layout → Outputs only** hides code; the snapshot viewer has fewer display controls. To refresh after a run, execute the separate **status pipeline** and open its output. The **File ingestion status** view shows summary counts and one row per file. Failures appear first; the full Fabric dataframe output contains all files in scope.

| Status | Evidence | Operator action |
|---|---|---|
| Succeeded | Exact expected rows and event uniqueness were verified in Eventhouse | No retry |
| Failed | A matching permanent backend failure was found in SDK reports or Eventhouse failure records | Correct the displayed error; reconcile before approving a retry |
| Pending | Ingestion is not yet verified; queue acceptance alone is insufficient | Refresh and wait within the verification window |
| Needs attention | Verification timed out, or duplicate/excess rows were found | Investigate; do not blindly resubmit |

The table includes **file name, blob path, destination table, expected/observed rows, error code, next action, source-file ID, operation ID, and evidence**. Verified checkpoints retain their original verification timestamp; they are historical proof, not a claim that rows remain after retention expires. For unverified files, the view queries current Eventhouse rows and exact uniqueness.

The status notebook is a point-in-time operational view. Rerun its pipeline to refresh. A successful status activity means the view was retrieved; inspect its per-file statuses to determine ingestion outcomes.

### Actual Fabric view

Captured from the live notebook snapshot on 1 December 2026. The view contains 100 previously verified files and one controlled mapping failure. Storage remained on selected networks throughout this monitoring test; it does not demonstrate successful new original-URL ingestion through that firewall.

![File outcomes with actual and expected rows](../assets/file-ingestion-status.jpg)

Use **Filter by keyword**, enter a filename, source ID or `Failed`, then press **Enter**. The live test returned exactly one matching failed file. Clear the filter to restore the full list. Snapshot visualizers are detached from Spark, so server-dependent options require rerunning the notebook; keyword filtering worked on the captured snapshot.

![Finding the failed file in Fabric](../assets/file-ingestion-filter.jpg)

### Scope and diagnostic coverage

- The configured `ready_prefix` (or explicit `manifest_paths`) limits the view to the intended files. Up to 50 checkpoint manifests are read by default; `read_status(CONFIG, max_manifests=100)` raises this bound. Truncation is reported.
- Fabric's canonical database ID is resolved with `current_database()` because diagnostics may use that ID rather than the display name. SDK errors are matched by database, destination table and source-file ID. The fallback queries `.show ingestion failures` and matches the exact original blob URL, destination table and submission time. SAS query strings are removed **inside Kusto** before returning results; raw details are excluded. The immutable-source contract is required for this correlation.
- The SDK failure helper **peeks at a bounded sample of 32 reports**. It does not consume or durably archive them. It is a bounded diagnostic aid, **not a complete production failure collector**. If a report is absent or expired, the file remains Pending/Needs attention until data verification or investigation resolves it. Never interpret an empty failure queue as success.
- The fallback is limited to 1,000 command-stage failure records and the service's 14-day retention. Some ingestion stages are absent from this command. Truncation/permission warnings appear in the view.
- Files without a checkpoint (for example, a manifest rejected before submission) are outside this view; inspect the ingestion activity error for discovery/preflight failures.
- The notebook reads small manifests/checkpoints under `_ingestion/` in the **existing source container**. No additional control container or Parquet staging is required.

For a complete historical error feed, deploy a durable SDK status collector that acknowledges messages only after persistence, or assess Fabric's native workspace-monitoring ingestion logs. The latter are documented under **workspace monitoring (preview)** and are not a dependency of this reference. This notebook alone must not be described as an exhaustive production ingestion audit service.

## Run health in Monitor hub

**Monitor hub → pipeline run → Notebook activity** shows run health. It cannot by itself show the outcome of each SDK-submitted file. The ingestion notebook remains active until its row/uniqueness verification completes; a queue acknowledgement cannot make it report success.

| Notebook result | Meaning |
|---|---|
| `VERIFIED` | All expected rows and uniqueness checks passed |
| `WAITING_FOR_BATCH` | Threshold not reached; zero submissions |
| `ALREADY_VERIFIED` | Previously verified files skipped |
| `NO_READY_MANIFESTS` | No pending work in scope |
| Error / timeout | Validation, submission or reconciliation needs attention |

[Successful run screenshot](../assets/monitor-hub-success.jpg) · [Controlled recovery screenshot](../assets/monitor-hub-recovery.jpg)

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

[Native ingestion-results log schema](https://learn.microsoft.com/en-us/fabric/real-time-intelligence/monitor-logs-ingestion-results) · [Workspace monitoring availability](https://learn.microsoft.com/en-us/fabric/fundamentals/workspace-monitoring-overview)
