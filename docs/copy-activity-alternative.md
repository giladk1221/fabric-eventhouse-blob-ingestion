# Alternative: Copy activity (private storage)

Use **scheduled Fabric pipeline → Copy activity → Eventhouse** when the source storage account must stay on selected networks or have public network access disabled. The pipeline reads Parquet with workspace identity and moves the payload through Fabric Data Movement. The [original-blob notebook path](architecture.md) instead submits URLs and lets Eventhouse pull the originals.

![Copy activity architecture](../assets/architecture-copy-activity.png)

This is a sanitized, parameterized adaptation of a validated two-shard POC. The [pipeline definition](../pipelines/copy_activity_alternative.json) is a deployment template, not a newly deployed or benchmarked configuration. AWS Multicloud Interconnect is proposed; live validation covered Storage → Fabric Copy → Eventhouse.

## How it works

1. Each shard has a separate scheduled pipeline with **concurrency = 1** and a disjoint source folder.
2. `Lookup_wm` reads that shard's latest committed watermark from `CopyWatermark` in the KQL database.
3. `Set_hi` fixes the upper boundary from the pipeline trigger time. The default is **TriggerTime − 5 minutes**, matching the measured run's settle interval; `settle_minutes = 0` uses TriggerTime directly.
4. `Copy_window` reads `*.parquet` recursively under the shard's wildcard folder path. It selects blob last-modified timestamps in **[watermark, hi)**, applies the column mapping, and writes rows to Eventhouse.
5. Only a successful Copy allows `Commit_wm` to append `hi`. Lookup uses `max(wm)` on subsequent runs.

The payload travels through **Fabric Data Movement**, not directly from the original URL into Eventhouse. Budget for Data Movement and Eventhouse consumption; orchestration and storage can add costs. There is no notebook or VNet data gateway in this alternative.

## Identity and network

Configure a Fabric workspace identity, a Storage cloud connection using that identity, and an Eventhouse connection using that identity. Bind the connection placeholders before importing or running the template.

| Boundary | Required configuration |
|---|---|
| Pipeline → Storage | Trusted workspace access with a resource instance rule for the Fabric workspace; workspace identity authenticates the connection |
| Storage authorization | Blob Data Reader on the source container is the intended data scope shown in the diagram; the published pipeline prerequisites specify account-scope Blob Data Reader, which the POC used. Validate narrower scope before adopting it |
| Pipeline → Eventhouse | Database Ingestor + Viewer for copying, watermark appends and lookup; a provisioning identity creates tables and mappings |
| Producer → Storage | Separate upload identity and approved connectivity; the proposed AWS route uses Multicloud Interconnect and a private endpoint |

[Trusted workspace access](https://learn.microsoft.com/en-us/fabric/security/security-trusted-workspace-access) supports selected networks and public network access disabled on purchased F capacities. Use the documented resource instance rule setup and keep network configuration under the storage owner's control. This is an authorized firewall exception for the workspace, not evidence that Fabric Copy uses the producer's private endpoint.

In the POC, storage had **`publicNetworkAccess=Disabled` enforced by policy and Copy worked**. Queued ingestion from original URLs failed with `Download_Forbidden` until a public account allowing all networks was used. Trusted workspace access does not extend to Eventhouse's original-URL download. Neither path requires anonymous blob access or shared-key authorization.

## Configure the template

The JSON uses the ADLS Gen2 branch of the Blob/ADLS Copy alternative (`AzureBlobFSReadSettings` and `AzureBlobFSLocation`). For a Blob-only account, select the Azure Blob connector in Fabric and re-export its matching source/location settings; do not merely change the endpoint suffix.

| Parameter / binding | Purpose |
|---|---|
| `storage_account` | Expected account name and part of the watermark key; must match the bound Storage connection |
| `source_container` | ADLS file system / container; default `landing` |
| `shard_prefix` | Wildcard folder path within the container; default `data/calls/s0` |
| `database` / `table` | Destination KQL database and table; default table `Calls` |
| `mapping` | Copy `TabularTranslator` object; defaults to the repository's `EventId`, `SourceFileId`, `EventTime`, `Value` columns |
| `dataIntegrationUnits` / `parallelCopies` | Both default to 32, matching the measured settings |
| `settle_minutes` | Trigger-time settle interval; default 5 |
| `<storage-connection-id>` | Workspace-identity ADLS connection to `https://<storage-account>.dfs.core.windows.net` |
| `<eventhouse-connection-id>` | Workspace-identity connection to `https://<eventhouse-query-host>` for the destination database |

The storage endpoint belongs to the **connection**, not the dataset location. Changing `storage_account` alone does not retarget that connection. Rebind the connection and set the matching parameter together. Keep these deployment parameters administrator-controlled; names embedded in KQL must not contain quotes or KQL fragments. The template's mapping is Copy column mapping, not the notebook's `sdk_parquet_v1` ingestion mapping. Adapt it to the destination schema; the [KQL Copy connector](https://learn.microsoft.com/en-us/fabric/data-factory/connector-kql-database-copy-activity) also supports a separately precreated ingestion mapping when needed.

Create the destination tables using [table setup](../config/setup.kql). With a provisioning identity, create and seed the watermark table **once per source/destination shard**, replacing every placeholder:

```kusto
.create-merge table CopyWatermark (shard:string, wm:datetime)

.set-or-append CopyWatermark <|
print shard='<storage-account>/landing/data/calls/s0/<kql-database>/Calls',
      wm=datetime(<initial-window-start-utc>)
```

The key is `storage_account/source_container/shard_prefix/database/table`. Pick an initial UTC timestamp before the earliest intended source file. Lookup returns no row for an unseeded key, so the Copy's required `firstRow.wm` expression fails instead of silently removing the lower-bound filter. Do not seed a future watermark or reset a live watermark to replay data.

Import the JSON as `pipeline-content.json`, replace both connection placeholders, and read back the definition. Use one pipeline per disjoint shard and destination table; a `Metrics` pipeline needs its own prefix and watermark key. Start with a small isolated dataset, verify row counts and uniqueness, then configure a five-minute schedule. The template does not create connections, grants, tables or schedules, and the existing notebook deployment helper does not deploy this alternative.

## Watermarks and recovery

The [ADLS Copy source](https://learn.microsoft.com/en-us/fabric/data-factory/connector-azure-data-lake-storage-gen2-copy-activity) includes the start timestamp and excludes the end timestamp. Adjacent successful windows therefore meet at the same boundary. The filter uses **blob last-modified time**, not an event timestamp inside Parquet. Keep source files immutable, retain them until ingestion is verified, and choose the settle interval for the producer's write behavior.

A failed Copy leaves the watermark unchanged. The next scheduled run starts at that same lower bound and can include a later upper bound. If Copy wrote some rows before failing, or Copy succeeded but the watermark append failed, that retry can repeat rows. This is **at-least-once recovery, not exactly-once deduplication**. Pipeline concurrency 1 prevents overlapping runs of that pipeline; it does not coordinate two pipelines pointed at the same shard. Keep a single writer per key and use chronological trigger windows.

The measured run had **zero duplicate rows**. That observation is not a guarantee for partial failures or replay. Preserve stable event/file identifiers and reconcile ambiguous outcomes before replaying a window. Unlike this repository's notebook path, the Copy template does not implement per-file submission reconciliation or the status notebook's verification view.

## Measured results

The bounded POC offered **27 files/s for 30 minutes: 48,600 small Parquet files, roughly 0.8 MB each, 100 rows per file**. It used two shards, DIU = 32 and parallelCopies = 32 per Copy, concurrency 1 per pipeline, and five-minute schedules. Storage and generators were in **Germany West Central**; the **F32** Fabric capacity was in **Sweden Central**. This region distinction matters when comparing deployments.

| Measure | Observed result |
|---|---:|
| Files landed / offered | 48,600 / 48,600 |
| Missing files / duplicate rows | 0 / 0 |
| Steady distinct files/s | 13.79 — about 51% of the 27 files/s offer |
| First-arrival latency p50 / p95 | 1,350 s / 1,840 s |
| Data Movement cost on the test day | $13.75 |
| Daily Data Movement total / landed files | ≈ $0.000283/file |

Steady throughput is measured over the final 20 minutes of generation, after a ten-minute warm-up. First-arrival latency uses the timestamp recorded immediately before blob upload to the file's first `ingestion_time()`. Backlog grew during load and drained afterwards. Completing the burst did **not** demonstrate sustained ingestion at 27 files/s.

The cost is the **Data Movement meter only**, normalized from the test day's total by 48,600 landed files. It excludes capacity/Eventhouse and other meters; it is not isolated per-run cost attribution or a pricing guarantee. These are bounded burst results, not a sizing guarantee. More disjoint shards are a scale lever to test, not proof of linear scaling; remeasure throughput, backlog and cost on the intended capacity and regions.

For contrast, **one sustained data point on F32** used a separate notebook/queued-ingestion experiment with the same 27 files/s × 30-minute offer. It measured **4.1 distinct files/s** steady; a live diagnostic showed **3/3 Eventhouse ingestion slots occupied**. At its bounded observation, 28,691/48,600 files had landed with 40.59% duplicate rows. Failed KQL watermark commits caused resubmission, and maintenance-related write protection also occurred. This was a different experimental recovery implementation, not a regression test of this repository's notebook. It does not contradict the [F64 burst](validation.md), whose file shape, capacity, runtime and recovery behavior differ.

## Trade-offs and operations

Choose Copy when restricted storage networking is mandatory and moving payload through Data Movement is acceptable. Choose the notebook when the original-URL network requirement is acceptable and configurable batching, per-file evidence and reconciliation are valuable. Queue submission speed alone is not landed-file throughput; compare both paths on the same workload and account for startup and drain time.

Monitor pipeline runs in **Fabric Monitor hub**, and query destination rows, uniqueness, first-arrival latency and each shard's watermark. Schedule serialization can queue starts when a run exceeds five minutes. A successful Copy and watermark are not substitutes for independent data-quality checks. Disable schedules after a bounded test and pause only capacities owned by that test.

Optionally add a **Fabric Activator** watchdog on pipeline `ItemJobFailed` → rerun pipeline. A separate controlled failure test proved a retry starting **7.4 seconds after failure**. This is an observed action latency, not a retry SLA. Bound retries and reconcile partial writes: concurrency and a success-only watermark do not make every replay duplicate-free. The watchdog is not included in this template.

[Return to the overview](../README.md)
