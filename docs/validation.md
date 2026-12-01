# Validation and reproduction

## Measured burst

The original-blob data path was tested live on an existing F64 capacity. The source account was in Germany West Central and the Fabric capacity in Sweden Central. No capacity resize or ingestion batching-policy change was made.

- 10,000 original Parquet files; 10,000 rows/file; 100 million total rows.
- 4,392,006,582 compressed bytes, about 4.09 GiB and 429 KiB/file.
- Two destination tables; exact counts and event uniqueness verified in bounded query groups.
- No Parquet payload downloaded by the ingestion notebook, re-uploaded for ingestion, or saved on the local development machine.

| Stage | Sequential | 8 workers |
|---|---:|---:|
| Metadata checks | 287.12 s | 38.09 s |
| SDK submission | 337.29 s | 96.38 s |
| All rows visible | 655.31 s | 278.62 s |

The optimized run completed exact uniqueness checks and checkpoint persistence in 300.89 seconds. All timings exclude notebook/Spark startup. The same original source files were reused for both destination test sets.

A second 10,000-file submission deliberately failed after all requests were durably recorded. A fresh notebook verified its 100 million rows with **zero SDK resubmissions**. Subsequent replay skipped all 10,000 files. A missing-manifest test failed before submission. No backend failures were returned by the queried failure surface; data verification, not that empty diagnostic result, establishes success.

The measured scale/recovery run preceded the configurable-policy and status-view additions. Those additions passed a separate live 100-file / one-million-row test: pipeline parameters overrode notebook defaults, count/size thresholds submitted nothing while waiting, a manifest over the run cap was rejected, and the eligible batch and status view verified all files. The existing source container was reused for checkpoint metadata. Nine local policy tests also cover maximum-wait flushing, either-threshold behavior and recovery priority. See [policy evidence](../validation/policy-results.json). [Machine-readable scale evidence](../validation/scale-results.json).

## Reproduce in an isolated test destination

1. Provision test tables/mappings and workspace identity as in the deployment guide.
2. In a Fabric notebook, include the reference runtime and run [`validation/generate_cloud_files.py`](../validation/generate_cloud_files.py) with a new `batch_id`. Start with 100 files. It generates Parquet in memory, uploads it directly to Azure, and commits immutable manifests. It never creates local Parquet files.
3. Point the ingestion pipeline's `ready_prefix` at that dataset. Set thresholds that release the batch and retain the usual run caps. Run once with `workers=1` and once with `workers=8` into separate empty test tables.
4. Inspect `VERIFIED`, row/unique counts and timings. Keep notebook startup separate from the measured ingestion function.
5. For recovery, run [`validation/recovery_test.py`](../validation/recovery_test.py) against another isolated empty destination. It deliberately fails. Run the standard notebook with the same configuration to reconcile, then rerun again to confirm zero submissions.
6. Inspect results through Monitor hub and the status notebook. Retain the original dataset only as long as needed for testing; apply your lifecycle policy afterward.

## Limits

This is a **10,000-file burst**, not 10,000 files/second or a sustained capacity limit. CU saturation, concurrent production load, realistic schema variety, alert delivery, narrower RBAC scopes, and AWS/Interconnect throughput were not validated. The inherited test batching policy was 20 seconds / 500 items / 300 MB; per-file ingestion tags affect batching and this is not a universal production recommendation.

The interruption test covers failure after all submissions. Ambiguous partial submission intentionally requires reconciliation; the reference does not claim exactly-once processing across every failure or unlimited historical replay protection.

## Per-file monitoring validation

The live view displayed **100 previously verified files and one confirmed failure** using workspace identity, with selected networks unchanged. An intentionally missing mapping produced `BadRequest_MappingReferenceWasNotFound`; the failed file showed 0 of 10,000 expected rows and a corrective action. The final refresh submitted zero files.

The first checks exposed two monitoring gaps: an empty SDK failure peek despite a backend error, and Fabric diagnostics using the internal database ID rather than its display name. The status reader now supplements queue diagnostics with a sanitized command-stage failure lookup and resolves `current_database()` before correlation. The final pipeline passed; the database-ID regression is included in 18 local tests. Native keyword filtering in the saved Fabric snapshot found exactly one failed file.

These checks validate the file view, not complete failure-log coverage or a new 10,000-file ingestion benchmark. See [sanitized results](../validation/file-status-results.json) and [diagnostic limits](operations.md#scope-and-diagnostic-coverage).
