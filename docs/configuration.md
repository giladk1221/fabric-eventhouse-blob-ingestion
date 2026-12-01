# Configuration

Change batch settings in the Fabric pipeline **Parameters** pane. For a single run, override the values in the run dialog. The Notebook activity passes those values into the tagged parameter cell; no Python edits are required.

## Batch policy

| Parameter | Meaning |
|---|---|
| `batch_trigger` | `files`: minimum count; `size`: minimum total bytes; `either`: either threshold |
| `min_files` | Minimum number of files to submit |
| `min_mib` | Minimum sum of actual compressed Parquet sizes, in MiB |
| `max_wait_minutes` | Flush an eligible smaller batch once its oldest ready manifest reaches this age |
| `max_files_per_run` | Upper bound, up to 10,000 files |
| `max_mib_per_run` | Upper bound for total Parquet size |
| `workers` | Concurrent SDK submissions; 1–16, default 8 |
| `ready_prefix` | Bounded producer/date partition to inspect |

Example policies:

| Objective | Settings |
|---|---|
| Count-driven | `batch_trigger=files`, `min_files=1000` |
| Size-driven | `batch_trigger=size`, `min_mib=512` |
| Balanced | `batch_trigger=either`, `min_files=1000`, `min_mib=512` |

All three also honor `max_wait_minutes`. Minimums must fit within the maximums. The notebook takes **whole manifests**, up to ten per run, rather than splitting their checkpoint state. A single manifest larger than a run cap is rejected with an actionable error; split it at the producer or increase the cap.

Pending submissions bypass minimum thresholds so recovery does not wait for a new batch. A run below threshold returns `WAITING_FOR_BATCH` with zero SDK submissions. That is an intentional no-op, not an ingestion failure.

## Schedule versus ingestion batching

The pipeline schedule determines **when the check runs**. The policy determines **whether and how much to submit**. Maximum wait is evaluated on those checks; actual delay includes the next schedule tick, notebook startup and ingestion latency. A notebook still consumes startup/resources when it checks and finds too little data—choose the polling interval accordingly.

These parameters do not change Eventhouse's [server-side ingestion batching policy](https://learn.microsoft.com/en-us/kusto/management/batching-policy?view=microsoft-fabric). Per-file ingestion tags can force single-blob ingestion and reduce service batching efficiency. This sample prioritizes per-file recovery tracking; benchmark with realistic file sizes.

## Storage and destinations

Set the account, container, workspace-identity object ID, Eventhouse query/ingestion endpoints, database and table names in `config/parameters.json`. The pipeline exposes these values as parameters too.

- Default: `source_container=landing`, `control_container=landing`, `control_prefix=_ingestion`. This reuses one container.
- Optional: use a dedicated control container for narrower write permissions. It is not required for status visibility in Fabric.
- `sas_hours=2` is a sample lifetime. Set it longer than the expected backlog and recovery window, subject to your security policy.
- `verify_timeout_seconds=900` bounds polling after submission; a timeout preserves state and fails the activity.
- Partition/rotate `ready_prefix`; discovery is bounded to 10,000 candidates and ten pending manifests per run. Historical prefixes are not an unlimited catalog.

Keep one orchestration owner and one shared control location for a destination. Changing tables/mapping changes the checkpoint namespace and requires replay/migration review.
