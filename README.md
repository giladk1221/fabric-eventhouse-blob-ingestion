# Fabric Eventhouse · Original Blob Ingestion

Ingest original Parquet files from Azure Storage into Eventhouse using a **Fabric pipeline, a workspace-identity Python notebook, and queued ingestion**. Configure batches by file count, size, or maximum wait. Monitor the outcome inside Fabric.

**Start here:** [Implementation review](docs/review.md) · [Deployment](docs/deployment.md) · [Validation evidence](docs/validation.md) · [Per-file monitoring](docs/operations.md)

![Architecture](assets/architecture.png)

**Network requirement:** the validated direct-URL flow requires the Storage public endpoint to allow **all networks**. Blob authorization is still required; anonymous access and shared-key authorization remain disabled. A private endpoint can coexist for AWS uploads. This reference does **not** make Eventhouse's download work through a selected-networks firewall.

## How it works

1. The producer uploads immutable Parquet files and publishes a small ready manifest.
2. A scheduled pipeline passes editable batching parameters to the notebook.
3. The notebook checks the batch policy and queues each eligible original URL with `ingest_from_blob`.
4. Eventhouse reads the original blobs using short-lived, read-only user-delegation SAS and applies the table mapping.
5. The notebook verifies per-file row counts and event uniqueness before reporting success.

The notebook does not download or re-upload Parquet. Recovery metadata lives under `_ingestion/` in the **existing container**. No separate control container, Copy activity, shortcut, Azure Function, or streaming ingestion is required.

## Alternative: Copy activity (private storage)

Use a scheduled Copy pipeline when storage must stay on selected networks or have public network access disabled.
Workspace identity and trusted workspace access authorize the read; Fabric Data Movement transports the payload to Eventhouse.
A per-shard watermark advances only after Copy succeeds. The measured two-shard burst landed all 48,600 files with no duplicate rows, but fell behind the input rate during load.
See [configuration, recovery boundaries and measured results](docs/copy-activity-alternative.md).

![Copy activity architecture](assets/architecture-copy-activity.png)

| Path | Storage network requirement | Who moves the bytes | Dedup / recovery | Measured throughput and scope |
|---|---|---|---|---|
| Original-blob notebook | Public endpoint allows all networks | Eventhouse pulls original URLs | Per-file verification and reconciliation; verified replay submits zero files | F64 burst: 10,000 files visible in 278.62 s with 8 workers, excluding startup; not a sustained rate. Separate F32 experiment: 4.1 files/s steady, different recovery implementation |
| Copy activity | Selected networks / public access disabled with trusted workspace access | Fabric Data Movement reads and writes payload | Success-only watermark; at-least-once replay can duplicate partial writes | F32, two shards: 13.79 files/s steady; 48,600/48,600 eventually landed with zero duplicates; backlog grew at 27 files/s input |

## Quick start

1. Follow [deployment prerequisites](docs/deployment.md): workspace identity, published Python environment, Storage grants, and Eventhouse tables.
2. Copy [`config/parameters.example.json`](config/parameters.example.json) to `config/parameters.json`; set your resource values and batch settings.
3. Import [`notebooks/original_blob_ingestion.ipynb`](notebooks/original_blob_ingestion.ipynb), attach the environment, and connect a pipeline Notebook activity using **workspace identity**. The [deployment helper](tools/deploy.py) can create the notebook and parameterized pipeline through Fabric REST.
4. Upload a ready manifest matching [`config/ready-manifest.example.json`](config/ready-manifest.example.json). The example sizes/counts are placeholders; use actual file metadata.
5. Run the pipeline, check **Fabric Monitor hub**, then configure its schedule. Use the [status notebook](notebooks/ingestion_status.ipynb) for a readable per-file view.

## Change batching without editing Python

Edit pipeline parameters or override them for a run. Example defaults:

| Setting | Default | Purpose |
|---|---:|---|
| `batch_trigger` | `either` | `files`, `size`, or either threshold |
| `min_files` / `min_mib` | 1,000 / 512 | Minimum batch size |
| `max_wait_minutes` | 15 | Release a smaller batch after this wait |
| `max_files_per_run` / `max_mib_per_run` | 10,000 / 8,192 | Bound each run |
| `workers` | 8 | Bounded SDK submission concurrency |

The schedule controls **when to check**; these parameters control **whether and how much to submit**. They are separate from Eventhouse's server-side ingestion batching policy. See [configuration](docs/configuration.md).

## See the outcome of each file

Open the **ingestion notebook run output** in Fabric. Each run attempts to render the file-status view, including when ingestion fails. Run the separate **status pipeline** to refresh it later. The view shows every file in scope with its name, destination table, actual/expected rows, error code and next action. Failures appear first; the native dataframe table includes the full list.

- **Succeeded:** exact rows and uniqueness verified.
- **Failed:** a matching permanent backend failure report is available.
- **Pending:** not yet verified; queue acceptance alone is insufficient.
- **Needs attention:** verification timed out or data checks failed.

![Actual Fabric per-file ingestion status](assets/file-ingestion-status.jpg)

Live validation: 100 files retain their earlier verified success; one intentionally invalid mapping is shown as a confirmed failure. No files were resubmitted during the final refresh.

This is a point-in-time view with bounded failure diagnostics, not an exhaustive historical error collector. Monitor hub remains the place for **run health**. See [file monitoring and recovery](docs/operations.md) for evidence, scope and diagnostic limits.

## Validation

| 10,000-file burst · 100 million rows · 4.09 GiB Parquet | Sequential | 8 workers |
|---|---:|---:|
| Original-blob metadata checks | 287.12 s | 38.09 s |
| Queue submission | 337.29 s | 96.38 s |
| All expected rows visible | 655.31 s | 278.62 s |

Exact row/uniqueness checks passed. A separate 10,000-file run recovered after an injected post-submission failure with **zero resubmissions**; verified replay also submitted zero files. Timings exclude notebook startup. These are synthetic burst results on F64, not a sustained throughput or sizing guarantee. [Scope and evidence](docs/validation.md).

## Repository map

| Path | Contents |
|---|---|
| [`notebooks/`](notebooks/) | Importable ingestion and status notebooks |
| [`pipelines/`](pipelines/) | Notebook pipeline and [Copy activity template](pipelines/copy_activity_alternative.json) |
| [`config/`](config/) | Parameters, manifest example, table setup, diagnostic KQL |
| [`src/blob_ingestion/`](src/blob_ingestion/) | Runtime, batch selection, status reader |
| [`docs/`](docs/) | Deployment, architecture, configuration, operations, validation, [Copy alternative](docs/copy-activity-alternative.md) |
| [`assets/architecture-copy-activity.png`](assets/architecture-copy-activity.png) | Copy alternative architecture |
| [`tools/`](tools/) | Notebook builder, deployment helper, diagnostics |
| [`tests/`](tests/) | Batching, file-status semantics, and Fabric database-ID regression tests |

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
python tools/build_notebook.py
```

Uses the documented [queued ingestion SDK](https://learn.microsoft.com/en-us/kusto/api/get-started/app-queued-ingestion?view=microsoft-fabric&tabs=app%2Cpython&pivots=latest), [workspace-identity Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity), and [user-delegation SAS](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-blob-user-delegation-sas-create-python). This is a reference implementation, not a Microsoft-managed connector.

Code is available under the [MIT license](LICENSE). Product names and trademarks belong to their respective owners.
