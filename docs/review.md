# Implementation review

This repository is a tested reference implementation for **Fabric pipeline → Python notebook → queued ingestion of original blob URLs → Eventhouse**. It includes importable notebooks, a parameterized pipeline, identity configuration, operational guidance, and live validation evidence. It is not a managed connector or a production acceptance certification.

## Read in this order

| Review area | Start here | What to check |
|---|---|---|
| Data flow and identities | [Architecture](architecture.md) | Original blobs remain in place; Eventhouse reads them with file-scoped SAS derived from workspace identity |
| Private-storage alternative | [Copy activity](copy-activity-alternative.md) | Trusted workspace access, Data Movement payload path, success-only watermark and bounded POC results |
| Environment setup | [Deployment](deployment.md) | Fabric environment, workspace-identity connection, Storage grants, schemas and mappings |
| Batch controls | [Configuration](configuration.md) | Pipeline schedule, count/size thresholds, maximum wait, run caps and concurrency |
| File outcomes and recovery | [Operations](operations.md) | Actual Fabric screenshots, verified rows, confirmed errors, pending outcomes and retry rules |
| Test scope | [Validation](validation.md) | Measured results, reproduction steps and what was not tested |

## Boundaries that matter

**Networking:** successful original-URL ingestion was validated with the Storage public endpoint allowing **all networks**, with anonymous blob access and shared-key authorization disabled. The producer can still use a private endpoint. This implementation does not establish that Eventhouse can pull original blobs through selected-network restrictions. If that restriction is mandatory, this is not an accepted deployment design for that requirement.

**Scale:** the measured burst was 10,000 files / 100 million rows on F64. It was not 10,000 files per second or a sustained throughput guarantee. The configurable-policy and monitoring additions were validated separately; see the evidence for each version and scope. AWS Multicloud Interconnect was proposed, not deployed or benchmarked.

**Monitoring:** the notebook displays file names, destination tables, expected/observed rows, errors and next actions. Queue acceptance is not ingestion success. Failure diagnostics are bounded and are not an exhaustive historical audit service. The selected-networks monitoring test refreshed earlier successes and a controlled failure; it did not ingest new successful files through that firewall.

**Recovery:** verified work is skipped. Ambiguous partial submissions require reconciliation, not blind retries. The source contract requires immutable files and stable identifiers; the reference does not promise exactly-once processing for every failure scenario.

## Code and configuration

- Import [the ingestion notebook](../notebooks/original_blob_ingestion.ipynb) and [the status notebook](../notebooks/ingestion_status.ipynb), or use [the deployment helper](../tools/deploy.py).
- Review [runtime logic](../src/blob_ingestion/runtime.py), [batch selection](../src/blob_ingestion/batch_policy.py), and [file-status logic](../src/blob_ingestion/status.py). Generated notebooks embed this source.
- Adapt [parameters](../config/parameters.example.json), [table setup](../config/setup.kql), and [ready manifests](../config/ready-manifest.example.json). Committed examples contain placeholders, not live credentials.

Before a production deployment, resolve the documented network requirement, workload sizing, permissions, operational ownership and diagnostic-retention needs. Start validation with a small isolated dataset using the deployment guide. Reviewers can run the local checks without an Azure login:

```bash
PYTHONPATH=src python -m unittest discover -s tests -v
python tools/build_notebook.py
git diff --exit-code -- notebooks pipelines
```

[Return to the overview](../README.md)
