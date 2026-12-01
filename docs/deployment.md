# Deployment

## 1. Prepare Fabric

Use a workspace on a Fabric capacity with Notebook and Eventhouse support. Create a **workspace identity** and a Notebook connection that uses it. Grant the identity Contributor on the notebook workspace and enable the applicable tenant setting for service principals to call Fabric public APIs. See [Notebook activity](https://learn.microsoft.com/en-us/fabric/data-factory/notebook-activity).

Create and publish a Fabric Environment containing [`requirements-fabric.txt`](../requirements-fabric.txt). The live validation used Fabric runtime 2.0 and the pinned SDK versions. Attach this environment to both notebooks.

## 2. Configure Storage and permissions

Create or reuse the source container. Disable anonymous blob access and shared-key authorization. **The tested original-URL download requires public network access from all networks.** Keep the private endpoint/DNS routing for private producer uploads. A notebook managed private endpoint does not provide Eventhouse's backend a private download path.

Default single-container grants for the workspace identity:

| Scope | Role | Purpose |
|---|---|---|
| Existing source container | Storage Blob Data Contributor | Read manifests/metadata and write `_ingestion/` checkpoints/leases |
| Storage account | Storage Blob Delegator | Request a user-delegation key |

Contributor at container scope also permits modifying source payloads; the runtime does not do so. If stronger separation is required, configure a dedicated control container: Reader on the source container, Contributor on the control container, Delegator on the account. The live environment used the existing broader account-level Contributor grant; these narrower scopes were not separately tested.

Keep the producer's workload identity separate, with scoped upload permission. The AWS/Interconnect path is proposed architecture, not infrastructure deployed by this project.

## 3. Prepare Eventhouse

Run [`config/setup.kql`](../config/setup.kql) with a provisioning identity. Adapt schemas and mappings to the real Parquet columns. Runtime access needs database Ingestor and Viewer; operational management queries may need Monitor.

Workspace roles can inherit broader database rights. Adding narrow database roles does not remove inherited administration rights. Use a separate notebook workspace if the destination requires strict least privilege.

The reference expects `SourceFileId` on every row and `EventId` unique within a file. You may adapt reconciliation to equivalent existing identifiers. Do not queue from both the producer and the notebook.

## 4. Configure and create artifacts

```bash
cp config/parameters.example.json config/parameters.json
# Edit resource values and policy settings in config/parameters.json.
az login --tenant <tenant-id>
python tools/deploy.py \
  --tenant-id <tenant-id> \
  --workspace-id <workspace-id> \
  --environment-id <published-environment-id> \
  --connection-id <workspace-identity-notebook-connection-id> \
  --config config/parameters.json
```

The helper creates an ingestion notebook/pipeline and a separate read-only status notebook/pipeline. It does not grant roles, open firewalls, create payloads, start runs, or configure schedules. `.deploy-state.json` allows interrupted creates to resume. It does not update already-created definitions; use Fabric's notebook import/update and pipeline editor for revisions, or a new deployment state/prefix for a separate set.

Alternatively, import the notebooks in Fabric, attach the environment, and create Notebook activities with the workspace-identity connection. [`pipelines/ingest_original_blobs.json`](../pipelines/ingest_original_blobs.json) shows parameter bindings and placeholders to replace.

## 5. Validate and schedule

Upload a small real manifest, run the ingestion pipeline, verify its outcome in Monitor hub, and rerun to confirm it skips verified files. Each ingestion notebook renders a file-status view. Run the status pipeline to refresh per-file outcomes, row verification and available backend error codes inside Fabric. Then set the ingestion schedule and configure failure/freshness notifications in your operations tooling.

No notifications or recipients are configured by this repository. Agree on retention, recovery ownership, SAS lifetime and realistic workload acceptance before production use. Notebook interactive execution under a personal identity is not the validated runtime path; the code checks the Storage token's workspace-identity object ID.
