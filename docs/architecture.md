# Architecture and trust boundaries

![Architecture](../assets/architecture.png)

The **data path** is producer → original Azure Storage blob → Eventhouse. The **control path** is pipeline → notebook → queued ingestion request. Eventhouse downloads and parses Parquet; the notebook never transports the payload.

## Authentication

| Actor | Authentication and authorization |
|---|---|
| Producer | Its own Entra workload identity and scoped Storage upload permission |
| Pipeline notebook | Fabric workspace identity, selected through the Notebook connection |
| Notebook → Storage | Entra token; reads manifests/properties and obtains a user-delegation key |
| Notebook → Eventhouse | Entra token; ingestion permission plus query permission for verification |
| Eventhouse → original blob | Short-lived HTTPS-only read-only user-delegation SAS for that blob |

Eventhouse does not use a customer-configurable managed identity to fetch these files in this reference. The SAS is derived from the notebook identity's permissions and included in the queued ingestion request. Keep it out of manifests, checkpoints and logs.

## Networking

AWS uploads can use Multicloud Interconnect and the storage private endpoint. The notebook may use its approved managed private endpoint. **Eventhouse's download uses the Storage public endpoint**, with all networks permitted in the validated setup. Anonymous access and shared-key authorization remain disabled.

A private endpoint can coexist with that public endpoint. Trusted workspace access and notebook private endpoints do not extend their access boundary to this Eventhouse original-URL pull. Do not represent the design as working with selected networks based on this validation.

## Control state

`data/` holds immutable Parquet; `ready/` holds committed manifests; `_ingestion/` holds small checkpoint, lease and metric records. All can use the same container. The Fabric status notebook presents those records as tables; operators do not need to browse blobs.

The AWS connectivity and regional variants are proposed context. Live validation covered Storage → Fabric notebook → Eventhouse, not the intercloud link.
