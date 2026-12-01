"""Optional bounded troubleshooting; no destructive status-queue consumption.
Call from a notebook with the same identity/ingestion endpoint as submission.
This peek is NOT a durable or exhaustive monitoring system. Reconciliation in
run_ingestion is the completion authority. Never log raw status messages or URLs.
"""
from azure.kusto.ingest.status import KustoIngestStatusQueues

def peek_failures(ingest_client, database, allowed_tables, source_file_ids):
    rows = []
    for message in KustoIngestStatusQueues(ingest_client).failure.peek(32):
        if (message.Database == database and message.Table in allowed_tables
                and str(message.IngestionSourceId) in source_file_ids):
            rows.append({key:str(getattr(message,key,'')) for key in
                ['IngestionSourceId','Database','Table','OperationId','ErrorCode','FailureStatus','ShouldRetry']})
    return rows
