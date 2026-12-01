"""Fabric notebook reference: original-blob queued ingestion with durable control state.

No Parquet payload is downloaded or re-uploaded by this notebook.
Control state is small JSON under a dedicated prefix in the existing storage container.
Run under a Fabric workspace-identity Notebook connection. See the deployment guide.
"""
import base64
import concurrent.futures as futures
import datetime as dt
import hashlib
import json
import re
import threading
import time
import uuid
from urllib.parse import quote
from .batch_policy import select_batch

import notebookutils
from azure.core.credentials import AccessToken
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.storage.blob import BlobServiceClient, BlobSasPermissions, generate_blob_sas
from azure.kusto.data import DataFormat, KustoClient, KustoConnectionStringBuilder
from azure.kusto.ingest import BlobDescriptor, IngestionProperties, QueuedIngestClient
from azure.kusto.ingest.ingestion_properties import ReportLevel


def utc():
    return dt.datetime.now(dt.timezone.utc).isoformat()


class FabricToken:
    """Thread-safe token cache; credentials remain in memory and are never logged."""
    def __init__(self, audience, expected_oid=None):
        self.audience, self.expected_oid = audience, expected_oid
        self.value, self.expires, self.lock = None, 0, threading.Lock()
        self.token()  # Initialize on the notebook thread before creating workers.

    def token(self):
        with self.lock:
            if self.expires < time.time() + 300:
                value = notebookutils.credentials.getToken(self.audience)
                payload = value.split('.')[1]
                claims = json.loads(base64.urlsafe_b64decode(payload + '=' * (-len(payload) % 4)))
                if self.expected_oid and claims.get('oid') != self.expected_oid:
                    raise RuntimeError('Run using the configured Fabric workspace identity')
                self.value, self.expires = value, claims['exp']
            return self.value

    def get_token(self, *scopes, **kwargs):
        return AccessToken(self.token(), self.expires)


class RunLease:
    """One active submission/reconciliation run for this destination configuration."""
    def __init__(self, lock_blob):
        self.blob, self.stop, self.lost = lock_blob, threading.Event(), threading.Event()

    def __enter__(self):
        try:
            self.blob.upload_blob(b'lease', overwrite=False)
        except ResourceExistsError:
            pass
        try:
            self.lease = self.blob.acquire_lease(lease_duration=60)
        except Exception as error:
            raise RuntimeError('Could not acquire ingestion lease: ' + type(error).__name__) from None
        def renew():
            while not self.stop.wait(20):
                try:
                    self.lease.renew()
                except Exception:
                    self.lost.set()
                    return
        self.thread = threading.Thread(target=renew, daemon=True)
        self.thread.start()
        return self

    def check(self):
        if self.lost.is_set():
            raise RuntimeError('Lease renewal failed; stop and reconcile before resubmission')

    def __exit__(self, *args):
        self.stop.set()
        self.thread.join(timeout=10)
        try:
            self.lease.release()
        except Exception:
            pass  # A dead worker's lease also expires after 60 seconds.


def run_ingestion(config, after_submit=None):
    """Return verified metrics. after_submit is a validation hook; leave it unset normally.

    A SUBMITTING or SUBMITTED checkpoint is reconciled without automatic resubmission.
    If an interrupted submission is incomplete, the run fails closed for investigation.
    """
    c = config
    routes = c['tables']
    if not all(re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', t) for t in routes.values()):
        raise ValueError('Use simple allowlisted KQL table names')
    if not 1 <= c['workers'] <= 16:
        raise ValueError('Worker count must be between 1 and 16')
    if len(c.get('manifest_paths') or []) > 10:
        raise ValueError('This reference bounds one run to ten manifests')
    start = time.monotonic()
    identity = FabricToken('storage', c['workspace_identity_object_id'])
    kusto_token = FabricToken('kusto')
    service_url = f"https://{c['storage_account']}.blob.core.windows.net"
    storage = BlobServiceClient(service_url, credential=identity)
    source = storage.get_container_client(c['source_container'])
    control = storage.get_container_client(c['control_container'])
    query = KustoClient(KustoConnectionStringBuilder.with_token_provider(c['query_uri'], kusto_token.token))
    target = hashlib.sha256(json.dumps({k:c[k] for k in ['query_uri','database','tables','mapping']}, sort_keys=True).encode()).hexdigest()
    control_prefix = c.get('control_prefix', '_ingestion').strip('/')
    if not re.fullmatch(r'[A-Za-z0-9_-]+', control_prefix) or control_prefix in ('data','ready'):
        raise ValueError('Use a dedicated simple control_prefix such as _ingestion')
    checkpoint_prefix = f"{control_prefix}/checkpoints/{target}/"
    worker_local = threading.local()
    def worker_clients():
        if not hasattr(worker_local, 'storage'):
            worker_local.storage = BlobServiceClient(service_url, credential=identity)
            worker_local.ingest = QueuedIngestClient(KustoConnectionStringBuilder.with_token_provider(c['ingest_uri'], kusto_token.token), auto_correct_endpoint=False)
        return worker_local.storage, worker_local.ingest

    with RunLease(control.get_blob_client(f'{control_prefix}/locks/{target}.lock')) as lease:
        manifests, all_files, skipped = [], [], 0
        paths = c.get('manifest_paths') or []
        if not paths:
            prefix = c.get('ready_prefix', '')
            if not prefix.startswith('ready/'):
                raise ValueError('Configure a bounded ready/ prefix for discovery')
            scanned = 0
            for item in source.list_blobs(name_starts_with=prefix):
                scanned += 1
                if scanned > 10000:
                    raise RuntimeError('Discovery bound exceeded; partition/narrow ready_prefix')
                if not item.name.endswith('.json'):
                    continue
                cb = control.get_blob_client(checkpoint_prefix + hashlib.sha256(item.name.encode()).hexdigest() + '.json')
                try:
                    previous = json.loads(cb.download_blob().readall())
                except ResourceNotFoundError:
                    previous = None
                if previous and previous.get('status') == 'VERIFIED':
                    if str(previous.get('manifest_etag')).strip('"') != str(item.etag).strip('"'):
                        raise ValueError('A verified immutable manifest changed')
                    skipped += len(previous['verified_files'])
                    continue
                paths.append(item.name)
                if len(paths) == 10:
                    break
        if not paths:
            return {'status':'ALREADY_VERIFIED' if skipped else 'NO_READY_MANIFESTS','skipped_files':skipped,'sdk_submissions':0,'elapsed_seconds':time.monotonic()-start}
        if c.get('batch_policy'):
            candidates = []
            for path in paths:
                lease.check()
                if not path.startswith('ready/'):
                    raise ValueError('Manifest must be under the ready/ prefix')
                b = source.get_blob_client(path)
                properties = b.get_blob_properties()
                if properties.size > 4 * 1024 * 1024:
                    raise ValueError('Manifest exceeds 4 MiB; split the batch')
                cb = control.get_blob_client(checkpoint_prefix + hashlib.sha256(path.encode()).hexdigest() + '.json')
                try:
                    previous = json.loads(cb.download_blob().readall())
                except ResourceNotFoundError:
                    previous = None
                if previous and previous.get('status') == 'VERIFIED':
                    if str(previous.get('manifest_etag')).strip('"') != str(properties.etag).strip('"'):
                        raise ValueError('A verified immutable manifest changed')
                    skipped += len(previous['verified_files'])
                    continue
                entries = json.loads(b.download_blob().readall())['files']
                if not all(isinstance(e.get('bytes'), int) and e['bytes'] > 0 for e in entries):
                    raise ValueError('Manifest bytes must be positive integers')
                candidates.append({'path':path, 'files':len(entries), 'bytes':sum(e['bytes'] for e in entries),
                    'committed_at':properties.last_modified,
                    'pending':bool(previous and previous.get('status') in ('SUBMITTING','SUBMITTED'))})
            selected, decision = select_batch(candidates, c['batch_policy'])
            print(json.dumps({'batch_decision':decision}))
            if not selected:
                return {'status':'ALREADY_VERIFIED' if skipped else 'NO_READY_MANIFESTS',
                    'skipped_files':skipped,'sdk_submissions':0,'batch_decision':decision,'elapsed_seconds':time.monotonic()-start}
            if not decision['ready']:
                return {'status':'WAITING_FOR_BATCH','sdk_submissions':0,'batch_decision':decision,'elapsed_seconds':time.monotonic()-start}
            paths = [item['path'] for item in selected]
        for path in paths:
            if not path.startswith('ready/'):
                raise ValueError('Manifest must be under the ready/ prefix')
            blob = source.get_blob_client(path)
            manifest_properties = blob.get_blob_properties()
            if manifest_properties.size > 4 * 1024 * 1024:
                raise ValueError('Manifest exceeds 4 MiB; split the batch')
            payload = blob.download_blob().readall()  # Small JSON only.
            digest = hashlib.sha256(payload).hexdigest()
            document = json.loads(payload)
            entries = document['files']
            if not 1 <= len(entries) <= 1000:
                raise ValueError('Each ready manifest must contain 1–1000 files')
            state_blob = control.get_blob_client(checkpoint_prefix + hashlib.sha256(path.encode()).hexdigest() + '.json')
            try:
                state = json.loads(state_blob.download_blob().readall())
            except ResourceNotFoundError:
                state = {'schema_version':1,'status':'NEW','manifest_path':path,'manifest_sha256':digest,'manifest_etag':manifest_properties.etag}
            if state.get('schema_version') != 1:
                raise ValueError('Checkpoint schema version mismatch; migration requires review')
            if state['manifest_sha256'] != digest:
                raise ValueError('A committed manifest changed; use a new immutable manifest path')
            if state['status'] == 'VERIFIED':
                skipped += len(entries)
                continue
            if state['status'] not in ['NEW', 'SUBMITTING', 'SUBMITTED']:
                raise RuntimeError('Unrecognized checkpoint state; investigate before continuing')
            m = {'state':state, 'blob':state_blob, 'files':entries}
            manifests.append(m)
            for e in entries:
                if e['table'] not in routes or not e['path'].startswith(f"data/{e['table']}/") or '..' in e['path'].split('/'):
                    raise ValueError('Source path or destination route is not allowed')
                if not e['path'].endswith('.parquet') or str(uuid.UUID(e['source_file_id'])) != e['source_file_id']:
                    raise ValueError('Use Parquet paths and canonical UUID source_file_id values')
                if not isinstance(e['rows'], int) or e['rows'] <= 0 or not isinstance(e['bytes'], int) or e['bytes'] <= 0:
                    raise ValueError('Manifest rows and bytes must be positive integers')
                all_files.append((e, m))
        ids = [e['source_file_id'] for e, _ in all_files]
        if len(ids) != len(set(ids)):
            raise ValueError('Duplicate source_file_id across active manifests')
        if not all_files:
            return {'status':'ALREADY_VERIFIED', 'skipped_files':skipped, 'sdk_submissions':0, 'elapsed_seconds':time.monotonic()-start}

        def checkpoint(m):
            lease.check()
            m['state']['updated_utc'] = utc()
            m['blob'].upload_blob(json.dumps(m['state']).encode(), overwrite=True)

        new = [(e,m) for e,m in all_files if m['state']['status'] == 'NEW']
        recovered = len(all_files) - len(new)
        metadata_start = time.monotonic()
        def validate(pair):
            e, _ = pair
            client, _ = worker_clients()
            properties = client.get_blob_client(c['source_container'], e['path']).get_blob_properties()
            if properties.size != e['bytes']:
                raise ValueError('Source length differs from committed manifest')
        with futures.ThreadPoolExecutor(max_workers=c['workers']) as pool:
            list(pool.map(validate, new))
        metadata_seconds = time.monotonic() - metadata_start
        now = dt.datetime.now(dt.timezone.utc)
        expiry = now + dt.timedelta(hours=c.get('sas_hours', 2))
        key = storage.get_user_delegation_key(now-dt.timedelta(minutes=5), expiry) if new else None
        # Record submission intent before any asynchronous queue operation.
        for m in manifests:
            if m['state']['status'] == 'NEW':
                m['state'].update(status='SUBMITTING', submitted_count=0, submitted_ids=[], first_submission_utc=utc(), sas_expiry_utc=expiry.isoformat())
                checkpoint(m)
        def submit(pair):
            lease.check()
            e, m = pair
            _, client = worker_clients()
            sas = generate_blob_sas(c['storage_account'], c['source_container'], e['path'], user_delegation_key=key,
                permission=BlobSasPermissions(read=True), start=now-dt.timedelta(minutes=5), expiry=expiry, protocol='https')
            url = f"{service_url}/{c['source_container']}/{quote(e['path'],safe='/')}?{sas}"
            props = IngestionProperties(database=c['database'], table=routes[e['table']], data_format=DataFormat.PARQUET,
                ingestion_mapping_reference=c['mapping'], ingest_by_tags=[e['source_file_id']], ingest_if_not_exists=[e['source_file_id']],
                flush_immediately=False, report_level=ReportLevel.FailuresOnly)
            call_started = time.monotonic()
            try:
                client.ingest_from_blob(BlobDescriptor(url, size=e['bytes'], source_id=uuid.UUID(e['source_file_id'])), props)
            except Exception as error:
                raise RuntimeError(json.dumps({'source_file_id':e['source_file_id'],'table':routes[e['table']],'error_type':type(error).__name__})) from None
            return e, m, time.monotonic()-call_started
        queue_start = time.monotonic()
        latencies = []
        with futures.ThreadPoolExecutor(max_workers=c['workers']) as pool:
            pending = [pool.submit(submit, pair) for pair in new]
            for done in futures.as_completed(pending):
                try:
                    e, m, latency = done.result()
                except Exception:
                    for remaining in pending:
                        remaining.cancel()
                    raise
                latencies.append(latency)
                m['state']['submitted_count'] += 1
                m['state']['submitted_ids'].append(e['source_file_id'])
                if m['state']['submitted_count'] % 100 == 0:
                    checkpoint(m)
        queue_seconds = time.monotonic()-queue_start
        for m in manifests:
            if m['state']['status'] == 'SUBMITTING' and m['state'].get('submitted_count') == len(m['files']):
                m['state']['status'] = 'SUBMITTED'
                checkpoint(m)
        submission_metrics = {'files':len(all_files), 'new_files':len(new), 'recovered_files':recovered, 'sdk_submissions':len(latencies),
            'workers':c['workers'], 'metadata_seconds':metadata_seconds, 'queue_seconds':queue_seconds,
            'queue_files_per_second':len(latencies)/queue_seconds if latencies else 0,
            'sdk_p95_ms':sorted(latencies)[min(len(latencies)-1,int(.95*len(latencies)))]*1000 if latencies else None}
        # Durable evidence is metadata, not source payload staging.
        control.upload_blob(f'{control_prefix}/metrics/{target}/{uuid.uuid4()}.json', json.dumps(submission_metrics).encode(), overwrite=False)
        print(json.dumps({'submission_metrics':submission_metrics}))
        if after_submit:
            after_submit(submission_metrics)  # Fault-injection tests only.

        # Reconcile both new and previously submitted files without blindly requeuing.
        expected = {e['source_file_id']:e for e,_ in all_files}
        deadline = time.monotonic()+c.get('verify_timeout_seconds',900)
        snapshots = []
        while time.monotonic() < deadline:
            lease.check()
            observed = {}
            for route, table in routes.items():
                wanted = [fid for fid,e in expected.items() if e['table']==route]
                for offset in range(0,len(wanted),1000):
                    subset = wanted[offset:offset+1000]
                    kql = f'{table} | where SourceFileId in (dynamic({json.dumps(subset)})) | summarize Rows=count() by SourceFileId'
                    observed.update({r['SourceFileId']:r['Rows'] for r in query.execute_query(c['database'],kql).primary_results[0]})
            if any(observed.get(fid,0)>e['rows'] for fid,e in expected.items()):
                raise RuntimeError('Duplicate or excess rows detected; checkpoints retained for investigation')
            snapshots.append({'elapsed_seconds':time.monotonic()-start, 'rows':sum(observed.values()), 'files_visible':len(observed)})
            if all(observed.get(fid,0)==e['rows'] for fid,e in expected.items()):
                break
            time.sleep(15)
        else:
            for m in manifests:
                m['state']['last_error'] = 'RECONCILIATION_REQUIRED'
                m['state']['unverified_files'] = [{'source_file_id':e['source_file_id'],'expected_rows':e['rows'],'observed_rows':observed.get(e['source_file_id'],0)} for e in m['files'] if observed.get(e['source_file_id'],0)!=e['rows']]
                checkpoint(m)
            missing = [{'source_file_id':fid,'expected_rows':e['rows'],'observed_rows':observed.get(fid,0)} for fid,e in expected.items() if observed.get(fid,0)!=e['rows']]
            raise TimeoutError(json.dumps({'status':'RECONCILIATION_REQUIRED','unverified_files':len(missing),'first_20_files':missing[:20],'action':'Review the Fabric status notebook; do not blindly resubmit'}))
        visible_seconds = time.monotonic()-start
        # Bound exact duplicate checks; dcount() would be approximate.
        verified = []
        for route, table in routes.items():
            wanted = [fid for fid,e in expected.items() if e['table']==route]
            total = {'table':table,'rows':0,'unique_events':0,'maximum_copies':0}
            for offset in range(0,len(wanted),500):
                subset = wanted[offset:offset+500]
                kql = f'{table} | where SourceFileId in (dynamic({json.dumps(subset)})) | summarize Copies=count() by SourceFileId,EventId | summarize Rows=sum(Copies),UniqueEvents=count(),MaximumCopies=max(Copies)'
                r = query.execute_query(c['database'],kql).primary_results[0][0]
                total['rows'] += r['Rows']; total['unique_events'] += r['UniqueEvents']
                total['maximum_copies'] = max(total['maximum_copies'],r['MaximumCopies'] or 0)
            if wanted and (total['maximum_copies']!=1 or total['rows']!=total['unique_events']):
                raise RuntimeError('Exact uniqueness verification failed')
            verified.append(total)
        for m in manifests:
            m['state'].update(status='VERIFIED',verified_utc=utc(),verified_rows=sum(e['rows'] for e in m['files']), verified_files=[{'source_file_id':e['source_file_id'],'rows':e['rows'],'status':'VERIFIED'} for e in m['files']])
            checkpoint(m)
        return {'status':'VERIFIED',**submission_metrics,'skipped_files':skipped,'rows':sum(e['rows'] for e,_ in all_files),
            'parquet_bytes':sum(e['bytes'] for e,_ in all_files),'all_rows_visible_seconds':visible_seconds,
            'elapsed_seconds':time.monotonic()-start,'tables':verified,'snapshots':snapshots,'payload_staging':False}


def run_monitored(config):
    """Expose a readable run outcome in Fabric and fail the activity on errors."""
    try:
        result = run_ingestion(config)
    except Exception as error:
        print(json.dumps({'ingestion_status':'FAILED','error_type':type(error).__name__,
                          'next_step':'Open the activity error and the Ingestion Status notebook'}))
        raise
    status = result['status']
    summary = {'ingestion_status':status,'files':result.get('files',result.get('skipped_files',0)),
               'rows_verified':result.get('rows',0),'sdk_submissions':result['sdk_submissions']}
    if 'batch_decision' in result:
        summary['batch_decision'] = result['batch_decision']
    print(json.dumps(summary,indent=2))
    return result
