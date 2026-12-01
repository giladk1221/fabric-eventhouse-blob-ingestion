"""Per-file Fabric view: exact row evidence, bounded failure diagnostics, no payload reads."""
import datetime as dt
import hashlib
import html
import json
import re
from collections import Counter
from urllib.parse import unquote
from azure.storage.blob import BlobServiceClient
from azure.kusto.data import KustoClient, KustoConnectionStringBuilder
from azure.kusto.ingest import QueuedIngestClient
from azure.kusto.ingest.status import KustoIngestStatusQueues
from .runtime import FabricToken


def classify_file(entry, state, observation=None, failure=None):
    """Never infer success from queue acceptance, or failure from missing rows alone."""
    fid = entry['source_file_id']
    verified = state['status'] == 'VERIFIED'
    observed = entry['rows'] if verified else None
    status, evidence, action = 'Pending', 'Awaiting destination verification', 'Refresh; do not resubmit blindly'
    if verified:
        status, evidence, action = 'Succeeded', 'Checkpoint: exact rows and uniqueness verified', 'None'
    if observation is not None:
        observed = observation['Rows']
        if observed == entry['rows'] and observation['UniqueEvents'] == observed and observation['MaximumCopies'] == 1:
            status, evidence, action = 'Succeeded', 'Eventhouse: exact rows and uniqueness verified', 'None'
        elif observed > entry['rows'] or observation['MaximumCopies'] > 1:
            status, evidence, action = 'Needs attention', 'Duplicate or excess rows', 'Investigate duplicates; do not retry'
        else:
            status, evidence, action = 'Pending', 'Expected rows not yet verified', 'Refresh; investigate if verification deadline passed'
    error_code = (failure or {}).get('ErrorCode', '')
    if failure and status != 'Succeeded':
        permanent = failure.get('FailureStatus') in ('Permanent', 'RetryAttemptsExceeded', 'Exhausted')
        status = 'Failed' if permanent else 'Pending'
        evidence = failure.get('EvidenceSource','SDK failure report') + ': ' + failure.get('FailureStatus', 'Unknown')
        action = 'Fix the reported error; reconcile before an approved retry' if permanent else 'Service retry may still be running; refresh'
        if permanent and 'mapping' in error_code.lower():
            action = 'Correct the destination ingestion mapping; reconcile before retry'
        elif permanent and 'forbidden' in error_code.lower():
            action = 'Check source firewall and read authorization; do not retry unchanged'
    if state.get('last_error') and status == 'Pending':
        status, action = 'Needs attention', 'Verification timed out; inspect diagnostics before retrying'
    return {'Status':status,'FileName':entry['path'].rsplit('/',1)[-1],
        'BlobPath':entry['path'],'SourceFileId':fid,'Table':entry['destination_table'],
        'ExpectedRows':entry['rows'],'ObservedRows':observed,
        'QueueAcknowledged':fid in state.get('submitted_ids',[]),'ErrorCode':error_code,
        'Evidence':evidence,'LastVerifiedUtc':state.get('verified_utc',''),'NextAction':action,'OperationId':(failure or {}).get('OperationId','')}


def read_status(config, max_manifests=50, refresh=True):
    """Read metadata + query destination. Peeks are diagnostic, never an exhaustive failure feed.

    Snapshot scope is bounded and explicitly reported. No checkpoints are mutated.
    """
    if not 1 <= max_manifests <= 100:
        raise ValueError('max_manifests must be between 1 and 100')
    if not all(re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', t) for t in config['tables'].values()):
        raise ValueError('Use simple allowlisted KQL table names')
    target = hashlib.sha256(json.dumps({k:config[k] for k in ['query_uri','database','tables','mapping']},sort_keys=True).encode()).hexdigest()
    prefix = config.get('control_prefix','_ingestion').strip('/')+'/checkpoints/'+target+'/'
    service = BlobServiceClient('https://'+config['storage_account']+'.blob.core.windows.net',
        credential=FabricToken('storage',config['workspace_identity_object_id']))
    control = service.get_container_client(config['control_container'])
    source = service.get_container_client(config['source_container'])
    manifests, entries, warnings = [], [], []
    selected_paths = set(config.get('manifest_paths') or [])
    for scanned,item in enumerate(control.list_blobs(name_starts_with=prefix),start=1):
        if scanned > 10000:
            warnings.append('Checkpoint scan limit reached; narrow the destination/scope.')
            break
        if len(manifests) >= max_manifests:
            warnings.append('Manifest limit reached; narrow the destination/scope or increase max_manifests.')
            break
        state = json.loads(control.get_blob_client(item.name).download_blob().readall())
        path = state['manifest_path']
        if selected_paths and path not in selected_paths:
            continue
        if not selected_paths and not path.startswith(config.get('ready_prefix','ready/')):
            continue
        payload = source.get_blob_client(path).download_blob().readall()
        if hashlib.sha256(payload).hexdigest() != state['manifest_sha256']:
            raise ValueError('Committed manifest changed; status evidence cannot be trusted')
        document = json.loads(payload)
        manifests.append({'Status':state['status'],'Manifest':path,'Files':len(document['files']),
            'UpdatedUtc':state.get('updated_utc',''),'LastError':state.get('last_error','')})
        for entry in document['files']:
            entries.append((dict(entry,destination_table=config['tables'][entry['table']]),state))
    observations, failures = {}, {}
    if refresh and entries:
        kt = FabricToken('kusto')
        query = KustoClient(KustoConnectionStringBuilder.with_token_provider(config['query_uri'],kt.token))
        canonical_database = str(query.execute_query(config['database'], 'print Database=current_database()').primary_results[0][0]['Database'])
        database_names = {config['database'], canonical_database}
        for table in sorted({e['destination_table'] for e,s in entries}):
            # Already verified checkpoints preserve historical evidence after table retention expires.
            wanted = sorted({e['source_file_id'] for e,s in entries if e['destination_table']==table and s['status']!='VERIFIED'})
            for offset in range(0,len(wanted),500):
                subset = wanted[offset:offset+500]
                kql = f'{table} | where SourceFileId in (dynamic({json.dumps(subset)})) | summarize Copies=count() by SourceFileId,EventId | summarize Rows=sum(Copies),UniqueEvents=count(),MaximumCopies=max(Copies) by SourceFileId'
                found = {str(r['SourceFileId']):{k:r[k] for k in ['Rows','UniqueEvents','MaximumCopies']} for r in query.execute_query(config['database'],kql).primary_results[0]}
                for fid in subset:
                    observations[(table,fid)] = found.get(fid,{'Rows':0,'UniqueEvents':0,'MaximumCopies':0})
        pending = {(e['destination_table'],e['source_file_id']) for e,s in entries if s['status']!='VERIFIED'}
        if pending:
            try:
                ingest = QueuedIngestClient(KustoConnectionStringBuilder.with_token_provider(config['ingest_uri'],kt.token))
                reports = KustoIngestStatusQueues(ingest).failure.peek(32)
                for message in reports:
                    key = (message.Table,str(message.IngestionSourceId))
                    if message.Database in database_names and key in pending:
                        # No SourcePath/Details: those fields can contain SAS credentials.
                        failures[key] = {k:str(getattr(message,k,'')) for k in ['ErrorCode','FailureStatus','OperationId']}
                warnings.append('Failure diagnostics peek at a bounded sample of 32 reports; absence of a report is not proof of success. Reports are not consumed or archived.')
            except Exception as error:
                warnings.append('Failure diagnostics unavailable: '+type(error).__name__+'. Row verification remains available.')
            # Supplement queue reports with command-stage failures. Neither source is exhaustive.
            # Strip SAS query strings inside Kusto before returning any source path to Python.
            starts = [s['first_submission_utc'] for e,s in entries if s.get('first_submission_utc') and s['status']!='VERIFIED']
            if starts:
                since = dt.datetime.fromisoformat(min(starts)).isoformat()
                tables = sorted({table for table,fid in pending})
                statement = ('.show ingestion failures'
                    + ' | where Database in (dynamic('+json.dumps(sorted(database_names))+'))'
                    + ' and Table in (dynamic('+json.dumps(tables)+'))'
                    + ' and FailedOn >= datetime('+since+')'
                    + ' | project Table, SafeSource=tostring(split(IngestionSourcePath,"?")[0]), ErrorCode, FailureKind, OperationId, FailedOn'
                    + ' | order by FailedOn asc | take 1000')
                expected_urls = {('https://'+config['storage_account']+'.blob.core.windows.net/'+config['source_container']+'/'+e['path'],e['destination_table']):(e,s) for e,s in entries if s['status']!='VERIFIED'}
                try:
                    report_rows = list(query.execute_mgmt(config['database'],statement).primary_results[0])
                    for report in report_rows:
                        pair = expected_urls.get((unquote(report['SafeSource']),report['Table']))
                        if not pair:
                            continue
                        entry,state = pair
                        if report['FailedOn'] < dt.datetime.fromisoformat(state['first_submission_utc']):
                            continue
                        failures[(entry['destination_table'],entry['source_file_id'])] = {
                            'ErrorCode':str(report['ErrorCode']), 'FailureStatus':str(report['FailureKind']),
                            'OperationId':str(report['OperationId']),'EvidenceSource':'Eventhouse ingestion-failure record'}
                    if len(report_rows)==1000:
                        warnings.append('Failure-command result limit reached; narrow the monitoring scope.')
                except Exception as error:
                    warnings.append('Eventhouse command diagnostics unavailable: '+type(error).__name__+'. Check monitoring permissions.')
                warnings.append('Eventhouse failure command covers command-stage errors only; missing reports remain unverified, never successful.')
    files = [classify_file(e,s,observations.get((e['destination_table'],e['source_file_id'])),failures.get((e['destination_table'],e['source_file_id']))) for e,s in entries]
    files.sort(key=lambda f:({'Failed':0,'Needs attention':1,'Pending':2,'Succeeded':3}[f['Status']],f['BlobPath']))
    return {'manifests':manifests,'files':files,'counts':dict(Counter(f['Status'] for f in files)),
        'warnings':warnings,'truncated':any('limit reached' in w for w in warnings),
        'checked_utc':dt.datetime.now(dt.timezone.utc).isoformat()}


def render_status_html(view, limit=20):
    """Compact notebook output; the full native Fabric table is rendered separately."""
    esc = lambda v: html.escape(str(v if v is not None else '—'))
    colors = {'Succeeded':'#087f5b','Failed':'#c42b32','Pending':'#996600','Needs attention':'#b45309'}
    cards = ''.join(f'<div style="padding:12px 22px;border-left:4px solid {color};background:#f4f7fa"><b style="font-size:25px">{view["counts"].get(s,0):,}</b><br>{s}</div>' for s,color in colors.items())
    rows = ''
    for f in view['files'][:limit]:
        row_count = f'{f["ObservedRows"]:,}' if f['ObservedRows'] is not None else '—'
        cells = [f'<b style="color:{colors[f["Status"]]}">{esc(f["Status"])}</b>',esc(f['FileName']),esc(f['Table']),row_count+' / '+f'{f["ExpectedRows"]:,}',esc(f['ErrorCode'] or '—'),esc(f['NextAction'])]
        rows += '<tr>'+''.join('<td style="padding:12px 10px;border-bottom:1px solid #e2e8f0;overflow-wrap:anywhere">'+c+'</td>' for c in cells)+'</tr>'
    warnings = ''.join('<li>'+esc(w)+'</li>' for w in view['warnings'])
    return f'''<div style="font-family:Segoe UI,Arial,sans-serif;color:#183045;padding:16px;background:white">
<h2 style="margin:0 0 6px">File ingestion status</h2><p style="color:#526476;margin:0 0 18px">Original blobs → queued ingestion → Eventhouse · Checked {esc(view['checked_utc'])}</p>
<div style="display:flex;gap:16px">{cards}</div>
<table style="border-collapse:collapse;width:100%;margin-top:22px;font-size:13px;text-align:left"><thead style="background:#eef3f8"><tr>{''.join('<th style="padding:12px 10px">'+h+'</th>' for h in ['Status','File name','Destination table','Rows: actual / expected','Error code','Next action'])}</tr></thead><tbody>{rows}</tbody></table>
<p>{len(view['files']):,} files in scope. Showing first {min(limit,len(view['files']))}; failures first. Full searchable table below includes blob path, source ID and evidence.</p><ul style="font-size:12px;color:#526476">{warnings}</ul></div>'''
