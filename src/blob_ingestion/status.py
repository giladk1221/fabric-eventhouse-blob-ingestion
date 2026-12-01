"""Read bounded recovery metadata for a Fabric-native notebook status view."""
import hashlib
import json
from azure.storage.blob import BlobServiceClient
from .runtime import FabricToken


def read_status(config, max_manifests=50):
    if not 1 <= max_manifests <= 100:
        raise ValueError('max_manifests must be between 1 and 100')
    target = hashlib.sha256(json.dumps({k:config[k] for k in ['query_uri','database','tables','mapping']},sort_keys=True).encode()).hexdigest()
    prefix = config.get('control_prefix','_ingestion').strip('/')+'/checkpoints/'+target+'/'
    service = BlobServiceClient('https://'+config['storage_account']+'.blob.core.windows.net',
        credential=FabricToken('storage',config['workspace_identity_object_id']))
    control = service.get_container_client(config['control_container'])
    source = service.get_container_client(config['source_container'])
    manifests,files = [],[]
    truncated = False
    for item in control.list_blobs(name_starts_with=prefix):
        if len(manifests) >= max_manifests:
            truncated = True
            break
        state = json.loads(control.get_blob_client(item.name).download_blob().readall())
        entries = json.loads(source.get_blob_client(state['manifest_path']).download_blob().readall())['files']
        missing = {e['source_file_id']:e for e in state.get('unverified_files',[])}
        queued = set(state.get('submitted_ids',[]))
        status = state['status']
        manifests.append({'Status':status,'Manifest':state['manifest_path'],'Files':len(entries),
            'Submitted':state.get('submitted_count',0),'VerifiedRows':state.get('verified_rows',0),
            'UpdatedUtc':state.get('updated_utc',''),'LastError':state.get('last_error','')})
        for entry in entries:
            fid=entry['source_file_id']
            observed=entry['rows'] if status=='VERIFIED' else missing.get(fid,{}).get('observed_rows')
            files.append({'Status':'VERIFIED' if status=='VERIFIED' else 'RECONCILIATION_REQUIRED' if fid in missing else status,
                'SourceFileId':fid,'Table':config['tables'][entry['table']], 'ExpectedRows':entry['rows'],
                'ObservedRows':observed,'QueueAcknowledged':fid in queued})
    return {'manifests':manifests,'files':files,'truncated':truncated}
