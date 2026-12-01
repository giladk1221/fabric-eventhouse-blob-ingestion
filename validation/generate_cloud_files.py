"""Run in a Fabric notebook, under workspace identity, after defining these variables:

storage_account, source_container, workspace_identity_object_id,
batch_id (new for each dataset), file_count (100 or 10000), rows_per_file (10000).
The notebook must include FabricToken from the reference runtime.
Parquet is generated in memory and uploaded once. Nothing is saved to local disk.
"""
import concurrent.futures
import datetime as dt
import io
import json
import random
import time
import uuid
import pyarrow as pa
import pyarrow.parquet as pq
from azure.storage.blob import BlobServiceClient, ContentSettings
from azure.core.exceptions import ResourceExistsError

assert 1 <= file_count <= 10000 and 1 <= rows_per_file <= 10000
assert batch_id and '/' not in batch_id
started=time.monotonic()
container=BlobServiceClient('https://'+storage_account+'.blob.core.windows.net',
    credential=FabricToken('storage',workspace_identity_object_id)).get_container_client(source_container)
def make_file(index):
    route='calls' if index%2==0 else 'metrics'
    fid=str(uuid.uuid5(uuid.NAMESPACE_URL,batch_id+'/'+str(index)))
    rng=random.Random(index+20261201)
    table=pa.table({'EventId':[rng.randbytes(16).hex() for _ in range(rows_per_file)],
        'SourceFileId':[fid]*rows_per_file,
        'EventTime':[dt.datetime(2026,12,1,tzinfo=dt.timezone.utc)]*rows_per_file,
        'Value':[rng.random()*10000 for _ in range(rows_per_file)]})
    buffer=io.BytesIO();pq.write_table(table,buffer,compression='snappy');payload=buffer.getvalue()
    if len(payload)*file_count>10*1024**3:raise RuntimeError('10 GiB synthetic dataset bound exceeded')
    path=f'data/{route}/{batch_id}/{fid}.parquet'
    try:container.upload_blob(path,payload,overwrite=False)
    except ResourceExistsError:
        if container.get_blob_client(path).get_blob_properties().size!=len(payload):
            raise RuntimeError('Existing deterministic file size differs; use a new batch_id')
    return {'table':route,'path':path,'source_file_id':fid,'rows':rows_per_file,'bytes':len(payload),'raw_bytes':table.nbytes}
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
    entries=list(pool.map(make_file,range(file_count)))
for offset in range(0,len(entries),1000):
    document=json.dumps({'batch_id':batch_id,'files':entries[offset:offset+1000]}).encode()
    path=f'ready/{batch_id}/part-{offset//1000:02d}.json'
    try:container.upload_blob(path,document,overwrite=False,content_settings=ContentSettings(content_type='application/json'))
    except ResourceExistsError:
        if container.get_blob_client(path).download_blob().readall()!=document:
            raise RuntimeError('Existing ready manifest differs; use a new batch_id')
print(json.dumps({'status':'READY','files':len(entries),'rows':sum(e['rows'] for e in entries),
    'parquet_bytes':sum(e['bytes'] for e in entries),'upload_seconds':time.monotonic()-started,
    'ready_prefix':f'ready/{batch_id}/'}))
