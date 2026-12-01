"""Generate an importable, standalone Fabric notebook and pipeline from source."""
import json
from pathlib import Path
ROOT = Path(__file__).resolve().parents[1]
PARAMETERS = json.loads((ROOT/'config/parameters.example.json').read_text())

def runtime_source():
    policy = (ROOT/'src/blob_ingestion/batch_policy.py').read_text()
    runtime = (ROOT/'src/blob_ingestion/runtime.py').read_text().replace('from .batch_policy import select_batch\n', '')
    return policy+'\n'+runtime

def config_source():
    return '''CONFIG = {
    'storage_account': storage_account, 'source_container': source_container,
    'control_container': control_container, 'control_prefix': control_prefix, 'workspace_identity_object_id': workspace_identity_object_id,
    'query_uri': query_uri, 'ingest_uri': ingest_uri, 'database': database,
    'tables': {'calls': calls_table, 'metrics': metrics_table}, 'mapping': 'sdk_parquet_v1',
    'ready_prefix': ready_prefix, 'manifest_paths': [], 'workers': int(workers),
    'sas_hours': int(sas_hours), 'verify_timeout_seconds': int(verify_timeout_seconds),
    'batch_policy': {'trigger': batch_trigger, 'min_files': int(min_files),
        'min_bytes': int(min_mib)*1024*1024, 'max_wait_seconds': int(max_wait_minutes)*60,
        'max_files': int(max_files_per_run), 'max_bytes': int(max_mib_per_run)*1024*1024}
}
'''

def notebook(parameters=None, trailer=None):
    values=parameters or PARAMETERS
    cells=[{'cell_type':'markdown','metadata':{},'source':['# Original-blob ingestion\nRun via a Fabric Notebook activity configured with workspace identity. Attach the published environment from requirements-fabric.txt. Pipeline parameters override the tagged parameter cell. See docs/deployment.md.']}]
    for text,metadata in [('\n'.join(k+' = '+repr(v) for k,v in values.items())+'\n',{'tags':['parameters']}),(runtime_source(),{}),(config_source()+(trailer or 'result = run_monitored(CONFIG)\nnotebookutils.notebook.exit(json.dumps(result))\n'),{})]:
        compile(text,'notebook','exec')
        cells.append({'cell_type':'code','metadata':metadata,'source':text.splitlines(True),'outputs':[],'execution_count':None})
    return {'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'name':'synapse_pyspark','display_name':'Synapse PySpark'},'language_info':{'name':'python'}},'cells':cells}

def pipeline(notebook_id='<notebook-id>', workspace_id='<workspace-id>', connection_id='<workspace-identity-connection-id>', parameters=None):
    values=parameters or PARAMETERS
    base={k:{'value':{'value':'@pipeline().parameters.'+k,'type':'Expression'},'type':'int' if isinstance(v,int) else 'string'} for k,v in values.items()}
    return {'properties':{'parameters':{k:{'type':'Int' if isinstance(v,int) else 'String','defaultValue':v} for k,v in values.items()},'activities':[{'name':'Evaluate batch and ingest original blobs','type':'TridentNotebook','dependsOn':[],'policy':{'timeout':'0.00:45:00','retry':0},'typeProperties':{'notebookId':notebook_id,'workspaceId':workspace_id,'parameters':base},'externalReferences':{'connection':connection_id}}]}}

def status_notebook(parameters=None):
    result=notebook(parameters)
    helper=(ROOT/'src/blob_ingestion/status.py').read_text().replace('from .runtime import FabricToken\n','')
    code=config_source()+helper+"\nview = read_status(CONFIG)\nimport pandas as pd\nprint('MANIFEST STATUS')\ndisplay(pd.DataFrame(view['manifests']))\nprint('FILES REQUIRING ATTENTION')\ndisplay(pd.DataFrame([f for f in view['files'] if f['Status'] != 'VERIFIED']))\nprint('Set the filter to include VERIFIED when a complete file list is needed.')\nnotebookutils.notebook.exit(json.dumps({'manifests':len(view['manifests']),'files':len(view['files']),'unverified':sum(f['Status']!='VERIFIED' for f in view['files']),'truncated':view['truncated']}))\n"
    result['cells'][-1]['source']=code.splitlines(True)
    return result

if __name__=='__main__':
    (ROOT/'notebooks/original_blob_ingestion.ipynb').write_text(json.dumps(notebook(),indent=2)+'\n')
    (ROOT/'pipelines/ingest_original_blobs.json').write_text(json.dumps(pipeline(),indent=2)+'\n')
    (ROOT/'notebooks/ingestion_status.ipynb').write_text(json.dumps(status_notebook(),indent=2)+'\n')
    print('Generated notebooks and parameterized pipeline')
