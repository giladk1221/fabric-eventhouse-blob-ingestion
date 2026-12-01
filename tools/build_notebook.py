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

def status_source():
    return (ROOT/'src/blob_ingestion/status.py').read_text().replace('from .runtime import FabricToken\n','')

def display_source():
    return """view = read_status(CONFIG)
displayHTML(render_status_html(view))
if view['files']:
    rows = [{k: '' if v is None else str(v) for k,v in f.items()} for f in view['files']]
    display(spark.createDataFrame(rows).select(*view['files'][0].keys()))
"""

def ingestion_trailer():
    # Render file outcomes even when ingestion raises; never mask its original failure.
    return """try:
    result = run_monitored(CONFIG)
finally:
    try:
""" + ''.join('        '+line+'\n' for line in display_source().splitlines()) + """    except Exception as status_error:
        print(json.dumps({'file_status_view':'UNAVAILABLE','error_type':type(status_error).__name__,
            'next_step':'Run the status pipeline; inspect its access and query permissions'}))
notebookutils.notebook.exit(json.dumps(result))
"""

def notebook(parameters=None, trailer=None):
    values=parameters or PARAMETERS
    cells=[{'cell_type':'markdown','metadata':{},'source':['# Original-blob ingestion\nRun via a Fabric Notebook activity configured with workspace identity. Attach the published environment from requirements-fabric.txt. Pipeline parameters override the tagged parameter cell. See docs/deployment.md.']}]
    for text,metadata in [('\n'.join(k+' = '+repr(v) for k,v in values.items())+'\n',{'tags':['parameters']}),(runtime_source()+'\n'+status_source(),{}),(config_source()+(trailer if trailer is not None else ingestion_trailer()),{})]:
        compile(text,'notebook','exec')
        cells.append({'cell_type':'code','metadata':metadata,'source':text.splitlines(True),'outputs':[],'execution_count':None})
    return {'nbformat':4,'nbformat_minor':5,'metadata':{'kernelspec':{'name':'synapse_pyspark','display_name':'Synapse PySpark'},'language_info':{'name':'python'}},'cells':cells}

def pipeline(notebook_id='<notebook-id>', workspace_id='<workspace-id>', connection_id='<workspace-identity-connection-id>', parameters=None):
    values=parameters or PARAMETERS
    base={k:{'value':{'value':'@pipeline().parameters.'+k,'type':'Expression'},'type':'int' if isinstance(v,int) else 'string'} for k,v in values.items()}
    return {'properties':{'parameters':{k:{'type':'Int' if isinstance(v,int) else 'String','defaultValue':v} for k,v in values.items()},'activities':[{'name':'Evaluate batch and ingest original blobs','type':'TridentNotebook','dependsOn':[],'policy':{'timeout':'0.00:45:00','retry':0},'typeProperties':{'notebookId':notebook_id,'workspaceId':workspace_id,'parameters':base},'externalReferences':{'connection':connection_id}}]}}

def status_notebook(parameters=None):
    result=notebook(parameters)
    helper=''  # Included in the shared notebook definitions cell.
    code=config_source()+helper+"""
view = read_status(CONFIG)
displayHTML(render_status_html(view))
if view['files']:
    # A Fabric dataframe output supports native search/filter/export. All files are included.
    rows = [{k: '' if v is None else str(v) for k,v in f.items()} for f in view['files']]
    display(spark.createDataFrame(rows).select(*view['files'][0].keys()))
notebookutils.notebook.exit(json.dumps({'files':len(view['files']),'counts':view['counts'],'truncated':view['truncated'],'warnings':view['warnings']}))
"""
    result['cells'][0]['source']=['# File ingestion status\nRun through its workspace-identity pipeline. See every file, row verification and available failure diagnostics. This is a point-in-time view; rerun to refresh.']
    result['cells'][-1]['source']=code.splitlines(True)
    return result

if __name__=='__main__':
    (ROOT/'notebooks/original_blob_ingestion.ipynb').write_text(json.dumps(notebook(),indent=2)+'\n')
    (ROOT/'pipelines/ingest_original_blobs.json').write_text(json.dumps(pipeline(),indent=2)+'\n')
    (ROOT/'notebooks/ingestion_status.ipynb').write_text(json.dumps(status_notebook(),indent=2)+'\n')
    print('Generated notebooks and parameterized pipeline')
