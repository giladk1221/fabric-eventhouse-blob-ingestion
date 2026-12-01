"""Create Fabric notebooks and pipelines; never change networking, roles, or schedules.

Uses your existing Azure CLI login. Deployment state contains item IDs, not tokens.
A repeated invocation resumes completed creates; use a new --state to create a new set.
"""
import argparse,base64,json,subprocess,time,urllib.request,urllib.error
from pathlib import Path
from build_notebook import notebook,status_notebook,pipeline
BASE='https://api.fabric.microsoft.com/v1/'

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ['tenant-id','workspace-id','environment-id','connection-id','config']:
        parser.add_argument('--'+name,required=True)
    parser.add_argument('--prefix',default='Original blob ingestion')
    parser.add_argument('--state',default='.deploy-state.json')
    args=parser.parse_args()
    values=json.loads(Path(args.config).read_text())
    if '<' in json.dumps(values):raise ValueError('Replace configuration placeholders first')
    state_path=Path(args.state)
    state=json.loads(state_path.read_text()) if state_path.exists() else {'workspace_id':args.workspace_id}
    if state['workspace_id']!=args.workspace_id:raise ValueError('State belongs to another workspace')
    def save():state_path.write_text(json.dumps(state,indent=2)+'\n')
    def request(path,method='GET',body=None):
        token=json.loads(subprocess.check_output(['az','account','get-access-token','--tenant',args.tenant_id,
            '--resource','https://api.fabric.microsoft.com','-o','json'],timeout=45))['accessToken']
        req=urllib.request.Request(BASE+path,method=method,headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'},data=None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(req,timeout=60) as response:
                data=response.read();return response.status,dict(response.headers),json.loads(data) if data else None
        except urllib.error.HTTPError as error:
            raise RuntimeError('Fabric request failed: HTTP '+str(error.code)+' for '+path.split('?')[0]) from None
    def create(key,kind,name,part,document,format=None):
        if key in state and 'id' in state[key]:return state[key]['id']
        if key not in state:
            definition={'parts':[{'path':part,'payload':base64.b64encode(json.dumps(document).encode()).decode(),'payloadType':'InlineBase64'}]}
            if format:definition['format']=format
            status,headers,body=request(f'workspaces/{args.workspace_id}/{kind}','POST',{'displayName':name,'description':'Original-blob queued ingestion reference','definition':definition})
            if status==201:state[key]={'id':body['id']};save();return body['id']
            if status!=202:raise RuntimeError('Unexpected create status '+str(status))
            lower={k.lower():v for k,v in headers.items()}
            state[key]={'operation':lower['x-ms-operation-id']};save()
        operation=state[key]['operation'];deadline=time.monotonic()+600
        while time.monotonic()<deadline:
            _,headers,body=request('operations/'+operation)
            if body['status']=='Succeeded':
                _,_,item=request('operations/'+operation+'/result')
                state[key]={'id':item['id']};save();return item['id']
            if body['status'] in ('Failed','Cancelled'):raise RuntimeError('Fabric provisioning '+body['status'])
            delay=int(next((v for k,v in headers.items() if k.lower()=='retry-after'),'15'))
            time.sleep(min(max(delay,1),60))
        raise TimeoutError('Provisioning still pending; rerun with the same state file')
    for key,builder in [('ingestion',notebook),('status',status_notebook)]:
        doc=builder(values)
        doc['metadata']['dependencies']={'environment':{'environmentId':args.environment_id,'workspaceId':args.workspace_id}}
        nid=create(key+'_notebook','notebooks',args.prefix+' · '+key,'notebook-content.ipynb',doc,'ipynb')
        pipe=pipeline(nid,args.workspace_id,args.connection_id,values)
        pipe['properties']['activities'][0]['name']='Ingest original blobs' if key=='ingestion' else 'View ingestion status'
        create(key+'_pipeline','dataPipelines',args.prefix+' · '+key,'pipeline-content.json',pipe)
    print(json.dumps(state,indent=2))
    print('Created definitions only. Review settings, then run or schedule the ingestion pipeline in Fabric.')
if __name__=='__main__':main()
