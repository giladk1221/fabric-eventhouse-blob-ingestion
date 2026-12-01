"""Status classification must not mistake acceptance or timeout for ingestion success/failure."""
import ast
import unittest
from pathlib import Path

# Pure classification tests avoid importing notebook-only credentials and cloud SDKs.
module = ast.parse((Path(__file__).parents[1]/'src/blob_ingestion/status.py').read_text())
ns = {}
exec(compile(ast.Module(body=[n for n in module.body if isinstance(n,ast.FunctionDef) and n.name=='classify_file'],type_ignores=[]),'status','exec'),ns)
classify = ns['classify_file']
E={'path':'data/calls/file.parquet','source_file_id':'file-id','rows':100,'destination_table':'Calls'}
S={'status':'SUBMITTED','submitted_ids':['file-id']}
class FileStatusTests(unittest.TestCase):
    def test_ack_is_pending(self):
        self.assertEqual(classify(E,S)['Status'],'Pending')
    def test_verified_exact(self):
        self.assertEqual(classify(E,S,{'Rows':100,'UniqueEvents':100,'MaximumCopies':1})['Status'],'Succeeded')
    def test_duplicate_not_success(self):
        self.assertEqual(classify(E,S,{'Rows':100,'UniqueEvents':99,'MaximumCopies':2})['Status'],'Needs attention')
    def test_timeout_is_not_confirmed_failure(self):
        self.assertEqual(classify(E,dict(S,last_error='RECONCILIATION_REQUIRED'))['Status'],'Needs attention')
    def test_permanent_failure(self):
        f=classify(E,S,failure={'ErrorCode':'BadRequest_Test','FailureStatus':'Permanent'})
        self.assertEqual(f['Status'],'Failed'); self.assertEqual(f['ErrorCode'],'BadRequest_Test')
    def test_transient_remains_pending(self):
        self.assertEqual(classify(E,S,failure={'FailureStatus':'Transient'})['Status'],'Pending')
    def test_verified_survives_old_failure(self):
        self.assertEqual(classify(E,{'status':'VERIFIED'},failure={'FailureStatus':'Permanent'})['Status'],'Succeeded')
    def test_partial_rows_not_success(self):
        self.assertEqual(classify(E,S,{'Rows':99,'UniqueEvents':99,'MaximumCopies':1})['Status'],'Pending')

class FabricDatabaseCorrelationTests(unittest.TestCase):
    def test_internal_database_id_matches_failure_record(self):
        import datetime as dt
        import hashlib
        import json
        import re
        from collections import Counter
        from types import SimpleNamespace
        from urllib.parse import unquote
        document=json.dumps({'files':[dict(E,table='calls',bytes=100)]}).encode()
        state=dict(S,manifest_path='ready/test.json',manifest_sha256=hashlib.sha256(document).hexdigest(),
                   first_submission_utc='2026-12-01T09:00:00+00:00')
        class Blob:
            def __init__(self,path): self.path=path
            def download_blob(self):return self
            def readall(self):return json.dumps(state).encode() if 'checkpoints/' in self.path else document
        class Container:
            def list_blobs(self,**kwargs):return [SimpleNamespace(name='_ingestion/checkpoints/test.json')]
            def get_blob_client(self,path):return Blob(path)
        class Service:
            def __init__(self,*args,**kwargs):pass
            def get_container_client(self,name):return Container()
        class Token:
            def __init__(self,*args):pass
            def token(self):return 'unused'
        class Builder:
            @staticmethod
            def with_token_provider(*args):return None
        class Query:
            def __init__(self,*args):pass
            def execute_query(self,db,q):
                return SimpleNamespace(primary_results=[[{'Database':'internal-database-id'}] if 'current_database()' in q else []])
            def execute_mgmt(self,db,q):
                assert 'internal-database-id' in q, 'Must filter with canonical Fabric database ID'
                assert 'split(IngestionSourcePath,"?")[0]' in q, 'Must strip SAS server-side'
                return SimpleNamespace(primary_results=[[{'Table':'Calls','SafeSource':'https://example.blob.core.windows.net/landing/data/calls/file.parquet',
                    'ErrorCode':'BadRequest_MappingReferenceWasNotFound','FailureKind':'Permanent',
                    'OperationId':'operation-id','FailedOn':dt.datetime(2026,12,1,9,1,tzinfo=dt.timezone.utc)}]])
        scope=dict(ns,dt=dt,hashlib=hashlib,json=json,re=re,Counter=Counter,unquote=unquote,
                   BlobServiceClient=Service,FabricToken=Token,KustoClient=Query,KustoConnectionStringBuilder=Builder,
                   QueuedIngestClient=lambda *args:None,
                   KustoIngestStatusQueues=lambda *args:SimpleNamespace(failure=SimpleNamespace(peek=lambda n:[])))
        fn=next(n for n in module.body if isinstance(n,ast.FunctionDef) and n.name=='read_status')
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'status','exec'),scope)
        view=scope['read_status']({'storage_account':'example','source_container':'landing','control_container':'landing',
            'workspace_identity_object_id':'workspace-id','query_uri':'https://query.example','ingest_uri':'https://ingest.example',
            'database':'Friendly display name','tables':{'calls':'Calls'},'mapping':'mapping','ready_prefix':'ready/'})
        self.assertEqual(view['counts'],{'Failed':1})
        self.assertEqual(view['files'][0]['ObservedRows'],0)
        self.assertEqual(view['files'][0]['ErrorCode'],'BadRequest_MappingReferenceWasNotFound')

if __name__=='__main__':unittest.main()
