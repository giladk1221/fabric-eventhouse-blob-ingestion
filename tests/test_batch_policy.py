import unittest
from datetime import datetime,timedelta,timezone
from blob_ingestion.batch_policy import select_batch
NOW=datetime(2026,1,1,tzinfo=timezone.utc)
class BatchPolicyTests(unittest.TestCase):
    def setUp(self):
        self.p={'trigger':'files','min_files':100,'min_bytes':512,'max_files':1000,'max_bytes':4096,'max_wait_seconds':900}
    def item(self,path='a',files=100,size=100,age=0,pending=False):
        return {'path':path,'files':files,'bytes':size,'committed_at':NOW-timedelta(seconds=age),'pending':pending}
    def decide(self,items,**overrides):return select_batch(items,dict(self.p,**overrides),NOW)
    def test_file_threshold(self):
        self.assertFalse(self.decide([self.item(files=99)])[1]['ready'])
        self.assertTrue(self.decide([self.item(files=100)])[1]['ready'])
    def test_size_threshold_ignores_count(self):
        self.assertFalse(self.decide([self.item(files=100,size=511)],trigger='size')[1]['ready'])
        self.assertTrue(self.decide([self.item(files=1,size=512)],trigger='size')[1]['ready'])
    def test_either_accepts_either_threshold(self):
        self.assertTrue(self.decide([self.item(files=1,size=512)],trigger='either')[1]['ready'])
        self.assertTrue(self.decide([self.item(files=100,size=1)],trigger='either')[1]['ready'])
    def test_maximum_wait_releases_small_batch(self):
        self.assertEqual(self.decide([self.item(files=1,age=900)])[1]['reason'],'maximum_wait')
    def test_whole_manifests_respect_both_caps(self):
        selected,d=self.decide([self.item('a',60,200,10),self.item('b',60,200)],min_files=50,max_files=100)
        self.assertEqual([x['path'] for x in selected],['a'])
        self.assertEqual(d['files'],60)
        selected,_=self.decide([self.item('a',50,400,10),self.item('b',50,400)],min_bytes=100,max_bytes=600)
        self.assertEqual(len(selected),1)
    def test_pending_work_bypasses_thresholds_and_precedes_new(self):
        selected,d=self.decide([self.item('new',100,100,100),self.item('pending',1,1,0,True)])
        self.assertEqual(d['reason'],'recovery');self.assertTrue(d['ready'])
        self.assertEqual([x['path'] for x in selected],['pending'])
    def test_oversized_manifest_fails_instead_of_waiting_forever(self):
        with self.assertRaisesRegex(ValueError,'exceeds the run cap'):
            self.decide([self.item(files=101)],min_files=1,max_files=100)
    def test_invalid_policy_and_empty_batch(self):
        with self.assertRaises(ValueError):self.decide([],min_files=1001)
        self.assertFalse(self.decide([])[1]['ready'])
    def test_manifest_count_is_bounded(self):
        selected,d=self.decide([self.item(str(i),1,1) for i in range(11)])
        self.assertEqual(len(selected),10)
if __name__=='__main__':unittest.main()
