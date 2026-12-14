import unittest
from unittest.mock import patch
from gpuq import client


class ClientTests(unittest.TestCase):
    def setUp(self):
        self.status = dict(user='b',now=100,owners={'a':[2,3],'b':[0,1]},
            workers={},error='',grace=900,limit=360,
            cards=[dict(id=i,used=0,total=80,util=0,busy=i==2) for i in range(4)],
            jobs=[dict(id='abc',name='test',user='a',mode='borrow',count=2,state='running',
                       cards=[3,0],borrowed=[0],end=180,stop=155,reason='Owner request')])

    def test_check(self):
        info=client.check(self.status)
        self.assertEqual(info['idle_owned'],[1])
        self.assertEqual(info['cards'][2]['state'],'external')
        self.assertEqual(info['returns'][0]['deadline'],155)
        self.status['error']='offline'
        self.assertEqual(client.check(self.status)['idle_owned'],[])

    def test_wait(self):
        with patch.object(client,'rpc',return_value=self.status):
            self.assertEqual(client.wait('abc',0)[1],124)
            self.status['jobs'][0].update(state='failed',ended=110)
            self.assertEqual(client.wait('abc',0)[1],1)
            self.status['jobs'][0].update(state='done')
            self.assertEqual(client.wait('abc',0)[1],0)
            with self.assertRaises(ValueError):client.job('missing')
