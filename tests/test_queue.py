import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from uuid import uuid4
from gpuq.core import Queue

class TestQueue(unittest.TestCase):
    def setUp(self):
        self.cfg=json.loads(Path('config.example.json').read_text())
        self.cfg['owners']={'a':[2,3],'b':[0,1]}
        self.tmp=TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'db'
        self.q=Queue(self.cfg,self.path)
        self.addCleanup(self.q.db.close)
        self.q.error=''
        self.q.cards={i:dict(busy=False) for i in range(4)}
        self.t=self.q.updated=10000
        self.poll('a')
        self.poll('b')

    def poll(self,u,lend=True,borrow=True):
        return self.q.handle(u,dict(op='poll',protocol=2,ready=list(self.q.items),lend=lend,borrow=borrow),self.t)

    def add(self,u,n=1,mode='owned',m=60,**kw):
        return self.q.handle(u,dict(op='submit',name='trial',id=str(uuid4()),count=n,
                                    minutes=m,mode=mode,**kw),self.t)

    def test_owner_first(self):
        a=self.add('a',4,'borrow')
        b=self.add('b',2)
        self.assertEqual(self.poll('a'),[])
        self.poll('b')
        self.assertEqual(b['cards'],[0,1])
        self.assertEqual(a['state'],'queued')

    def test_both_directions(self):
        for u,v in [('a','b'),('b','a')]:
            j=self.add(u,4,'borrow')
            self.poll(u)
            self.assertEqual(j['cards'],self.cfg['owners'][u]+self.cfg['owners'][v])
            self.q.handle(u,dict(op='finish',id=j['id'],code=0),self.t)

    def test_permissions(self):
        j=self.add('a',3,'borrow')
        self.assertFalse(self.poll('a',borrow=False))
        self.poll('b',lend=False)
        self.assertFalse(self.poll('a'))
        with self.assertRaises(ValueError):self.q.handle('b',dict(op='cancel',id=j['id']),self.t)
        with self.assertRaises(ValueError):self.add('a',3)
        with self.assertRaises(ValueError):self.poll('stranger')

    def test_recall_only_when_needed(self):
        j=self.add('a',3,'borrow')
        self.poll('a')
        self.add('b')
        self.poll('b')
        self.assertNotIn('return_requested',j)
        self.add('b')
        self.poll('b')
        self.assertEqual(j['return_requested'],self.t)
        self.assertEqual(len(self.poll('b')),1)
        self.q.handle('a',dict(op='finish',id=j['id'],code=-15,stopped=True),self.t)
        self.assertEqual(len(self.poll('b')),2)

    def test_spare_recall(self):
        j=self.add('a',4,'spare')
        self.poll('a')
        self.q.handle('b',dict(op='recall',id=j['id']),self.t)
        self.assertEqual(j['return_requested'],self.t)

    def test_external_and_stale(self):
        j=self.add('a',2)
        self.q.cards[3]['busy']=True
        self.assertFalse(self.poll('a'))
        self.q.cards[3]['busy']=False
        self.t+=30
        self.assertFalse(self.poll('a'))
        self.assertEqual(j['state'],'queued')

    def test_reservation(self):
        args=dict(op='reserve',start=self.t+1200,minutes=30,cards=[1])
        with self.assertRaises(ValueError):self.q.handle('a',args,self.t)
        self.q.handle('b',args,self.t)
        self.add('a',4,'borrow',30)
        self.assertFalse(self.poll('a'))
        self.add('a',4,'borrow',10)
        self.assertEqual(len(self.poll('a')),1)

    def test_backfill(self):
        self.add('a',1,m=50)
        self.poll('a')
        first=self.add('a',2)
        long=self.add('a',1,m=55)
        short=self.add('a',1,m=20)
        self.poll('a')
        self.assertEqual((first['state'],long['state'],short['state']),('queued','queued','running'))

    def test_recovery(self):
        j=self.add('a',2)
        self.poll('a')
        q=Queue(self.cfg,self.path)
        self.addCleanup(q.db.close)
        self.assertEqual(q.active()[0]['id'],j['id'])
        self.assertFalse(q.fresh(self.t))

    def test_cancel(self):
        j=self.add('a')
        self.q.handle('a',dict(op='cancel',id=j['id']),self.t)
        self.assertFalse(self.poll('a'))

    def test_elastic(self):
        a=self.add('a',4,'borrow',minimum=2)
        b=self.add('b',1)
        self.poll('a')
        self.poll('b')
        self.assertEqual(len(a['cards']),3)
        self.assertEqual(len(b['cards']),1)
        self.assertFalse(set(a['cards'])&set(b['cards']))
        self.assertEqual(b['borrowed'],[])

    def test_offline_owner(self):
        self.add('a',4,'borrow')
        self.t+=60
        self.q.updated=self.t
        self.assertFalse(self.poll('a'))

    def test_reserved_owner_can_run(self):
        self.q.handle('a',dict(op='reserve',start=self.t,minutes=60,cards=[2,3]),self.t)
        self.add('b',4,'borrow')
        self.assertFalse(self.poll('b'))
        self.add('a',2)
        self.assertEqual(self.poll('a')[0]['cards'],[2,3])

    def test_reservation_recalls_active_loan(self):
        j=self.add('b',4,'borrow')
        self.poll('b')
        self.q.handle('a',dict(op='reserve',start=self.t+300,minutes=60,cards=[3]),self.t)
        self.assertEqual(j['return_requested'],self.t)

    def test_disabled_lending_recalls_existing(self):
        j=self.add('a',3,'borrow')
        self.poll('a')
        self.poll('b',lend=False)
        self.assertEqual(j['reason'],'Owner disabled lending')
        self.assertFalse(self.poll('b',lend=False))

    def test_decline_overlapping_owners(self):
        self.cfg['owners']['a']=[0,2]
        with self.assertRaises(ValueError): Queue(self.cfg,':memory:')

    def finish(self,j,code=0):
        self.q.handle(j['user'],dict(op='finish',id=j['id'],code=code),self.t)

    def confirm(self,j,idle=True):
        return self.q.handle(j['user'],dict(op='confirm',id=j['id'],idle=idle),self.t)

    def test_four_runs_release_and_yield(self):
        chain=[self.add('a',4,'borrow')]
        for _ in range(3):
            chain.append(self.add('a',4,'borrow',after=chain[-1]['id']))
        self.assertEqual([j['state'] for j in chain],['queued','waiting','waiting','waiting'])
        self.poll('a')
        self.assertTrue(self.confirm(chain[0]))
        other=self.add('b',4,'borrow')
        self.t+=2
        self.finish(chain[0])
        self.assertEqual(chain[1]['eligible'],self.t)
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.poll('b')[0]['id'],other['id'])
        self.finish(other)
        for j in chain[1:]:
            self.assertFalse(self.q.active())
            self.assertEqual(self.poll('a')[0]['id'],j['id'])
            self.assertTrue(self.confirm(j))
            self.finish(j)

    def test_failed_chain_skips_without_allocating(self):
        a=self.add('a')
        b=self.add('a',after=a['id'])
        c=self.add('a',after=b['id'])
        self.poll('a')
        self.finish(a,1)
        for j in [b,c]:
            self.assertEqual(j['state'],'skipped')
            self.assertFalse(j['cards'])

    def test_dependency_cannot_reference_other_user(self):
        j=self.add('a')
        with self.assertRaises(ValueError):self.add('b',after=j['id'])

    def test_busy_at_launch_queues_again(self):
        j=self.add('a',2)
        self.poll('a')
        self.assertFalse(self.confirm(j,False))
        self.assertEqual(j['state'],'queued')
        self.assertFalse(j['cards'])
        self.poll('a')
        self.assertTrue(self.confirm(j))

    def test_owner_arrives_before_launch(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        other=self.add('b',2)
        self.assertFalse(self.confirm(j))
        self.assertEqual(j['state'],'queued')
        self.assertEqual(self.poll('b')[0]['id'],other['id'])

    def test_independent_borrowers_alternate(self):
        j=self.add('a',4,'borrow')
        second=self.add('a',4,'borrow')
        self.poll('a')
        self.t+=1
        other=self.add('b',4,'borrow')
        self.finish(j)
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.poll('b')[0]['id'],other['id'])
        self.assertEqual(second['state'],'queued')

    def test_waiting_does_not_recall(self):
        j=self.add('a',1)
        self.poll('a')
        self.add('a',2,after=j['id'])
        other=self.add('b',3,'borrow')
        self.poll('b')
        self.assertTrue(self.confirm(other))
        self.assertNotIn('return_requested',other)
        self.finish(j)
        self.poll('a')
        self.assertIn('return_requested',other)

    def test_direct_submissions_are_independent(self):
        jobs=[self.add('a',2) for _ in range(4)]
        for i,j in enumerate(jobs):
            self.assertEqual(self.poll('a'),[j])
            self.assertTrue(self.confirm(j))
            self.finish(j,1 if i==0 else 0)
            self.assertFalse(self.q.active())
            if i==0:
                self.q.cards[3]['busy']=True
                self.assertFalse(self.poll('a'))
                self.q.cards[3]['busy']=False
        self.assertEqual([j['state'] for j in jobs],['failed','done','done','done'])

    def test_two_single_card_jobs_in_parallel(self):
        a,b=self.add('a'),self.add('a')
        self.assertEqual(self.poll('a'),[a,b])
        self.assertEqual(a['cards'],[2])
        self.assertEqual(b['cards'],[3])

    def test_idle_pair(self):
        self.poll('b',lend='auto')
        self.add('a',4,'borrow')
        for elapsed in (0,1799,1800):
            self.t=self.q.updated=10000+elapsed
            self.poll('b',lend='auto')
            self.assertEqual(bool(self.poll('a')),elapsed==1800)
        j=self.q.active()[0]
        self.assertTrue(self.confirm(j))
        self.finish(j)
        self.add('a',3,'borrow')
        self.assertFalse(self.poll('a'))
        self.t=self.q.updated=self.t+1800
        self.q.cards[1]['busy']=True
        self.poll('b',lend='auto')
        self.assertFalse(self.poll('a'))
        self.q.cards[1]['busy']=False
        self.assertFalse(self.poll('a'))

    def test_negotiation(self):
        j=self.add('a',4,'borrow',361)
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.q.handle('b',dict(op='status'),self.t)['requests'],[j])
        with self.assertRaises(ValueError):self.q.handle('a',dict(op='approve',id=j['id']),self.t)
        self.q.handle('b',dict(op='approve',id=j['id']),self.t)
        self.assertEqual(self.poll('a'),[j])
        self.finish(j)
        self.assertEqual(self.add('a',4,'borrow',360),self.poll('a')[0])

    def test_custom(self):
        j=self.add('a',4,'borrow',50)
        self.q.handle('b',dict(op='poll',protocol=2,ready=[],lend='auto',idle_minutes=0,long_minutes=49),self.t)
        self.assertFalse(self.poll('a'))
        self.q.handle('b',dict(op='poll',protocol=2,ready=[],lend='auto',idle_minutes=0,long_minutes=50),self.t)
        self.assertEqual(self.poll('a'),[j])

    def test_overrun(self):
        j=self.add('a',4,'borrow',1)
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.t=self.q.updated=self.t+7200
        owner=self.add('b',2)
        self.poll('b')
        self.assertEqual(self.poll('a'),[j])
        self.assertIn('return_requested',j)
        self.assertNotIn('stop',j)
        self.assertNotIn('cancel_requested',j)
        with self.assertRaises(ValueError):self.q.handle('a',dict(op='cancel',id=j['id']),self.t)
        self.q.handle('a',dict(op='finish',id=j['id'],code=0,actual_seconds=7199.4),self.t)
        self.assertEqual((j['state'],j['estimated_seconds'],j['actual_seconds']),('done',60,7199.4))
        self.assertEqual(self.poll('b'),[owner])

    def test_messages(self):
        msg=dict(op='send',recipient='b',body='ETA?',sender='b')
        ack=self.q.handle('a',msg,self.t)
        q=Queue(self.cfg,self.path)
        self.addCleanup(q.db.close)
        self.assertEqual(q.handle('b',dict(op='messages'),self.t)[0]['sender'],'a')
        self.assertFalse(q.handle('b',dict(op='messages',after=ack['id']),self.t))
        with self.assertRaises(ValueError):q.handle('b',msg,self.t)

    def test_owner_block_overrides_idle_and_prior_approval(self):
        j=self.add('a',4,'borrow',480)
        self.q.handle('b',dict(op='approve',id=j['id']),self.t)
        self.t=self.q.updated=self.t+1801
        self.poll('b',lend=False)
        self.assertFalse(self.poll('a'))
        self.assertFalse(self.q.policy('b',self.t)['can_lend'])
        self.poll('b',lend='auto')
        self.assertEqual(self.poll('a'),[j])
        self.poll('b',lend=False)
        self.assertFalse(self.confirm(j))
        self.assertEqual(j['state'],'queued')

    def test_block_during_run(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.poll('b',lend=False)
        self.assertEqual(self.poll('a'),[j])
        self.assertNotIn('cancel_requested',j)
        self.assertNotIn('stop',j)
        self.finish(j)
        self.add('a',4,'borrow')
        self.assertFalse(self.poll('a'))
        owner=self.add('b',2)
        self.assertEqual(self.poll('b',lend=False),[owner])
