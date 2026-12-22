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
        return self.q.handle(u,dict(op='poll',protocol=3,ready=list(self.q.items),lend=lend,borrow=borrow),self.t)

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
            self.q.handle(u,dict(op='finish',attempt=j['attempt'],id=j['id'],code=0),self.t)

    def test_permissions(self):
        j=self.add('a',3,'borrow')
        self.assertFalse(self.poll('a',borrow=False))
        self.poll('b',lend=False)
        self.assertFalse(self.poll('a'))
        with self.assertRaises(ValueError):self.q.handle('b',dict(op='cancel',id=j['id']),self.t)
        with self.assertRaises(ValueError):self.add('a',3)
        with self.assertRaises(ValueError):self.poll('stranger')

    def test_recall_whole_group(self):
        j=self.add('a',3,'borrow')
        self.poll('a')
        self.assertEqual(j['borrowed'],[0,1])
        self.assertTrue(self.confirm(j))
        self.add('b')
        self.assertFalse(self.poll('b'))
        self.assertEqual(j['return_requested'],self.t)
        self.finish(j)
        self.assertEqual(len(self.poll('b')),1)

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
        self.assertEqual(len(a['cards']),2)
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
        self.q.handle(j['user'],dict(op='finish',attempt=j['attempt'],id=j['id'],code=code),self.t)

    def confirm(self,j,idle=True):
        return self.q.handle(j['user'],dict(op='confirm',attempt=j['attempt'],id=j['id'],idle=idle),self.t)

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
        self.add('a',2,after=j['id'])
        self.q.handle('a',dict(op='poll',protocol=3,lend=True,ready=[]),self.t)
        other=self.add('b',3,'borrow')
        self.poll('b')
        self.assertTrue(self.confirm(other))
        self.assertNotIn('return_requested',other)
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
        self.q.cards[0]['busy']=True
        self.q.sample(self.t)
        self.q.cards[0]['busy']=False
        self.finish(j)
        again=self.add('a',3,'borrow')
        self.assertTrue(self.poll('a'))
        self.assertTrue(self.confirm(again))
        self.finish(again)
        self.add('a',3,'borrow')
        self.t=self.q.updated=self.t+1800
        self.q.cards[1]['busy']=True
        self.poll('b',lend='auto')
        self.assertFalse(self.poll('a'))
        self.q.cards[1]['busy']=False
        self.assertFalse(self.poll('a'))

    def test_external_borrower_preserves_clock_until_physically_free(self):
        self.t=self.q.updated=self.t+1801
        self.q.cards[0].update(busy=True,owner_active=False,unknown_user=False)
        self.poll('b',lend='auto')
        j=self.add('a',4,'borrow')
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.status()['workers']['b']['availability'],'busy')
        self.q.cards[0]['busy']=False
        self.assertEqual(self.poll('a'),[j])

    def test_owner_use_on_either_card_resets_pair(self):
        self.t=self.q.updated=self.t+1801
        self.q.cards[1].update(busy=True,owner_active=True)
        self.poll('b',lend='auto')
        self.q.cards[1].update(busy=False,owner_active=False)
        self.add('a',4,'borrow')
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.status()['workers']['b']['idle_seconds'],0)
        self.t=self.q.updated=self.t+1800
        self.poll('b',lend='auto')
        self.assertTrue(self.poll('a'))

    def test_unidentified_external_user_resets_timer(self):
        self.t=self.q.updated=self.t+1801
        self.q.cards[0].update(busy=True,owner_active=False,unknown_user=True)
        self.poll('b',lend='auto')
        self.q.cards[0].update(busy=False,unknown_user=False)
        self.add('a',4,'borrow')
        self.assertFalse(self.poll('a'))

    def test_observe_attributes_owner_and_does_not_expose_pid(self):
        from gpuq.core import observe
        from unittest.mock import patch
        from types import SimpleNamespace
        raw=['0, u0, gpu, 100, 80000, 0, 30\n2, u2, gpu, 100, 80000, 0, 30\n',
             'u0, 67891\nu2, 67891\n']
        with patch('gpuq.core.subprocess.check_output',side_effect=raw), \
             patch('gpuq.core.os.stat',return_value=SimpleNamespace(st_uid=42)), \
             patch('gpuq.core.pwd.getpwuid',return_value=SimpleNamespace(pw_name='a')):
            cards=observe(self.cfg)
        self.assertFalse(cards[0]['owner_active'])
        self.assertTrue(cards[2]['owner_active'])
        self.assertTrue(cards[0]['busy'] and cards[2]['busy'])
        self.assertNotIn('67891',json.dumps(cards))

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
        self.q.handle('b',dict(op='poll',protocol=3,ready=[],lend='auto',idle_minutes=0,long_minutes=49),self.t)
        self.assertFalse(self.poll('a'))
        self.q.handle('b',dict(op='poll',protocol=3,ready=[],lend='auto',idle_minutes=0,long_minutes=50),self.t)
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
        self.q.handle('a',dict(op='finish',attempt=j['attempt'],id=j['id'],code=0,actual_seconds=7199.4),self.t)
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
        self.poll('a')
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

    def status(self,u='b'):
        return self.q.handle(u,dict(op='status'),self.t)

    def test_no_partial_loans_even_with_immediate_lending(self):
        self.q.cards[0]['busy']=True
        self.add('a',3,'borrow')
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.status()['workers']['b']['lendable'],[])
        self.q.cards[0]['busy']=False
        self.assertEqual(self.poll('a')[0]['borrowed'],[0,1])

    def test_single_jobs_cannot_split_pair(self):
        self.add('a',2)
        self.poll('a')
        one=self.add('a',1,'borrow')
        two=self.add('a',1,'borrow')
        self.poll('a')
        self.assertEqual([one['state'],two['state']],['queued','queued'])
        pair=self.add('a',2,'borrow')
        self.poll('a')
        self.assertEqual(pair['borrowed'],[0,1])
        self.assertTrue(self.confirm(pair))

    def test_elastic_owner_target(self):
        job=self.add('a',4,'borrow',minimum=2)
        owner=self.add('b',2,minimum=1)
        self.assertFalse(self.status()['workers']['b']['can_lend'])
        self.poll('a')
        self.poll('b')
        self.assertEqual(job['cards'],[2,3])
        self.assertEqual(owner['cards'],[0,1])

    def test_ready_filter(self):
        lost=self.add('a',2)
        real=self.add('a',2)
        jobs=self.q.handle('a',dict(op='poll',protocol=3,ready=[real['id']]),self.t)
        self.assertEqual(jobs,[real])
        self.assertEqual(lost['reason'],'Launch spec missing')

    def test_approval_only_if_needed_and_possible(self):
        j=self.add('a',2,'borrow',480)
        self.assertFalse(self.status()['requests'])
        self.poll('a')
        self.assertFalse(j['borrowed'])
        k=self.add('a',2,'borrow',480)
        self.poll('b',lend=False)
        self.assertFalse(self.status()['requests'])
        self.poll('b',lend=True)
        self.assertEqual(self.status()['requests'],[k])

    def test_offer_and_lendable_agree(self):
        self.add('b',4,'borrow')
        for w in self.status()['workers'].values():
            self.assertEqual(w['availability'],'allocated')
            self.assertEqual(w['lendable'],[])

    def test_delayed_confirm_rechecks_reservation(self):
        self.q.handle('b',dict(op='reserve',start=self.t+60,minutes=30,cards=[1]),self.t)
        j=self.add('a',4,'borrow',1)
        self.poll('a')
        self.t+=10
        self.assertFalse(self.confirm(j))
        self.assertEqual(j['state'],'queued')

    def test_expire_pending_and_reject_old_confirm(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        old=j['attempt']
        self.t=self.q.updated=self.t+61
        owner=self.add('b',2)
        self.assertEqual(self.poll('b'),[owner])
        self.assertEqual(j['state'],'queued')
        self.finish(owner)
        self.poll('a')
        self.assertNotEqual(j['attempt'],old)
        with self.assertRaises(ValueError):
            self.q.handle('a',dict(op='confirm',id=j['id'],attempt=old,idle=True),self.t)
        self.assertTrue(self.confirm(j))

    def test_confirmed_never_expires(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.t=self.q.updated=self.t+5000
        self.add('b',4,'borrow')
        self.assertFalse(self.poll('b'))
        self.assertIn('return_requested',j)
        self.assertEqual(j['state'],'running')

    def test_retry_after_confirm_rechecks_owner(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        owner=self.add('b',2)
        self.q.handle('a',dict(op='retry',attempt=j['attempt'],id=j['id']),self.t)
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.poll('b'),[owner])

    def test_elastic_and_fixed_take_turns(self):
        for _ in range(3):
            self.add('a',4,'borrow',minimum=2)
            self.add('b',4,'borrow')
        for u in 'ababab':
            other='a' if u=='b' else 'b'
            self.assertFalse(self.poll(other))
            j=self.poll(u)[0]
            self.assertEqual(len(j['cards']),4)
            self.assertTrue(self.confirm(j))
            self.status()
            self.assertNotIn('return_requested',j)
            self.t+=1
            self.finish(j)

    def test_approval_survives_short_backfill(self):
        long=self.add('a',4,'borrow',480)
        short=self.add('a',4,'borrow',20)
        self.assertEqual(self.status()['requests'],[long])
        self.assertEqual(self.poll('a'),[short])
        self.assertTrue(self.confirm(short))
        self.assertEqual(self.status()['requests'],[long])
        self.q.handle('b',dict(op='approve',id=long['id']),self.t)
        self.assertEqual(self.poll('a'),[short])
        self.finish(short)
        self.poll('b',lend=False)
        self.assertFalse(self.poll('a'))
        self.poll('b')
        self.assertEqual(self.poll('a'),[long])

    def test_cancelled_pending_not_a_turn(self):
        a=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(a))
        self.finish(a)
        self.t+=1
        b=self.add('b',4,'borrow')
        self.poll('b')
        self.q.handle('b',dict(op='cancel',id=b['id'],confirm_running=True),self.t)
        self.assertFalse(self.confirm(b))
        self.add('a',4,'borrow')
        first=self.add('b',4,'borrow')
        self.assertEqual(self.poll('b'),[first])

    def test_detected_busy_resets_only_affected_owner(self):
        self.t=self.q.updated=self.t+1800
        self.poll('b',lend='auto')
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertFalse(self.q.handle('a',dict(op='confirm',attempt=j['attempt'],id=j['id'],
                                                idle=False,busy_ids=[0]),self.t))
        self.q.cards[0]['busy']=False
        self.assertFalse(self.poll('a'))
        self.assertEqual(self.status()['workers']['b']['idle_seconds'],0)
        self.assertEqual(self.status()['workers']['a']['idle_seconds'],1800)

    def test_recalculate_auto_but_preserve_manual_recall(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        owner=self.add('b',1)
        self.status()
        self.assertIn('return_requested',j)
        self.q.handle('b',dict(op='cancel',id=owner['id']),self.t)
        self.status()
        self.assertNotIn('return_requested',j)
        self.q.handle('b',dict(op='recall',id=j['id']),self.t)
        self.status()
        self.assertEqual(j['return_reason'],'Owner request')

    def test_cancel_reason_independent_of_recall(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.q.handle('a',dict(op='cancel',confirm_running=True,id=j['id']),self.t)
        self.q.handle('b',dict(op='recall',id=j['id']),self.t)
        self.q.handle('a',dict(op='finish',id=j['id'],attempt=j['attempt'],stopped=True,code=-15),self.t)
        self.assertEqual((j['state'],j['reason']),('cancelled','Cancelled'))

    def test_natural_exit_before_cancel(self):
        j=self.add('a')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.q.handle('a',dict(op='cancel',confirm_running=True,id=j['id']),self.t)
        self.finish(j)
        self.assertEqual((j['state'],j['reason']),('done','Exited before cancellation'))

    def test_stale_and_reservation_reasons(self):
        j=self.add('a',4,'borrow')
        self.assertEqual(self.status()['workers']['b']['availability'],'allocated')
        self.q.error='offline'
        self.status()
        self.assertEqual(j['reason'],'Waiting for telemetry')
        self.q.error=''
        self.q.handle('b',dict(op='reserve',start=self.t+120,minutes=15,cards=[1]),self.t)
        self.assertEqual(self.status()['workers']['b']['next_reservation'],self.t+120)
        self.assertEqual(j['reason'],'Reservation conflict')

    def test_same_round_backfill(self):
        first=self.add('a',1,m=180)
        pair=self.add('a',2,m=180)
        too_long=self.add('a',1,m=181)
        last=self.add('a',1,m=180)
        self.assertEqual(self.poll('a'),[first,last])
        self.assertEqual((pair['state'],too_long['state']),('queued','queued'))

    def test_owner_blocks_expansion_before_priority_sort(self):
        elastic=self.add('a',4,'borrow',30,minimum=2)
        owner=self.add('b',2,m=30)
        later=self.add('a',1,m=480)
        self.assertEqual(self.poll('a'),[elastic])
        self.assertEqual(self.poll('b'),[owner])
        self.assertEqual(later['state'],'queued')

    def test_permission_change_during_claim(self):
        fixed=self.add('a',4,'borrow')
        elastic=self.add('b',4,'borrow',minimum=2)
        self.poll('a')
        self.poll('b',borrow=False)
        self.assertFalse(self.confirm(fixed))
        self.assertEqual(self.poll('b',borrow=False),[elastic])
        self.assertEqual(elastic['cards'],[0,1])

    def test_exit_reason_independent_of_return(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.q.handle('b',dict(op='recall',id=j['id']),self.t)
        self.finish(j,42)
        self.assertEqual(j['reason'],'Exit 42')
        self.assertEqual(j['return_reason'],'Owner request')
        self.assertNotIn('competitors',j)

    def test_history_pages(self):
        for i in range(205):
            j=self.add('a')
            j.update(state='done',start=self.t-3600,ended=self.t,cards=[2],competitors=['hidden']*20)
            self.q.save(j)
        pages=[self.q.handle('a',dict(op='status',page=p),self.t) for p in range(3)]
        self.assertEqual([len(x['jobs']) for x in pages],[100,100,5])
        self.assertEqual(len({j['id'] for x in pages for j in x['jobs']}),205)
        self.assertEqual(pages[0]['hours']['a'],205)
        self.assertNotIn('competitors',pages[0]['jobs'][0])
        self.assertEqual(self.q.handle('a',dict(op='detail',id=pages[2]['jobs'][0]['id']),self.t)['state'],'done')

    def test_owner_submits_during_worker_scan(self):
        loan=self.add('a',4,'borrow')
        self.poll('a')
        self.assertEqual(self.q.handle('b',dict(op='pending'),self.t),[])
        owner=self.add('b',2)
        self.q.handle('b',dict(op='poll',protocol=3,lend=True,specs={},missing=[]),self.t)
        self.assertNotIn(owner['id'],self.q.missing)
        self.assertFalse(self.confirm(loan))
        self.assertEqual(self.poll('b'),[owner])

    def test_competing_elastic_loses_expansion_before_confirm(self):
        loan=self.add('a',4,'borrow')
        elastic=self.add('b',4,'borrow',minimum=2)
        self.poll('a')
        self.add('a',1)
        self.assertFalse(self.confirm(loan))
        self.assertEqual(self.poll('b'),[elastic])
        self.assertEqual(elastic['cards'],[0,1])

    def test_retry_failure_yields(self):
        first=self.add('a',2)
        second=self.add('a',2)
        self.poll('a')
        self.assertTrue(self.confirm(first))
        self.q.handle('a',dict(op='retry',id=first['id'],attempt=first['attempt']),self.t)
        self.assertEqual(self.poll('a'),[second])

    def test_failed_cancel_never_reaches_worker(self):
        import sqlite3
        j=self.add('a',2)
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.q.db.execute('pragma query_only=on')
        with self.assertRaises(sqlite3.Error):
            self.q.handle('a',dict(op='cancel',id=j['id'],confirm_running=True),self.t)
        self.assertNotIn('cancel_requested',self.poll('a')[0])
        self.assertIn('database write failed',self.status()['error'])
        self.q.probe_storage(self.t)
        self.assertTrue(self.q.storage_error)
        self.q.db.execute('pragma query_only=off')
        self.q.probe_storage(self.t)
        self.assertFalse(self.q.storage_error)
        self.assertNotIn('cancel_requested',self.poll('a')[0])
        self.finish(j)

    def test_failed_claim_does_not_reserve_or_launch(self):
        import sqlite3
        j=self.add('a',2)
        self.q.db.execute('pragma query_only=on')
        with self.assertRaises(sqlite3.Error):self.poll('a')
        self.assertEqual(j['state'],'queued')
        self.assertFalse(self.q.active())
        self.assertFalse(self.poll('a'))

    def test_unapproved_new_elastic_during_confirm(self):
        loan=self.add('a',4,'borrow')
        owner=self.add('b',4,'borrow',minimum=2)
        self.poll('a')
        fallback=self.add('a',4,'borrow',480,minimum=2)
        self.assertFalse(self.confirm(loan))
        self.assertEqual(self.poll('b'),[owner])
        self.assertEqual(self.poll('a'),[fallback])
        self.assertFalse(owner['borrowed'] or fallback['borrowed'])

    def test_disconnect_preserves_block_notice(self):
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.poll('b',lend=False)
        requested=j['return_requested']
        self.t=self.q.updated=self.t+16
        self.poll('a')
        self.assertEqual(j.get('return_requested'),requested)
        self.poll('b',lend=False)
        self.assertEqual(j.get('return_requested'),requested)
        self.poll('b',lend=True)
        self.assertNotIn('return_requested',j)

    def test_no_launch_preserves_observed_idle_only(self):
        self.t=self.q.updated=self.t+1801
        self.poll('b',lend='auto')
        j=self.add('a',4,'borrow')
        self.poll('a')
        self.assertTrue(self.confirm(j))
        self.q.cards[2]['busy']=True
        self.q.sample(self.t)
        self.q.cards[2]['busy']=False
        self.q.handle('a',dict(op='retry',id=j['id'],attempt=j['attempt']),self.t)
        s=self.status()
        self.assertTrue(s['workers']['b']['can_lend'])
        self.assertEqual(s['workers']['a']['idle_seconds'],0)
