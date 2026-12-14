import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4
from gpuq import runtime as rt
from gpuq.core import Queue


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        tmp=tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        cfg={**rt.CFG,'owners':{'a':[2,3],'b':[0,1]}}
        self.q=Queue(cfg,':memory:')
        self.addCleanup(self.q.db.close)
        self.q.cards={i:dict(busy=False,uuid=str(i)) for i in range(4)}
        self.q.error=''
        self.now=self.q.updated=1000
        self.calls=[]
        def rpc(op,**kw):
            self.calls.append(op)
            return self.q.handle('a',dict(op=op,**kw),self.now)
        mocks=patch.multiple(rt,HOME=Path(tmp.name),USER='a',CFG=cfg,rpc=rpc,observe=lambda cfg:self.q.cards)
        mocks.start()
        self.addCleanup(mocks.stop)
        self.key=str(uuid4())
        self.d=rt.local(self.key)
        self.d.mkdir()
        spec=dict(id=self.key,count=2,minimum=2,minutes=1,mode='owned',name='test')
        rt.write(self.d/'spec',dict(**spec,argv=['/bin/sh','-c','echo run >> result'],cwd=str(self.d)))
        rpc('submit',**spec)
        self.j=rpc('poll',protocol=3,ready=[self.key])[0]
        self.attempt=self.j['attempt']
        rt.write(self.d/'pending',self.j)

    def test_once(self):
        rt.supervise(self.key,self.attempt)
        rt.supervise(self.key,self.attempt)
        rt.tick()
        self.assertEqual((self.d/'result').read_text(),'run\n')
        self.assertEqual(self.j['state'],'done')
        self.assertGreater(self.j['actual_seconds'],0)

    def test_rpc_lost(self):
        orig=rt.rpc
        def lost(*args,**kwargs):
            orig(*args,**kwargs)
            raise OSError('response lost')
        with patch.object(rt,'rpc',lost),self.assertRaises(OSError):
            rt.supervise(self.key,self.attempt)
        self.assertFalse((self.d/'done').exists())
        self.assertFalse((self.d/'grant').exists())
        rt.tick()
        self.assertEqual(self.j['state'],'queued')
        self.assertFalse((self.d/'result').exists())

    def test_uncertain(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=True)
        rt.write(self.d/'grant',dict(attempt=self.attempt))
        with patch.object(rt,'launch') as launch:
            rt.tick()
            rt.tick()
            launch.assert_not_called()
        self.assertEqual(self.j['phase'],'uncertain')
        self.assertEqual(self.j['state'],'running')
        self.assertFalse((self.d/'done').exists())

    def test_live_lock(self):
        guard=rt.lock(self.key+'/supervisor.lock')
        self.addCleanup(guard.close)
        with patch.object(rt,'launch') as launch:
            rt.tick()
            launch.assert_not_called()

    def test_cancel_before_launch(self):
        rt.rpc('cancel',id=self.key,confirm_running=True)
        rt.tick()
        self.assertEqual(self.j['state'],'cancelled')
        self.assertFalse((self.d/'result').exists())

    def test_concurrent_changes_and_stale_form(self):
        from concurrent.futures import ThreadPoolExecutor
        original=rt.sharing()
        with ThreadPoolExecutor(max_workers=2) as pool:
            a=pool.submit(rt.sharing,lend=False)
            b=pool.submit(rt.sharing,borrow=True)
            a.result()
            b.result()
        self.assertEqual(rt.sharing(),dict(original,lend=False,borrow=True))
        with self.assertRaises(ValueError):rt.sharing(lend=True,expected=original)
        self.assertFalse(rt.sharing(idle_minutes=20,expected=original)['lend'])

    def test_broken_spec_skipped(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=False)
        (self.d/'spec').write_text('{')
        other=rt.submit(['/bin/true'],str(self.d),'next',2,5,'owned')
        with patch.object(rt,'launch') as launch:
            rt.tick()
            launch.assert_called_once_with(other)
        self.assertEqual(self.j['reason'],'Invalid launch spec')
        self.assertEqual(other['cards'],[2,3])

    def test_wrong_metadata_skipped(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=False)
        spec=rt.read(self.d/'spec')
        spec['count']=1
        rt.write(self.d/'spec',spec)
        with patch.object(rt,'launch') as launch:
            rt.tick()
            launch.assert_not_called()
        self.assertEqual(self.j['reason'],'Invalid launch spec')

    def test_launch_failure_backoff(self):
        behind=rt.submit(['/bin/true'],str(self.d),'next',2,5,'owned')
        with patch.object(rt,'launch',side_effect=PermissionError('local launch unavailable')):
            rt.tick()
        self.assertEqual(self.j['state'],'queued')
        with patch.object(rt,'launch') as launch:
            rt.tick()
            launch.assert_called_once_with(behind)

    def test_corrupt_records_hold_until_verified(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=True)
        (self.d/'started').write_text('{')
        (self.d/'done').write_text('null')
        with patch.object(rt,'launch') as launch:
            rt.tick()
            self.assertEqual(self.j['phase'],'uncertain')
            launch.assert_not_called()
        with patch.object(rt.sys.stdin,'isatty',return_value=True),patch('builtins.input',return_value=self.key):
            self.assertEqual(rt.reconcile(self.key)['state'],'failed')

    def test_corrupt_settings_keep_heartbeat(self):
        (rt.HOME/'sharing').write_text('{')
        with patch.object(rt,'launch'):rt.tick()
        w=self.q.workers['a']
        self.assertTrue(w['settings_error'])
        self.assertFalse(w['lend'] or w['borrow'])

    def test_skip_unrelated_specs(self):
        for _ in range(10):
            d=rt.local(str(uuid4()))
            d.mkdir()
            (d/'spec').write_text('{')
        self.assertEqual(rt.pending_specs(rt.rpc('pending')),({},[]))

    def test_partial_sharing_file_fails_closed(self):
        for value in ({},{'borrow':True},{'lend':True}):
            rt.write(rt.HOME/'sharing',value)
            settings=rt.worker_settings()
            self.assertTrue(settings['settings_error'])
            self.assertFalse(settings['lend'] or settings['borrow'])
        rt.write(rt.HOME/'sharing',dict(lend=False,borrow=True))
        self.assertFalse(rt.worker_settings()['lend'])
        self.assertTrue(rt.worker_settings()['borrow'])

    def test_full_disk_after_spawn_still_waits_and_reports_exit(self):
        import errno
        original=rt.write
        def fault(path,value):
            if path.name in ('started','done'):raise OSError(errno.ENOSPC,'simulated')
            original(path,value)
        with patch.object(rt,'write',side_effect=fault):
            rt.supervise(self.key,self.attempt)
        self.assertEqual(self.j['state'],'done')
        self.assertEqual((self.d/'result').read_text(),'run\n')
        self.assertEqual(self.j['code'],0)

    def test_completion_before_cancel_marker(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=True)
        rt.rpc('cancel',id=self.key,confirm_running=True)
        rt.write(self.d/'done',dict(code=0,stopped=False))
        with patch.object(rt,'write',side_effect=OSError('simulated')) as write:
            rt.maintain(self.j)
            write.assert_not_called()
        self.assertEqual(self.j['state'],'done')

    def test_existing_cancel_marker_not_rewritten(self):
        rt.rpc('confirm',id=self.key,attempt=self.attempt,idle=True)
        rt.rpc('cancel',id=self.key,confirm_running=True)
        rt.write(self.d/'manual_cancel',True)
        with rt.lock(self.key+'/supervisor.lock'),patch.object(rt,'write') as write:
            rt.maintain(self.j)
            write.assert_not_called()
