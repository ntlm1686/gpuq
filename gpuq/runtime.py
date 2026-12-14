"""Local-only coordinator RPC, private per-user job storage and supervision."""
import fcntl
import json
import math
import os
from pathlib import Path
import pwd
import secrets
import signal
import socket
import socketserver
import stat
import struct
import subprocess
import sys
import time
import uuid
from .core import Queue, observe

BASE=Path(__file__).resolve().parents[1]
LOCAL = BASE/'config.json'
CFG=json.loads((LOCAL if LOCAL.is_file() else BASE/'config.example.json').read_text())
USER=pwd.getpwuid(os.getuid()).pw_name
HOME=Path(CFG.get('state_dir','/var/tmp'))/('gpuq-'+str(os.getuid()))
SOCK=Path(CFG['socket'])
PYTHON=sys.executable
LIMIT=8388608


def private():
    if not LOCAL.is_file():
        raise RuntimeError('Copy config.example.json to config.json and configure local accounts first')
    os.umask(0o077)
    HOME.mkdir(exist_ok=True,mode=0o700)
    s=HOME.lstat()
    if s.st_uid!=os.getuid() or not stat.S_ISDIR(s.st_mode) or s.st_mode&0o077:
        raise RuntimeError('Unsafe private directory '+str(HOME))
    if USER not in CFG['owners']:raise RuntimeError('Account not configured')


def lock(name):
    f=(HOME/name).open('a')
    try:fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
    except OSError:
        f.close()
        raise
    return f


def write(p,v):
    tmp=p.with_name('.'+secrets.token_hex(8))
    with tmp.open('x') as f:
        try:
            json.dump(v,f)
            f.flush()
            os.fsync(f.fileno())
            tmp.replace(p)
        except OSError:
            tmp.unlink(missing_ok=True)
            raise


def read(p):
    return json.loads(p.read_text())


def token():
    p=HOME/'token'
    if not p.exists():
        try:
            with p.open('x') as f:f.write(secrets.token_urlsafe(32))
        except FileExistsError:pass
    s=p.read_text().strip()
    if len(s)<32:raise RuntimeError('Bad token')
    return s


def peer(s):
    return struct.unpack('3i',s.getsockopt(socket.SOL_SOCKET,socket.SO_PEERCRED,12))[1]


def rpc(op,**kwargs):
    with socket.socket(socket.AF_UNIX) as s:
        s.settimeout(15)
        s.connect(str(SOCK))
        if peer(s)!=pwd.getpwnam(CFG['coordinator']).pw_uid:raise ValueError('Untrusted coordinator')
        s.sendall(json.dumps(dict(op=op,**kwargs)).encode()+b'\n')
        with s.makefile('rb') as f:r=json.loads(f.readline())
        if 'error' in r:raise ValueError(r['error'])
        return r['data']


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(2)
        try:
            u=pwd.getpwuid(peer(self.connection)).pw_name
            if u not in self.server.queue.own:raise ValueError('Unknown account')
            line=self.rfile.readline(LIMIT)
            if not line.endswith(b'\n'):raise ValueError('Oversized or incomplete request')
            req=json.loads(line)
            result=dict(data=self.server.queue.handle(u,req))
        except Exception as e:result={'error':str(e)}
        self.wfile.write(json.dumps(result).encode()+b'\n')


def coordinate():
    if USER!=CFG['coordinator']:raise ValueError('Coordinator account only')
    mutex=lock('coordinator.lock')
    q=Queue(CFG,HOME/'gpuq.db')
    if any(not j.get('attempt') for j in q.active()):
        raise RuntimeError('Legacy jobs active. Let the old worker finish before upgrading')
    if os.path.lexists(SOCK):
        s=SOCK.lstat()
        if s.st_uid!=os.getuid() or not stat.S_ISSOCK(s.st_mode):raise RuntimeError('Unexpected socket path')
        SOCK.unlink()
    with socketserver.UnixStreamServer(str(SOCK),Handler) as srv:
        srv.queue=q
        os.chmod(SOCK,0o666) # peer UID checked by kernel, then allowlist in Queue
        srv.timeout=0.4
        next_check=0
        while True:
            if time.monotonic()>=next_check:
                try:
                    cards=observe(CFG)
                    if not set(q.owner)<=set(cards):raise ValueError('Missing configured GPU')
                    q.cards={i:cards[i] for i in sorted(q.owner)}
                    now=time.time()
                    if not q.fresh(now):
                        q.idle.clear()
                        q.prelaunch_idle.clear()
                    q.updated=now
                    q.error=''
                except Exception as e:q.error=str(e)
                q.probe_storage(time.time())
                q.sample(time.time())
                next_check=time.monotonic()+CFG['poll_seconds']
            srv.handle_request()


def local(key):
    return HOME/str(uuid.UUID(key))


def submit(argv,cwd,name,count,minutes,mode,minimum=None,after=None):
    if not argv or not all(isinstance(s,str) and '\x00' not in s for s in argv):
        raise ValueError('Missing command')
    path=Path(cwd or Path.home()).expanduser().resolve(strict=True)
    if not path.is_dir():raise ValueError('Invalid working directory')
    key=str(uuid.uuid4())
    d=local(key)
    d.mkdir(mode=0o700)
    spec=dict(id=key,name=name,after=after,count=count,minutes=minutes,mode=mode,minimum=count if minimum is None else minimum)
    write(d/'spec',dict(**spec,argv=argv,cwd=str(path)))
    return rpc('submit',**spec)


def sharing(lend=None,borrow=None,idle_minutes=None,long_minutes=None,expected=None):
    with (HOME/'sharing.lock').open('a') as guard:
        fcntl.flock(guard,fcntl.LOCK_EX)
        return update_sharing(lend,borrow,idle_minutes,long_minutes,expected)


def update_sharing(lend,borrow,idle_minutes,long_minutes,expected):
    p=HOME/'sharing'
    value=dict(lend='auto',borrow=False,idle_minutes=CFG['idle_minutes'],long_minutes=CFG['long_minutes'])
    if p.exists():
        stored=read(p)
        if (not isinstance(stored,dict) or not {'lend','borrow'}<=stored.keys() or set(stored)-set(value)
                or (type(stored.get('lend','auto'))!=bool and stored.get('lend','auto')!='auto')
                or type(stored.get('borrow',False))!=bool
                or any(type(stored.get(k,0))!=int or not 0<=stored.get(k,0)<=10**9
                       for k in ('long_minutes','idle_minutes'))):
            raise ValueError('Invalid sharing file')
        value.update(stored)
    changes=dict(lend=lend,borrow=borrow,idle_minutes=idle_minutes,long_minutes=long_minutes)
    if any(v is not None for v in changes.values()):
        for k,v in changes.items():
            if v is None:continue
            if expected is not None and expected.get(k)!=value[k] and value[k]!=v:
                raise ValueError('共享设置已在其他窗口更新，请刷新后重试')
            if k.endswith('_minutes'):
                if type(v)!=int or not 0<=v<=10**9:raise ValueError('Expected nonnegative minutes')
            elif type(v)!=bool and (k!='lend' or v!='auto'):raise ValueError('Invalid sharing setting')
            value[k]=v
        write(p,value)
    return value


def worker_settings():
    try:return sharing()
    except (ValueError,OSError,RecursionError):
        return dict(lend=False,borrow=False,settings_error=True)


def launch(j):
    d=local(j['id'])
    write(d/'pending',j)
    with (d/'log').open('ab') as log:
        subprocess.Popen([PYTHON,'-m','gpuq','_run',j['id'],j['attempt']],cwd=BASE,
                         stdin=subprocess.DEVNULL,stdout=log,stderr=log,start_new_session=True)


def supervise(key,attempt):
    with lock(key+'/supervisor.lock'):
        run_locked(key,attempt)


def report(*args):
    try:print(*args,flush=True)
    except OSError:pass


def save_completion(d,attempt,**result):
    try:write(d/'done',result)
    except OSError as exc:
        report('Completion record unavailable',exc)
        # An acknowledged RPC can complete the job even when local storage is full.
        # Otherwise the missing supervisor will surface for review, never replay.
        rpc('finish',id=d.name,attempt=attempt,**result)


def run_locked(key,attempt):
    d=local(key)
    if any((d/name).exists() for name in ('done','started','grant')):return
    j=read(d/'pending')
    if j['id']!=key or j['attempt']!=attempt:return
    spec=read(d/'spec')
    ids=j['cards']
    own=CFG['owners'][USER]
    allowed=own if spec['mode']=='owned' or not worker_settings()['borrow'] else sum(CFG['owners'].values(),[])
    valid=(all(j[k]==spec[k] for k in ('count','id','mode','minutes','minimum'))
           and j['user']==USER and len(set(ids))==len(ids) and spec['minimum']<=len(ids)<=spec['count']
           and set(ids)<=set(allowed)
           and all(u==USER or not set(group).intersection(ids) or set(group)<=set(ids)
                   for u,group in CFG['owners'].items()))
    busy_ids=[]
    telemetry_failed=False
    try:
        cards=observe(CFG)
        busy_ids=[i for i in ids if cards[i]['busy']]
        idle=valid and not busy_ids
    except (OSError,ValueError,KeyError,subprocess.SubprocessError):
        telemetry_failed=True
        idle=False
    # A lost response leaves no launch intent. A later tick rechecks under the same lock.
    if not rpc('confirm',id=key,attempt=attempt,idle=idle,
               busy_ids=busy_ids,telemetry_failed=telemetry_failed):return
    grant=dict(attempt=attempt,devices=[cards[i]['uuid'] for i in ids],ids=ids,
               supervisor=os.getpid(),confirmed_at=time.time())
    # Past this durable boundary, never automatically replay or expire the grant.
    write(d/'grant',grant)
    if (d/'manual_cancel').exists():
        save_completion(d,attempt,code=125,stopped=True)
        return
    env=dict(os.environ,CUDA_VISIBLE_DEVICES=','.join(grant['devices']),
             GPUQ_GPU_IDS=','.join(map(str,grant['ids'])),GPUQ_NGPUS=str(len(grant['ids'])),
             GPUQ_JOB_ID=key,PYTHONUNBUFFERED='1')
    env.pop('PYTHONPATH',None)
    env.pop('GPUQ_TOKEN',None)
    report('GPUQ physical GPUs',grant['ids'])
    try:
        started=time.time()
        begin=time.monotonic()
        p=subprocess.Popen(spec['argv'],cwd=spec['cwd'],env=env,start_new_session=True)
    except Exception as e:
        report('Launch failed:',e)
        save_completion(d,attempt,code=127,stopped=False)
        return
    metadata=dict(pid=os.getpid(),child=p.pid,started_at=started,attempt=attempt)
    retry_at=None
    try:write(d/'started',metadata)
    except OSError as exc:
        report('Start record unavailable, still supervising',exc)
        retry_at=time.monotonic()+5
    stopped=False
    while p.poll() is None:
        if retry_at is not None and time.monotonic()>=retry_at:
            try:
                write(d/'started',metadata)
                retry_at=None
            except OSError:
                retry_at=time.monotonic()+5
        if (d/'manual_cancel').exists():
            if p.poll() is not None:break
            try:os.killpg(p.pid,signal.SIGTERM)
            except ProcessLookupError:break
            stopped=True
            report('GPUQ sent SIGTERM to job group')
            until=time.monotonic()+CFG['terminate_seconds']
            while time.monotonic()<until:
                p.poll()
                try:os.killpg(p.pid,0)
                except ProcessLookupError:break
                time.sleep(0.25)
            else:
                try:
                    os.killpg(p.pid,0)
                    os.killpg(p.pid,signal.SIGKILL)
                except ProcessLookupError:pass
            break
        try:p.wait(timeout=0.5)
        except subprocess.TimeoutExpired:pass
    save_completion(d,attempt,code=p.wait(),stopped=stopped,started_at=started,finished_at=time.time(),
                    actual_seconds=round(time.monotonic()-begin,3))


def record(path):
    try:
        obj=read(path)
        if not isinstance(obj,dict):return None
        if path.name=='done':
            if type(obj.get('code'))!=int or type(obj.get('stopped'))!=bool:return None
            if set(obj)-{'code','stopped','started_at','finished_at','actual_seconds'}:return None
            if any(type(v) not in (int,float) or not math.isfinite(v)
                   for k,v in obj.items() if k not in ('code','stopped')):return None
        if path.name=='started':
            stamp=obj.get('started_at')
            if type(stamp) not in (int,float) or not math.isfinite(stamp):return None
        return obj
    except (OSError,ValueError,RecursionError,OverflowError):
        return None


def maintain(j):
    key=j['id']
    d=local(key)
    ref=dict(id=key,attempt=j['attempt'])
    done=record(d/'done')
    if done is not None and j.get('confirmed'):
        rpc('finish',**ref,**done)
        return
    if not d.is_dir():
        if j.get('confirmed'):rpc('uncertain',**ref)
        return
    if j.get('cancel_requested') and not (d/'manual_cancel').exists():
        try:write(d/'manual_cancel',True)
        except OSError as exc:report('Cannot deliver cancellation yet',key,exc)
    if (d/'started').exists() and 'started_at' not in j:
        started=record(d/'started')
        if started and started.get('attempt')==j['attempt']:
            rpc('started',**ref,started_at=started['started_at'])
    try:
        guard=lock(key+'/supervisor.lock')
    except BlockingIOError:
        return
    except OSError:
        rpc('uncertain' if j.get('confirmed') else 'launch_error',**ref)
        return
    try:
        if record(d/'done') is not None:return
        if any((d/name).exists() for name in ('grant','started','done')):
            if j.get('phase')!='uncertain':rpc('uncertain',**ref)
        elif j.get('confirmed'):
            if j.get('phase')=='launching' and (record(d/'pending') or {}).get('attempt')==j['attempt']:
                rpc('retry',**ref)
            else:rpc('uncertain',**ref)
        elif j.get('cancel_requested') or not (d/'spec').is_file():
            rpc('confirm',**ref,idle=False)
        else:
            guard.close()
            try:launch(j)
            except (OSError,subprocess.SubprocessError) as exc:
                print('Local launch failed',key,exc,flush=True)
                rpc('launch_error',**ref)
    finally:guard.close()


def pending_specs(keys):
    specs={}
    invalid=[]
    for key in keys:
        d=local(key)
        p=d/'spec'
        if not p.is_file():continue
        if any((d/f).exists() for f in ('grant','done','started')):continue
        try:
            spec=read(p)
            if (not isinstance(spec,dict) or spec['id']!=d.name or not isinstance(spec['argv'],list)
                    or not spec['argv'] or not isinstance(spec['cwd'],str) or not spec['cwd']
                    or not all(isinstance(x,str) and chr(0) not in x for x in spec['argv'])
                    or not spec['argv'][0] or chr(0) in spec['cwd']
                    or any(type(spec[k])!=int for k in ('count','minimum','minutes'))
                    or spec['mode'] not in ('owned','borrow','spare')):
                raise ValueError('Invalid spec')
            specs[d.name]=[spec[k] for k in ('count','minimum','minutes','mode')]
        except (ValueError,KeyError,OSError,TypeError,RecursionError):
            invalid.append(d.name)
    return specs,invalid


def tick():
    keys=rpc('pending')
    specs,invalid=pending_specs(keys)
    missing=list(set(keys).difference(specs,invalid))
    try:
        disk=os.statvfs(HOME)
        low_space=disk.f_bavail*disk.f_frsize<1024**3 or (disk.f_files>0 and disk.f_favail<100)
    except OSError:low_space=True
    jobs=rpc('poll',protocol=3,specs=specs,invalid=invalid,missing=missing,low_space=low_space,**worker_settings())
    for j in jobs:
        try:maintain(j)
        except Exception as e:
            # Transport failures are retriable, never record a synthetic job exit.
            print('GPUQ maintenance',j['id'],e,flush=True)


def reconcile(key):
    j=rpc('detail',id=key)
    if j['user']!=USER or j.get('phase')!='uncertain' or j['state']!='running':
        raise ValueError('Only an unverified supervisor can be reconciled')
    if not sys.stdin.isatty() or input('Verify all job processes exited. Type the full ID to mark failed: ')!=key:
        raise ValueError('Manual verification required')
    d=local(key)
    guard=lock(key+'/supervisor.lock') if d.is_dir() else None
    try:
        if record(d/'done') is not None:raise ValueError('Completion already recorded')
        cards=observe(CFG)
        if any(cards[i]['busy'] for i in j['cards']):raise ValueError('GPU still busy')
        return rpc('finish',id=key,attempt=j['attempt'],code=125)
    finally:
        if guard:guard.close()


def logs(key):
    f=local(key)/'log'
    if not f.exists():return ''
    with f.open('rb') as stream:
        stream.seek(max(0,f.stat().st_size-65536))
        return stream.read().decode(errors='replace')
