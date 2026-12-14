"""Local-only coordinator RPC, private per-user job storage and supervision."""
import fcntl
import json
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
    fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
    return f


def write(p,v):
    tmp=p.with_name('.'+secrets.token_hex(8))
    with tmp.open('x') as f:
        json.dump(v,f)
        f.flush()
        os.fsync(f.fileno())
    tmp.replace(p)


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
        with s.makefile('rb') as f:r=json.loads(f.readline(LIMIT))
        if 'error' in r:raise ValueError(r['error'])
        return r['data']


class Handler(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(2)
        try:
            u=pwd.getpwuid(peer(self.connection)).pw_name
            req=json.loads(self.rfile.readline(262144))
            result=dict(data=self.server.queue.handle(u,req))
        except Exception as e:result={'error':str(e)}
        self.wfile.write(json.dumps(result).encode()+b'\n')


def coordinate():
    if USER!=CFG['coordinator']:raise ValueError('Coordinator account only')
    mutex=lock('coordinator.lock')
    q=Queue(CFG,HOME/'gpuq.db')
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
                    if not q.fresh(now):q.idle.clear()
                    q.updated=now
                    q.error=''
                except Exception as e:q.error=str(e)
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


def sharing(lend=None,borrow=None,idle_minutes=None,long_minutes=None):
    p=HOME/'sharing'
    value=dict(lend='auto',borrow=False,idle_minutes=CFG['idle_minutes'],long_minutes=CFG['long_minutes'])
    if p.exists():value.update(read(p))
    changes=dict(lend=lend,borrow=borrow,idle_minutes=idle_minutes,long_minutes=long_minutes)
    if any(v is not None for v in changes.values()):
        for k,v in changes.items():
            if v is None:continue
            if k.endswith('_minutes'):
                if type(v)!=int or not 0<=v<=10**9:raise ValueError('Expected nonnegative minutes')
            elif type(v)!=bool and (k!='lend' or v!='auto'):raise ValueError('Invalid sharing setting')
            value[k]=v
        write(p,value)
    return value


def launch(j):
    d=local(j['id'])
    spec=read(d/'spec')
    if any(j[k]!=spec[k] for k in ('count','id','mode','minutes','minimum')) or j['user']!=USER:
        raise ValueError('Mismatched local job')
    ids=j['cards']
    own=CFG['owners'][USER]
    if len(set(ids))!=len(ids) or not spec['minimum']<=len(ids)<=spec['count']:raise ValueError('Invalid grant')
    allowed=own if spec['mode']=='owned' or not sharing()['borrow'] else sum(CFG['owners'].values(),[])
    if not set(ids)<=set(allowed):raise ValueError('GPU outside local policy')
    try:
        cards=observe(CFG)
        idle=all(not cards[i]['busy'] for i in ids)
    except (OSError,ValueError,KeyError,subprocess.SubprocessError):
        cards, idle={},False
    if j.get('confirmed'):
        if not idle:raise ValueError('Busy after worker recovery')
    elif not rpc('confirm',id=j['id'],idle=idle):
        return
    devices=[cards[i]['uuid'] for i in ids]
    write(d/'grant',dict(devices=devices,ids=ids))
    with (d/'log').open('ab') as log:
        subprocess.Popen([PYTHON,'-m','gpuq','_run',j['id']],cwd=BASE,stdin=subprocess.DEVNULL,
                         stdout=log,stderr=log,start_new_session=True)


def supervise(key):
    d=local(key)
    spec,grant=read(d/'spec'),read(d/'grant')
    mutex=lock(key+'/supervisor.lock')
    if (d/'done').exists() or (d/'started').exists():return

    env=dict(os.environ,CUDA_VISIBLE_DEVICES=','.join(grant['devices']),
             GPUQ_GPU_IDS=','.join(map(str,grant['ids'])),GPUQ_NGPUS=str(len(grant['ids'])),
             GPUQ_JOB_ID=key,PYTHONUNBUFFERED='1')
    env.pop('PYTHONPATH',None)
    env.pop('GPUQ_TOKEN',None)
    print('GPUQ physical GPUs',grant['ids'],flush=True)
    try:
        started=time.time()
        begin=time.monotonic()
        p=subprocess.Popen(spec['argv'],cwd=spec['cwd'],env=env,start_new_session=True)
    except Exception as e:
        print('Launch failed:',e,flush=True)
        write(d/'done',dict(code=127,stopped=False))
        return
    write(d/'started',dict(pid=os.getpid(),started_at=started))
    stopped=False
    while p.poll() is None:
        if (d/'manual_cancel').exists():
            stopped=True
            print('GPUQ sending SIGTERM to job group',flush=True)
            try:os.killpg(p.pid,signal.SIGTERM)
            except ProcessLookupError:pass
            until=time.monotonic()+CFG['terminate_seconds']
            while time.monotonic()<until:
                p.poll()
                try:os.killpg(p.pid,0)
                except ProcessLookupError:break
                time.sleep(0.25)
            try:os.killpg(p.pid,signal.SIGKILL)
            except ProcessLookupError:pass
            break
        try:p.wait(timeout=0.5)
        except subprocess.TimeoutExpired:pass
    write(d/'done',dict(code=p.wait(),stopped=stopped,started_at=started,finished_at=time.time(),
                        actual_seconds=round(time.monotonic()-begin,3)))


def tick():
    ready=[p.parent.name for p in HOME.glob('*/spec') if not (p.parent/'grant').exists()
           and not (p.parent/'done').exists()]
    jobs=rpc('poll',protocol=2,ready=ready,**sharing())
    for j in jobs:
        d=local(j['id'])
        if not (d/'spec').is_file():continue
        if j.get('cancel_requested'):
            write(d/'manual_cancel',True)
            if not (d/'grant').exists():write(d/'done',dict(code=125,stopped=True))
        if (d/'started').exists() and 'started_at' not in j:
            rpc('started',id=j['id'],started_at=read(d/'started')['started_at'])
        if not (d/'grant').exists() and not (d/'done').exists():
            try:launch(j)
            except Exception as e:
                with (d/'log').open('a') as f:print('GPUQ:',e,file=f)
                write(d/'done',dict(code=125,stopped=False))
        if (d/'done').exists():rpc('finish',id=j['id'],**read(d/'done'))


def logs(key):
    f=local(key)/'log'
    if not f.exists():return ''
    with f.open('rb') as stream:
        stream.seek(max(0,f.stat().st_size-65536))
        return stream.read().decode(errors='replace')
