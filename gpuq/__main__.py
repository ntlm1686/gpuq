import argparse
from datetime import datetime
import hmac
import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from . import runtime as rt
from .core import duration


class UI(BaseHTTPRequestHandler):
    def log_message(self,*args):pass

    def send(self,status,data,kind='application/json'):
        body=data if isinstance(data,bytes) else json.dumps(data).encode()
        self.send_response(status)
        self.send_header('Content-Type',kind+'; charset=utf-8')
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('X-Frame-Options','DENY')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Content-Security-Policy',"default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
        self.send_header('Content-Length',str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        static={'/noto-sc.woff2':('noto-sc.woff2','font/woff2'),'/':('index.html','text/html'),'/app.js':('app.js','text/javascript')}
        if self.path not in static:return self.send(404,{})
        filename,kind=static[self.path]
        self.send(200,(rt.BASE/'gpuq'/filename).read_bytes(),kind)

    def authorized(self):
        return hmac.compare_digest('Bearer '+self.server.secret,self.headers.get('Authorization',''))

    def do_POST(self):
        try:
            if self.path!='/api':return self.send(404,{})
            if not self.authorized():
                return self.send(403,dict(error='Use the private link from gpuq url'))
            n=int(self.headers['Content-Length'])
            if not 0<n<=65536:raise ValueError('Invalid request size')
            a=json.loads(self.rfile.read(n))
            op=a.pop('op')
            if op=='submit':
                cmd=a.pop('command')
                if not cmd.strip():raise ValueError('Empty command')
                result=rt.submit(['/bin/bash','-lc',cmd],**a)
            elif op=='logs':result=rt.logs(a['id'])
            elif op=='sharing':result=rt.sharing(**a)
            elif op=='status':
                result=rt.rpc('status',**a)
                result['settings']=rt.worker_settings()
            elif op in ('cancel','reserve','recall','approve'):result=rt.rpc(op,**a)
            else:raise ValueError('Unsupported operation')
            self.send(200,dict(data=result))
        except Exception as e:self.send(400,dict(error=str(e)))


def worker():
    guard=rt.lock('worker.lock')
    server=ThreadingHTTPServer(('127.0.0.1',rt.CFG['ports'][rt.USER]),UI)
    server.secret=rt.token()
    threading.Thread(target=server.serve_forever,daemon=True).start()
    print('Worker running, use ./gpuqctl url for private link',flush=True)
    while True:
        try:rt.tick()
        except Exception as e:print(time.ctime(),e,flush=True)
        time.sleep(rt.CFG['poll_seconds'])


def main():
    p=argparse.ArgumentParser(prog='gpuq')
    sub=p.add_subparsers(dest='cmd')
    sub.add_parser('check',help='Show local GPU ownership, activity, queue and recalls (default)')
    sub.add_parser('inbox',help='Show current loans, pending returns and reservations')
    sub.add_parser('job',help='Inspect a job by full ID').add_argument('id')
    wait=sub.add_parser('wait',help='Wait for completion, exit 124 on timeout')
    wait.add_argument('id')
    wait.add_argument('--timeout',type=int,default=300,help='Seconds to wait, default 300')
    for name in ('server','worker','host','login','url','status','queue','history'):sub.add_parser(name)
    for name in ('logs','cancel','recall','approve','reconcile'):
        sub.add_parser(name).add_argument('id')
    s=sub.add_parser('_run')
    s.add_argument('id')
    s.add_argument('attempt')
    s=sub.add_parser('share')
    s.add_argument('--lend',choices=['auto','on','off'])
    s.add_argument('--borrow',choices=['on','off'])
    s.add_argument('--idle',dest='idle_minutes',type=duration,help='Continuous pair idle time before auto lending')
    s.add_argument('--long',dest='long_minutes',type=duration,help='Loans exceeding this estimate require approval')
    s=sub.add_parser('send')
    s.add_argument('recipient')
    s.add_argument('body')
    s.add_argument('--job')
    s=sub.add_parser('messages')
    s.add_argument('--after',type=int)
    s.add_argument('--wait',type=int,default=0)
    s=sub.add_parser('reserve')
    s.add_argument('--start',required=True,help='ISO time, e.g. 2026-12-20T14:00-05:00')
    s.add_argument('--time',type=duration,required=True)
    s.add_argument('--gpus',required=True,help='Physical indices e.g. 2,3')
    s=sub.add_parser('submit')
    s.add_argument('--name',required=True)
    s.add_argument('--estimate','--time',dest='time',type=duration,required=True,help='Expected runtime, e.g. 45m or 8h')
    s.add_argument('--gpus',type=int,default=1)
    s.add_argument('--min-gpus',type=int,help='Optional minimum for elastic starts')
    s.add_argument('--mode',choices=['owned','borrow','spare'],default='owned')
    s.add_argument('--after',help='Queue only after this job succeeds; no GPU held between jobs')
    s.add_argument('--cwd',default=os.getcwd())
    s.add_argument('argv',nargs=argparse.REMAINDER)
    a=p.parse_args()
    rt.private()
    if a.cmd in (None,'check','inbox','job','wait'):
        from . import client
        code=0
        if a.cmd=='wait':result,code=client.wait(a.id,a.timeout)
        elif a.cmd=='job':result=client.job(a.id)
        elif a.cmd=='inbox':result=client.inbox(rt.rpc('status'))
        else:result=client.check(rt.rpc('status'))
        print(json.dumps(result,indent=2,ensure_ascii=False))
        return code
    if a.cmd in ('host','login'):
        from . import https
        return https.serve(UI) if a.cmd=='host' else https.login()
    if a.cmd=='server':return rt.coordinate()
    if a.cmd=='worker':return worker()
    if a.cmd=='_run':return rt.supervise(a.id,a.attempt)
    if a.cmd=='url':return print(f"http://127.0.0.1:{rt.CFG['ports'][rt.USER]}/#{rt.token()}")
    if a.cmd=='share':
        result=rt.sharing(**{k:(v=='on' if v in ('on','off') else v)
                             for k,v in vars(a).items() if k!='cmd' and v is not None})
    elif a.cmd=='send':result=rt.rpc('send',recipient=a.recipient,body=a.body,job=a.job)
    elif a.cmd=='messages':
        end=time.monotonic()+a.wait
        while True:
            result=rt.rpc('messages',after=a.after)
            if result or time.monotonic()>=end:break
            time.sleep(min(2,max(0,end-time.monotonic())))
    elif a.cmd=='reconcile':result=rt.reconcile(a.id)
    elif a.cmd=='cancel':
        running=rt.rpc('detail',id=a.id)['state']=='running'
        if running and (not sys.stdin.isatty() or input('Stop running job? Type full job ID to confirm: ')!=a.id):
            raise ValueError('Running job requires manual confirmation')
        result=rt.rpc('cancel',id=a.id,confirm_running=running)
    elif a.cmd=='submit':
        result=rt.submit(a.argv[1:] if a.argv[:1]==['--'] else a.argv,
                         a.cwd,a.name,a.gpus,a.time,a.mode,a.min_gpus,a.after)
    elif a.cmd=='reserve':
        result=rt.rpc('reserve',start=int(datetime.fromisoformat(a.start).timestamp()),
                      minutes=a.time,cards=list(map(int,a.gpus.split(','))))
    elif a.cmd=='status':result=rt.rpc('status')
    elif a.cmd in ('queue','history'):
        result=[]
        page=0
        while True:
            status=rt.rpc('status',page=page)
            batch=[j for j in status['jobs'] if ('ended' in j or (j['state']=='reserved' and j['end']<=status['now']))==(a.cmd=='history')]
            result[:0]=batch
            page+=1
            if a.cmd=='queue' or page*100>=status['history_count']:break
    elif a.cmd=='logs':return print(rt.logs(a.id))
    else:result=rt.rpc(a.cmd,id=a.id)
    print(json.dumps(result,indent=2,ensure_ascii=False))


if __name__=='__main__':
    try:sys.exit(main())
    except (ValueError,OSError,KeyError) as e:sys.exit('gpuq: '+str(e))
