"""Optional direct HTTPS entry point. No access to the local Worker's bearer token."""
import hashlib
import hmac
from http.server import ThreadingHTTPServer
import json
import io
import secrets
import socket
import ssl
import subprocess
import threading
import time
from . import runtime as rt

HOST = rt.CFG.get('https_host', '')
PORT = rt.CFG['ports'][rt.USER] + 10
ADDRESS = f'https://{HOST}:{PORT}'
CERT = rt.HOME / 'https.pem'
KEY = rt.HOME / 'https.key'
TICKET = rt.HOME / 'login.json'


def certificate():
    if not CERT.exists() and not KEY.exists():
        subprocess.run(['openssl','req','-x509','-newkey','ec','-pkeyopt','ec_paramgen_curve:prime256v1',
                        '-nodes','-days','180','-subj',f'/CN={HOST}',
                        '-addext',f'subjectAltName=DNS:{HOST}',
                        '-addext','basicConstraints=critical,CA:FALSE',
                        '-keyout',str(KEY),'-out',str(CERT)],check=True)
    der = ssl.PEM_cert_to_DER_cert(CERT.read_text())
    return hashlib.sha256(der).hexdigest().upper()


def login():
    if not CERT.exists():
        raise ValueError('Start gpuqctl host first')
    code = secrets.token_urlsafe(24)
    rt.write(TICKET,dict(until=time.time()+300, digest=hashlib.sha256(code.encode()).hexdigest()))
    print(ADDRESS)
    print('Certificate SHA-256:',certificate())
    print('One-time code (5 min):',code)


class Sessions:
    def __init__(self):
        self.guard = threading.Lock()
        self.sessions = {}

    def exchange(self, code):
        if not isinstance(code,str) or not 20<=len(code)<=100:
            return None
        with self.guard:
            if not TICKET.is_file():return None
            ticket = rt.read(TICKET)
            if ticket['until']<time.time() or not hmac.compare_digest(
                    ticket['digest'],hashlib.sha256(code.encode()).hexdigest()):
                return None
            TICKET.unlink()
            token = secrets.token_urlsafe(32)
            self.sessions[token] = time.monotonic()+8*3600
            return token

    def valid(self,token,logout=False):
        with self.guard:
            now=time.monotonic()
            self.sessions={k:v for k,v in self.sessions.items() if v>now}
            if token not in self.sessions:return False
            if logout:del self.sessions[token]
            return True


class TLS(ThreadingHTTPServer):
    def __init__(self,addr,handler):
        self.sessions=Sessions()
        self.slots=threading.BoundedSemaphore(24)
        self.ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        self.ctx.minimum_version=ssl.TLSVersion.TLSv1_2
        self.ctx.load_cert_chain(CERT,KEY)
        super().__init__(addr,handler)

    def process_request(self,request,address):
        if not self.slots.acquire(blocking=False):
            request.close()
            return
        super().process_request(request,address)

    def process_request_thread(self,request,address):
        try:
            request.settimeout(8)
            with self.ctx.wrap_socket(request,server_side=True) as sock:
                self.finish_request(sock,address)
        except (OSError,ssl.SSLError):
            pass
        finally:
            request.close()
            self.slots.release()


def serve(base):
    if not HOST or socket.getfqdn()!=HOST:
        raise ValueError('Direct access configured for '+HOST)
    guard=rt.lock('https.lock')
    print(ADDRESS,certificate(),flush=True)

    class Remote(base):
        def do_POST(self):
            try:
                size=int(self.headers.get('Content-Length','0'))
                if not 0<=size<=65536:raise ValueError()
            except ValueError:
                return self.send(400,dict(error='Invalid size'))
            # Consume the body before rejecting a request so a TCP reset cannot hide the reply.
            payload=self.rfile.read(size)
            if self.headers.get('Host')!=f'{HOST}:{PORT}' or self.headers.get('Origin')!=ADDRESS:
                return self.send(403,dict(error='Invalid origin'))
            if self.path=='/login':
                try:
                    size=int(self.headers.get('Content-Length','0'))
                    if not 1<=size<=512:raise ValueError()
                    code=json.loads(payload)['code']
                    key=self.server.sessions.exchange(code)
                except (ValueError,KeyError,TypeError):
                    key=None
                if not key:return self.send(403,dict(error='登录码无效或已过期'))
                return self.send(200,dict(key=key))
            if self.path=='/logout':
                self.server.sessions.valid(self.headers.get('Authorization','').removeprefix('Bearer '),True)
                return self.send(200,{})
            stream=self.rfile
            try:
                self.rfile=io.BytesIO(payload)
                return super().do_POST()
            finally:
                self.rfile=stream

        def authorized(self):
            auth=self.headers.get('Authorization','')
            return auth.startswith('Bearer ') and self.server.sessions.valid(auth[7:])

    with TLS((socket.gethostbyname(HOST),PORT),Remote) as server:
        server.serve_forever()
