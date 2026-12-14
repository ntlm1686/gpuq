"""Single writer scheduler. Times are UTC Unix seconds; intervals are half-open."""
import csv
import json
import sqlite3
import subprocess
import time
import uuid


def observe(cfg):
    def query(kind, fields):
        raw = subprocess.check_output(
            ['nvidia-smi', '--query-' + kind + '=' + fields, '--format=csv,noheader,nounits'],
            text=True, timeout=5)
        return list(csv.reader(raw.splitlines(), skipinitialspace=True))

    rows = query('gpu', 'index,uuid,name,memory.used,memory.total,utilization.gpu,temperature.gpu')
    busy = {u for u, pid in query('compute-apps', 'gpu_uuid,pid')}
    cards = {}
    for i, u, name, used, total, util, temp in rows:
        cards[int(i)] = dict(id=int(i), uuid=u, name=name, used=int(used), total=int(total),
                             util=int(util), temp=int(temp),
                             busy=u in busy or int(used) > cfg['idle_memory_mib'] or int(util)>0)
    return cards


def integer(n, low, high):
    if type(n) != int or not low <= n <= high:
        raise ValueError(f'Expected integer in {low}…{high}')
    return n


def name_of(x):
    if not isinstance(x, str) or not 1 <= len(x.strip()) <= 90 or not x.isprintable():
        raise ValueError('Provide a short, printable job name')
    return x.strip()


def duration(s):
    for unit, scale in [('h', 60), ('m', 1)]:
        if s.endswith(unit):
            return int(s[:-1])*scale
    return int(s)


class Queue:
    def __init__(self, cfg, path):
        self.cfg = cfg
        self.own = cfg['owners']
        self.owner = {i:u for u, ids in self.own.items() for i in ids}
        if (len(self.owner) != sum(map(len,self.own.values())) or
                any(type(i)!=int or i<0 for i in self.owner) or not all(self.own.values())):
            raise ValueError('Invalid or overlapping GPU ownership')
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.execute('pragma journal_mode=wal')
        self.db.execute('pragma synchronous=FULL')
        self.db.execute('create table if not exists records (id text primary key, payload text)')
        self.items = {i:json.loads(s) for i,s in self.db.execute('select * from records order by rowid')}
        self.idle = {}
        self.missing = set()
        self.requests = {}
        self.db.execute("""create table if not exists messages (
            id integer primary key, sender text, recipient text, sent real, body text, job text)""")
        self.db.row_factory = sqlite3.Row
        self.cards = {}
        self.error = 'Waiting for telemetry'
        self.workers = {}
        self.updated = 0

    def save(self, j):
        self.db.execute('insert into records values (?,?) on conflict(id) do update set payload=excluded.payload',
                        (j['id'],json.dumps(j)))
        self.items[j['id']] = j

    def online(self, u, now):
        return now-self.workers.get(u,{}).get('seen',-1e12) <= max(15, self.cfg['poll_seconds']*4)

    def fresh(self, now):
        return not self.error and now-self.updated <= max(15,self.cfg['poll_seconds']*4)

    def active(self):
        return [j for j in self.items.values() if j['state']=='running']

    def add(self, u, a, now):
        count = integer(a['count'],1,len(self.owner))
        minimum=integer(a.get('minimum',count),1,count)
        mode = a['mode']
        if mode not in ('owned','borrow','spare'):
            raise ValueError('Unknown mode')
        if mode=='owned' and count>len(self.own[u]):
            raise ValueError('Owned jobs must fit on your own GPUs')
        minutes = a['minutes']
        if type(minutes)!=int or minutes<1:raise ValueError('Estimate positive minutes')
        key = str(uuid.UUID(a['id']))
        if key in self.items:
            raise ValueError('Duplicate ID')
        j = dict(id=key, user=u, name=name_of(a['name']), created=now, count=count, minimum=minimum,
                 minutes=minutes, estimated_seconds=minutes*60, mode=mode, state='queued', cards=[], borrowed=[], reason='Queued')
        after=a.get('after')
        if after:
            prior=self.items.get(after)
            if not prior or prior['user']!=u or 'mode' not in prior:
                raise ValueError('Choose one of your own preceding jobs')
            j.update(after=after,state='waiting',reason='Waiting for predecessor')
        self.save(j)
        self.advance(now)
        return j

    def advance(self,now):
        # Parents always precede children in insertion order, including after a restart.
        for j in self.items.values():
            if j['state']!='waiting':continue
            prev=self.items[j['after']]
            if prev['state']=='done':
                j.update(state='queued',eligible=now,reason='Queued')
            elif prev['state'] in ('failed','cancelled','stopped','skipped'):
                j.update(state='skipped',ended=now,reason='Predecessor did not succeed')
            else:
                continue
            self.save(j)

    def reserve(self,u,a,now):
        start=integer(a['start'],int(now)-60,int(now)+86400*90)
        end=start+integer(a['minutes'],1,60*24*30)*60
        ids=sorted(set(a['cards']))
        if not ids or not set(ids)<=set(self.own[u]):
            raise ValueError('Reserve only your own cards')
        # Reservations guarantee a lending blackout. Own work is still allowed.
        j=dict(user=u,id=str(uuid.uuid4()),state='reserved',created=now,
               start=start,end=end,cards=ids,name='Reservation')
        self.save(j)
        self.reclaim(now)
        return j

    def sample(self,now):
        if not self.fresh(now):
            self.idle.clear()
            return
        allocated={i for j in self.active() if j.get('confirmed') for i in j['cards']}
        for u,ids in self.own.items():
            if any(i in allocated or self.cards[i]['busy'] for i in ids):
                self.idle.pop(u,None)
            else:
                self.idle.setdefault(u,now)

    def policy(self,u,now):
        w=self.workers.get(u,{})
        idle=w.get('idle_minutes',self.cfg['idle_minutes'])
        long=w.get('long_minutes',self.cfg['long_minutes'])
        elapsed=max(0,now-self.idle.get(u,now))
        mode=w.get('lend','auto')
        online=self.online(u,now)
        ready=mode is True or (mode=='auto' and u in self.idle and elapsed>=idle*60)
        return dict(**{**w,'lend':mode,'idle_minutes':idle,'long_minutes':long},
                    online=online,idle_seconds=int(elapsed),can_lend=online and self.fresh(now) and ready)

    def needs_approval(self,j,v,now):
        return (j['mode']!='owned' and j['user']!=v and
                j['minutes']>self.policy(v,now)['long_minutes'] and v not in j.get('approved',[]))

    def allows(self,j,v,now):
        return self.policy(v,now)['can_lend'] and not self.needs_approval(j,v,now)

    def messages(self,u,after=None):
        sql='select * from messages where (sender=? or recipient=?)'
        if after is None:
            rows=self.db.execute(sql+' order by id desc limit 50',(u,u))
            return list(reversed([dict(r) for r in rows]))
        return [dict(r) for r in self.db.execute(sql+' and id>? order by id limit 100',(u,u,int(after)))]

    def recall(self,j,now,reason):
        if j['borrowed'] and 'return_requested' not in j:
            j.update(return_requested=now,reason=reason)
            self.save(j)

    def eligible(self,j,now):
        return j['state']=='queued' and j['id'] not in self.missing and self.online(j['user'],now)

    def release_pending(self,j,now):
        # Only unconfirmed grants can expire. No command can start without confirmation.
        if j.get('confirmed'):raise ValueError('Cannot expire a confirmed launch')
        if j.get('cancel_requested'):
            j.update(state='cancelled',ended=now)
        else:
            for k in ('start','end','return_requested','attempt','expires','phase'):
                j.pop(k,None)
            j.update(state='queued',cards=[],borrowed=[],reason='Rechecking GPUs')
        self.save(j)

    def expire(self,now):
        for j in self.active():
            if not j.get('confirmed') and now>=j.get('expires',j['start']+60):
                self.release_pending(j,now)

    def reservation(self,ids,now,finish):
        return any(r['state']=='reserved' and r['end']>now and r['start']<finish
                   and set(ids).intersection(r['cards']) for r in self.items.values())

    def reclaim(self,now):
        active=self.active()
        for j in active:
            for i in j['borrowed']:
                owner=self.owner[i]
                if self.online(owner,now) and not self.workers[owner]['lend']:
                    self.recall(j,now,'Owner disabled lending')
                for r in self.items.values():
                    if (r['state']=='reserved' and i in r['cards'] and r['end']>now
                            and r['start']<max(j['end'],now+1)):
                        self.recall(j,now,'Owner reservation')
        for u,ids in self.own.items():
            if not self.online(u,now):
                continue
            waiting=[j for j in self.items.values() if self.eligible(j,now)
                     and j['user']==u and j['mode']!='spare']
            for j in active:
                if not set(ids).intersection(j['borrowed']):continue
                # Requests requiring loans compete at job boundaries, without mutual veto.
                if any(x['minimum']<=len(ids) or (j.get('confirmed') and self.workers[u]['borrow'])
                       for x in waiting):
                    self.recall(j,now,'Owner demand')

    def availability(self,v,now,offers):
        ids=set(self.own[v])
        w=self.policy(v,now)
        if not self.fresh(now):reason='unknown'
        elif not w['online']:reason='offline'
        elif not w['lend']:reason='blocked'
        elif any(ids.intersection(j['cards']) for j in self.active()) or any(self.cards[i]['busy'] for i in ids):
            reason='busy'
        elif self.reservation(ids,now,now+60):reason='reserved'
        elif any(ids.intersection(group) for group in offers.values()):reason='allocated'
        elif not w['can_lend']:reason='cooldown'
        else:reason='available'
        return {**w,'can_lend':reason=='available','availability':reason,
                'lendable':sorted(ids) if reason=='available' else []}

    def plan(self,now):
        self.requests={v:[] for v in self.own}
        self.expire(now)
        self.advance(now)
        self.sample(now)
        self.reclaim(now)
        if not self.fresh(now):return {}
        held={i for j in self.active() for i in j['cards']}
        free={i for i in self.owner if i not in held and not self.cards[i]['busy']}
        until={i:float('inf') for i in free}
        lend_until=until.copy()
        for r in self.items.values():
            if r['state']=='reserved' and r['end']>now:
                for i in free.intersection(r['cards']):
                    lend_until[i]=min(lend_until[i],r['start'])
        offers={}
        queue=[j for j in self.items.values() if j['state']=='queued']
        # Owner-sized requests first. Extra cards never displace protected work.
        previous=max((x for x in self.items.values() if x.get('borrowed') and 'ended' in x),
                     key=lambda x:x['ended'],default={})
        def priority(j):
            needs_loan=j['minimum']>len(self.own[j['user']])
            tier=2 if j['mode']=='spare' else int(needs_loan)
            # Alternate competing multi-card borrowers at job boundaries.
            return (tier, needs_loan and previous.get('user')==j['user'], j.get('eligible',j['created']))
        for j in sorted(queue,key=priority):
            u=j['user']
            if not self.eligible(j,now):
                j['reason']='Worker offline' if not self.online(u,now) else 'Launch spec missing'
                continue
            finish=now+60*j['minutes']
            own=sorted(i for i in free if self.owner[i]==u and finish<=until[i])
            chosen=own[:j['count']]
            pending=[]
            borrowing=j['mode']!='owned' and self.workers[u]['borrow']
            if borrowing and len(chosen)<j['count']:
                for v,group in self.own.items():
                    if v==u or len(group)>j['count']:continue
                    # A loan always covers the whole owner group, even in immediate mode.
                    if not all(i in free and finish<=min(until[i],lend_until[i]) for i in group):continue
                    if any(x['user']==v and self.eligible(x,now) and x['mode']!='spare'
                           and x['minimum']<=len(group) for x in queue):continue
                    if not self.policy(v,now)['can_lend']:continue
                    proposal=own[:j['count']-len(group)]+list(group)
                    if len(proposal)<j['minimum'] or len(proposal)<=len(chosen):continue
                    if self.needs_approval(j,v,now):
                        pending.append(v)
                    else:
                        chosen=proposal
                        break
            if len(chosen)>=j['minimum']:
                offers[j['id']]=chosen
                free.difference_update(chosen)
                j['reason']='Ready'
            else:
                if pending:
                    for v in pending:self.requests[v].append(j)
                    j['reason']='Awaiting owner approval'
                elif j['minimum']>len(self.own[u]) and not borrowing:
                    j['reason']='Borrowing disabled'
                else:
                    j['reason']='Waiting for lending or capacity' if borrowing and j['count']>1 else 'Waiting for own GPUs'
                if j['minimum']<=len(self.own[u]) and j['mode']!='spare':
                    # Allow short backfill only if a predicted finish bounds the wait.
                    ends=[a['end'] for a in self.active()
                          if set(a['cards'])&set(self.own[u])]
                    for i in own:until[i]=min(until[i], min(ends,default=now))
        return offers

    def handle(self,u,a,now=None):
        now=time.time() if now is None else now
        if u not in self.own:raise ValueError('Unknown account')
        op=a['op']
        if op=='submit':return self.add(u,a,now)
        if op=='reserve':return self.reserve(u,a,now)
        if op=='messages':return self.messages(u,a.get('after'))
        if op=='send':
            v=a['recipient']
            body=a['body'].strip()
            if v==u or v not in self.own:raise ValueError('Choose another member')
            if not body.isprintable() or not 1<=len(body)<=1000:raise ValueError('Use 1–1000 printable characters')
            if a.get('job') and a['job'] not in self.items:raise ValueError('Unknown job')
            cur=self.db.execute('insert into messages(sender,recipient,sent,body,job) values(?,?,?,?,?)',
                                (u,v,now,body,a.get('job')))
            return dict(id=cur.lastrowid,sent=now)
        if op=='poll':
            if a.get('protocol')!=3:raise ValueError('Upgrade GPUQ worker for paired lending')
            self.expire(now)
            ready=set(a['ready'])
            for job in self.items.values():
                if job['user']==u and job['state'] in ('queued','waiting'):
                    if job['id'] in ready:self.missing.discard(job['id'])
                    else:self.missing.add(job['id'])
            lend=a.get('lend','auto')
            if type(lend)!=bool and lend!='auto':raise ValueError('Invalid lending mode')
            self.workers[u]=dict(seen=now,lend=lend,borrow=a.get('borrow') is True,
                **{k:integer(a.get(k,self.cfg[k]),0,10**9) for k in ('idle_minutes','long_minutes')})
            offers=self.plan(now)
            # Only claim IDs whose local launch specification is still present.
            for key,ids in offers.items():
                j=self.items[key]
                if j['user']!=u or key not in a['ready']:continue
                j.update(cards=ids,borrowed=[i for i in ids if self.owner[i]!=u],
                         start=now,end=now+60*j['minutes'],state='running',reason='Pending launch',
                         phase='pending',attempt=uuid.uuid4().hex,expires=now+self.cfg.get('grant_seconds',60))
                self.save(j)
            return [j for j in self.active() if j['user']==u]
        if op=='status':
            offers=self.plan(now)
            return dict(user=u,now=now,cards=list(self.cards.values()),owners=self.own,
                        workers={v:self.availability(v,now,offers) for v in self.own},
                        messages=self.messages(u),
                        requests=self.requests[u],
                        jobs=list(self.items.values()),error='' if self.fresh(now) else self.error or 'Telemetry stale')
        j=self.items[a['id']]
        if op=='approve':
            self.plan(now)
            if j not in self.requests[u]:raise ValueError('No pending request')
            j.setdefault('approved',[]).append(u)
            self.save(j)
            return j
        if op=='recall' and j['state']=='running' and set(j['borrowed'])&set(self.own[u]):
            self.recall(j,now,'Owner request')
            return j
        if j['user']!=u:raise ValueError('Not your job')
        if op in ('confirm','started','finish','uncertain','retry'):
            if j['state']!='running' or not j.get('attempt') or a.get('attempt')!=j['attempt']:
                raise ValueError('Stale launch attempt')
        if op=='retry':
            # Supervisor lock held and no durable launch intent exists.
            if j.get('phase')!='launching':raise ValueError('Unsafe retry')
            j.pop('confirmed',None)
            self.release_pending(j,now)
            return False
        if op=='uncertain':
            if not j.get('confirmed'):raise ValueError('Unconfirmed launch')
            j.update(phase='uncertain',reason='Check supervisor')
            self.save(j)
            return j
        if op=='confirm':
            if j.get('confirmed'):raise ValueError('Already confirmed')
            self.reclaim(now)
            finish=now+60*j['minutes']
            loan_ok=not j['borrowed'] or (self.workers.get(u,{}).get('borrow')
                    and all(self.allows(j,self.owner[i],now) for i in j['borrowed'])
                    and not self.reservation(j['borrowed'],now,finish))
            if (now>=j['expires'] or not self.online(u,now) or j.get('cancel_requested')
                or 'return_requested' in j or not loan_ok or not self.fresh(now)
                or a.get('idle') is not True or any(self.cards[i]['busy'] for i in j['cards'])):
                self.release_pending(j,now)
                self.advance(now)
                return False
            j.update(confirmed=True,start=now,end=finish,phase='launching',reason='Launching')
            self.sample(now)
            self.save(j)
            return True
        if op=='cancel':
            if j['state']=='running':
                if a.get('confirm_running') is not True:raise ValueError('Running job requires explicit human confirmation')
                j.update(cancel_requested=True,reason='Cancelled')
            elif j['state'] in ('queued','waiting','reserved'):j.update(state='cancelled',ended=now)
            else:raise ValueError('Already finished')
        elif op=='started' and j['state']=='running':
            if not j.get('confirmed'):raise ValueError('Unconfirmed launch')
            j.update(started_at=a['started_at'],phase='running',end=a['started_at']+60*j['minutes'])
            if j['reason']=='Launching':j['reason']='Running'
        elif op=='finish' and j['state']=='running':
            code=int(a['code'])
            state='done' if code==0 else 'failed'
            if a.get('stopped'):state='cancelled' if j['reason']=='Cancelled' else 'stopped'
            if j['reason'] in ('Running','Launching','Pending launch','Check supervisor'):j['reason']='' if code==0 else f'Exit {code}'
            j.update(state=state,ended=now,code=code,phase='finished')
            for k in ('started_at','finished_at','actual_seconds'):
                if k in a:j[k]=a[k]
        else:raise ValueError('Invalid request')
        self.save(j)
        self.advance(now)
        return j
