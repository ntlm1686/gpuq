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
        minutes = integer(a['minutes'],1,60*24*90)
        if mode!='owned' and minutes>self.cfg['borrow_limit_minutes']:
            raise ValueError('Shorten the time limit for borrowing')
        key = str(uuid.UUID(a['id']))
        if key in self.items:
            raise ValueError('Duplicate ID')
        j = dict(id=key, user=u, name=name_of(a['name']), created=now, count=count, minimum=minimum,
                 minutes=minutes, mode=mode, state='queued', cards=[], borrowed=[], reason='Queued')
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

    def recall(self,j,now,reason,by=None):
        if not j['borrowed']:
            return
        delay=0 if j['mode']=='spare' else self.cfg['grace_seconds']
        deadline=now+delay
        if by is not None:
            deadline=min(deadline, max(now,by-self.cfg['terminate_seconds']))
        if deadline < j.get('stop',float('inf')):
            j.update(stop=deadline,reason=reason)
            self.save(j)

    def reclaim(self,now):
        active=self.active()
        for j in active:
            if now>=j['end'] and 'stop' not in j:
                j.update(stop=j['end'],reason='Time limit')
                self.save(j)
            for i in j['borrowed']:
                owner=self.owner[i]
                if self.online(owner,now) and not self.workers[owner]['lend']:
                    self.recall(j,now,'Owner disabled lending')
                for r in self.items.values():
                    if r['state']=='reserved' and i in r['cards'] and r['end']>now and (
                            r['start']<=now+self.cfg['grace_seconds']+self.cfg['terminate_seconds']):
                        self.recall(j,now,'Owner reservation',r['start'])
        for u,ids in self.own.items():
            if not self.online(u,now):
                continue
            # Count actual demand. Do not recall both cards for a single-card request.
            waiting=[j for j in self.items.values() if j['state']=='queued' and j['user']==u
                     and j['mode']!='spare' and j['minimum']<=len(ids)]
            need=min(len(ids),sum(j['minimum'] for j in waiting))
            occupied={i:j for j in active for i in j['cards']}
            free=sum(i not in occupied and i in self.cards and not self.cards[i]['busy'] for i in ids)
            borrowers=[j for j in active if set(ids)&set(j['borrowed'])]
            for j in sorted(borrowers,key=lambda x:('stop' not in x,x['mode']!='spare',x['end'])):
                if free>=need:break
                self.recall(j,now,'Owner demand')
                free+=len(set(ids)&set(j['borrowed']))

    def plan(self,now):
        self.advance(now)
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
            if not self.online(u,now):
                j['reason']='Worker offline'
                continue
            finish=now+60*j['minutes']+self.cfg['terminate_seconds']
            own=sorted(i for i in free if self.owner[i]==u and finish<=until[i])
            other=[]
            if j['mode']!='owned' and self.workers[u]['borrow']:
                other=sorted(i for i in free if self.owner[i]!=u and finish<=min(until[i],lend_until[i])
                             and self.online(self.owner[i],now) and self.workers[self.owner[i]]['lend'])
            chosen=(own+other)[:j['count']]
            # A flexible grant cannot take idle cards already requested by their owner.
            if other:
                for v in self.own:
                    if v==u or not self.online(v,now):continue
                    demand=sum(x['minimum'] for x in queue if x['user']==v and x['mode']!='spare'
                               and x['id'] not in offers and x['minimum']<=len(self.own[v]))
                    protected=[i for i in other if self.owner[i]==v][:demand]
                    other=[i for i in other if i not in protected]
                chosen=(own+other)[:j['count']]
            if len(chosen)>=j['minimum']:
                offers[j['id']]=chosen
                free.difference_update(chosen)
                j['reason']='Ready'
            else:
                j['reason']='Waiting for lending or capacity' if j['mode']!='owned' else 'Waiting for own GPUs'
                if j['minimum']<=len(self.own[u]) and j['mode']!='spare':
                    # Allow short backfill only if a known lease end bounds the wait.
                    ends=[min(a['end'],a.get('stop',float('inf'))) for a in self.active()
                          if set(a['cards'])&set(self.own[u])]
                    for i in own:until[i]=min(until[i], min(ends,default=now))
        return offers

    def handle(self,u,a,now=None):
        now=time.time() if now is None else now
        if u not in self.own:raise ValueError('Unknown account')
        op=a['op']
        if op=='submit':return self.add(u,a,now)
        if op=='reserve':return self.reserve(u,a,now)
        if op=='poll':
            self.workers[u]=dict(seen=now,lend=a.get('lend') is True,borrow=a.get('borrow') is True)
            offers=self.plan(now)
            # Only claim IDs whose local launch specification is still present.
            for key,ids in offers.items():
                j=self.items[key]
                if j['user']!=u or key not in a['ready']:continue
                j.update(cards=ids,borrowed=[i for i in ids if self.owner[i]!=u],
                         start=now,end=now+60*j['minutes'],state='running',reason='Running')
                self.save(j)
            return [j for j in self.active() if j['user']==u]
        if op=='status':
            self.plan(now)
            return dict(user=u,now=now,cards=list(self.cards.values()),owners=self.own,
                        workers={v:{**self.workers.get(v,{}),'online':self.online(v,now)} for v in self.own},
                        jobs=list(self.items.values()),error='' if self.fresh(now) else self.error or 'Telemetry stale',
                        grace=self.cfg['grace_seconds'],limit=self.cfg['borrow_limit_minutes'])
        j=self.items[a['id']]
        if op=='recall' and j['state']=='running' and set(j['borrowed'])&set(self.own[u]):
            self.recall(j,now,'Owner request')
            return j
        if j['user']!=u:raise ValueError('Not your job')
        if op=='confirm' and j['state']=='running':
            # The worker rechecks actual devices before any command starts.
            if j.get('confirmed'):raise ValueError('Already confirmed')
            self.reclaim(now)
            loan_ok=all(self.online(self.owner[i],now) and self.workers[self.owner[i]]['lend']
                        for i in j['borrowed'])
            if j['reason']=='Cancelled':
                j.update(state='cancelled',ended=now)
            elif ('stop' in j or now>=j['end'] or not loan_ok or not self.fresh(now)
                  or a.get('idle') is not True or any(self.cards[i]['busy'] for i in j['cards'])):
                for k in ('start','end','stop'):j.pop(k,None)
                j.update(state='queued',cards=[],borrowed=[],reason='Rechecking GPUs')
            else:
                j['confirmed']=True
            self.save(j)
            self.advance(now)
            return j['state']=='running'
        if op=='cancel':
            if j['state']=='running':j.update(stop=now,reason='Cancelled')
            elif j['state'] in ('queued','waiting','reserved'):j.update(state='cancelled',ended=now)
            else:raise ValueError('Already finished')
        elif op=='finish' and j['state']=='running':
            code=int(a['code'])
            state='done' if code==0 else 'failed'
            if a.get('stopped'):state='cancelled' if j['reason']=='Cancelled' else 'stopped'
            if j['reason']=='Running':j['reason']='' if code==0 else f'Exit {code}'
            j.update(state=state,ended=now,code=code)
        else:raise ValueError('Invalid request')
        self.save(j)
        self.advance(now)
        return j
