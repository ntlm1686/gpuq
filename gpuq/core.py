"""Single writer scheduler. Times are UTC Unix seconds; intervals are half-open."""
import csv
import os
import pwd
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
    # A busy device is never free. Attribute the inactivity clock separately.
    # Keep PIDs and accounts local to this sample, out of public status data.
    users = {}
    for gpu, pid in query('compute-apps', 'gpu_uuid,pid'):
        try:
            uid = os.stat(f'/proc/{int(pid)}').st_uid
            account = pwd.getpwuid(uid).pw_name
        except (OSError, ValueError, KeyError, OverflowError):
            account = None
        users.setdefault(gpu,set()).add(account)
    owners = {i:user for user,ids in cfg['owners'].items() for i in ids}
    cards = {}
    for i, u, name, used, total, util, temp in rows:
        cards[int(i)] = dict(id=int(i), uuid=u, name=name, used=int(used), total=int(total),
                             util=int(util), temp=int(temp),
                             busy=u in users or int(used) > cfg['idle_memory_mib'] or int(util)>0,
                             owner_active=owners.get(int(i)) in users.get(u,set()),
                             unknown_user=None in users.get(u,set()))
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
        # Live records are edited in place. Keep rollback data independent of the disk.
        self.committed={key:json.dumps(j) for key,j in self.items.items() if 'ended' not in j}
        self.storage_error=''
        self.db.execute('create table if not exists storage_probe (id integer primary key, stamp real)')
        self.idle = {}
        self.prelaunch_idle = {}
        self.missing = set()
        self.invalid = set()
        self.requests = {}
        self.db.execute("""create table if not exists messages (
            id integer primary key, sender text, recipient text, sent real, body text, job text)""")
        self.db.row_factory = sqlite3.Row
        self.cards = {}
        self.error = 'Waiting for telemetry'
        self.workers = {}
        self.updated = 0

    def save(self,j):
        key=j['id']
        payload=json.dumps(j)
        try:
            self.db.execute('insert into records values (?,?) on conflict(id) do update set payload=excluded.payload',
                            (key,payload))
        except sqlite3.Error as exc:
            self.storage_error='Queue database write failed: '+str(exc)
            if key in self.committed:
                j.clear()
                j.update(json.loads(self.committed[key]))
                self.items[key]=j
            raise
        if 'ended' in j:self.committed.pop(key,None)
        else:self.committed[key]=payload
        self.items[key]=j

    def probe_storage(self,now):
        if self.storage_error:
            try:self.db.execute('insert or replace into storage_probe values (1,?)',(now,))
            except sqlite3.Error:return
            self.storage_error=''

    def online(self, u, now):
        return now-self.workers.get(u,{}).get('seen',-1e12) <= max(15, self.cfg['poll_seconds']*4)

    def fresh(self, now):
        return not self.storage_error and not self.error and now-self.updated <= max(15,self.cfg['poll_seconds']*4)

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
            self.prelaunch_idle.clear()
            return
        for key,saved in list(self.prelaunch_idle.items()):
            j=self.items[key]
            if j.get('phase')!='launching' or j['state']!='running':
                self.prelaunch_idle.pop(key,None)
                continue
            for u in list(saved):
                if (any(self.cards[i]['busy'] for i in self.own[u]) or
                    any(x['id']!=key and x.get('confirmed') and set(x['cards']).intersection(self.own[u])
                        for x in self.active())):saved.pop(u)
        # Borrowed use consumes capacity but does not restart the lender's idle timer.
        allocated={i:j['user'] for j in self.active() if j.get('confirmed') for i in j['cards']}
        for u,ids in self.own.items():
            # A confirmed loan or a known external borrower can occupy the
            # pair without counting as its owner's use. Utilization may lag
            # a process exit. It still blocks placement until it clears.
            if any(allocated.get(i)==u or
                   self.cards[i].get('owner_active', i not in allocated and self.cards[i]['busy']) or
                   (i not in allocated and self.cards[i].get('unknown_user',False))
                   for i in ids):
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
        if not j['borrowed'] or j.get('return_reason')==reason:return
        if reason:
            j.setdefault('return_requested',now)
            j['return_reason']=reason
        else:
            j.pop('return_requested',None)
            j.pop('return_reason',None)
        if not j.get('cancel_requested') and j.get('phase')!='uncertain':
            j['reason']=reason or {'pending':'Pending launch','launching':'Launching'}.get(j.get('phase'),'Running')
        self.save(j)

    def eligible(self,j,now):
        return j['state']=='queued' and now>=j.get('retry_after',0) and j['id'] not in self.missing and self.online(j['user'],now)

    def release_pending(self,j,now):
        # Only unconfirmed grants can expire. No command can start without confirmation.
        if j.get('confirmed'):raise ValueError('Cannot expire a confirmed launch')
        if j.get('cancel_requested'):
            j.pop('competitors',None)
            j.update(state='cancelled',ended=now,phase='finished')
        else:
            for k in ('start','end','return_requested','return_reason','competitors','attempt','expires','phase'):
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

    def competition(self,queue,free,lend_until,now):
        competitors=set()
        # A flexible job competing for both groups takes a borrowing turn too.
        for j in queue:
            u=j['user']
            if (not self.eligible(j,now) or j['mode']!='borrow' or not self.workers[u]['borrow']
                    or j['count']<=len(self.own[u])):continue
            if any(v!=u and set(group)<=free and self.allows(j,v,now)
                   and all(now+60*j['minutes']<=lend_until[i] for i in group)
                   for v,group in self.own.items()):
                competitors.add(j['id'])
        # A blocked expansion must not demote the owner's own-card fallback.
        while True:
            protected={j['user'] for j in queue if self.eligible(j,now) and j['mode']!='spare'
                       and j['minimum']<=len(self.own[j['user']]) and j['id'] not in competitors}
            removed={key for key in competitors if self.items[key]['minimum']<=len(self.own[self.items[key]['user']])
                     and not any(v!=self.items[key]['user'] and v not in protected for v in self.own)}
            if not removed:break
            competitors.difference_update(removed)
        return competitors

    def remaining_competitors(self,grant,owner,now):
        prior=set(grant.get('competitors',[]))
        if not prior or not self.workers[owner]['borrow']:return set()
        v=grant['user']
        if not self.online(v,now) or not self.workers[v]['lend']:return set()
        # Confirmed jobs reset idle clocks. Do not undo their turn on that basis.
        if grant.get('confirmed'):
            window=self.lending_windows(set(self.own[v]),now)
            until=min(window.values())
            return {k for k in prior if not self.needs_approval(self.items[k],v,now)
                    and now+60*self.items[k]['minutes']<=until}
        if not self.fresh(now):return set()
        held={i for j in self.active() if j['id']!=grant['id'] for i in j['cards']}
        free={i for i in self.owner if i not in held and not self.cards[i]['busy']}
        queue=[j for j in self.items.values() if j['state']=='queued']
        return prior & self.competition(queue,free,self.lending_windows(free,now),now)

    def reclaim(self,now):
        for j in self.active():
            if not j['borrowed'] or j.get('return_reason')=='Owner request':continue
            owner=self.owner[j['borrowed'][0]]
            reason=None
            if not self.online(owner,now) and j.get('return_reason') in ('Owner disabled lending','Owner demand'):
                continue
            if self.reservation(j['borrowed'],now,max(j['end'],now+1)):
                reason='Owner reservation'
            elif self.online(owner,now):
                competitors=self.remaining_competitors(j,owner,now)
                if not self.workers[owner]['lend']:reason='Owner disabled lending'
                elif any(x['user']==owner and self.eligible(x,now) and x['mode']!='spare'
                         and x['id'] not in competitors
                         and (x['minimum']<=len(self.own[owner]) or
                              (j.get('confirmed') and self.workers[owner]['borrow']))
                         for x in self.items.values()):
                    reason='Owner demand'
            self.recall(j,now,reason)

    def approval_requests(self,queue,now):
        # Consent is independent of capacity. Fixed multi-owner jobs can ask in advance.
        for j in queue:
            u=j['user']
            if not self.eligible(j,now) or not self.workers[u]['borrow']:continue
            for v,group in self.own.items():
                if (len(group)>j['count'] or not self.needs_approval(j,v,now)
                    or not self.online(v,now) or not self.workers[v]['lend']):continue
                if j['minimum']>len(self.own[u]) or v in j.get('requested',[]):
                    self.requests[v].append(j)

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
        next_reservation=min((r['start'] for r in self.items.values() if r['state']=='reserved'
                              and r['start']>now and ids.intersection(r['cards'])),default=None)
        return {**w,'next_reservation':next_reservation,'can_lend':reason=='available','availability':reason,
                'lendable':sorted(ids) if reason=='available' else []}

    def lending_windows(self,free,now):
        lend_until={i:float('inf') for i in free}
        for r in self.items.values():
            if r['state']=='reserved' and r['end']>now:
                for i in free.intersection(r['cards']):
                    lend_until[i]=min(lend_until[i],r['start'])
        return lend_until

    def plan(self,now):
        self.requests={v:[] for v in self.own}
        if self.storage_error:return {}
        self.expire(now)
        self.advance(now)
        self.sample(now)
        self.reclaim(now)
        queue=[j for j in self.items.values() if j['state']=='queued']
        self.approval_requests(queue,now)
        self.competitors=set()
        if not self.fresh(now):
            for j in queue:j['reason']='Waiting for telemetry'
            return {}
        held={i for j in self.active() for i in j['cards']}
        free={i for i in self.owner if i not in held and not self.cards[i]['busy']}
        until={i:float('inf') for i in free}
        lend_until=self.lending_windows(free,now)
        offers={}
        self.competitors=self.competition(queue,free,lend_until,now)
        previous=max((x for x in self.items.values() if x.get('borrowed') and 'ended' in x
                      and (x.get('started_at') is not None or x['state']=='done')),
                     key=lambda x:x['ended'],default={})
        def priority(j):
            competes=j['id'] in self.competitors or j['minimum']>len(self.own[j['user']])
            tier=2 if j['mode']=='spare' else int(competes)
            return (tier, competes and previous.get('user')==j['user'], j.get('eligible',j['created']))
        for j in sorted(queue,key=priority):
            u=j['user']
            if not self.eligible(j,now):
                j['reason']=('Launch retry delayed' if now<j.get('retry_after',0) else 'Worker offline' if not self.online(u,now) else
                             'Invalid launch spec' if j['id'] in self.invalid else 'Launch spec missing')
                continue
            finish=now+60*j['minutes']
            own=sorted(i for i in free if self.owner[i]==u and finish<=until[i])
            chosen=own[:j['count']]
            pending=[]
            conflict=False
            borrowing=j['mode']!='owned' and self.workers[u]['borrow']
            if borrowing and len(chosen)<j['count']:
                for v,group in self.own.items():
                    if v==u or len(group)>j['count']:continue
                    # A loan always covers the whole owner group, even in immediate mode.
                    if any(finish>lend_until.get(i,float('inf')) for i in group):
                        conflict=True
                        continue
                    if not all(i in free and finish<=until[i] for i in group):continue
                    if any(x['user']==v and self.eligible(x,now) and x['mode']!='spare'
                           and x['minimum']<=len(group)
                           and not (j['id'] in self.competitors and x['id'] in self.competitors)
                           for x in queue):continue
                    if not self.policy(v,now)['can_lend']:continue
                    proposal=own[:j['count']-len(group)]+list(group)
                    if len(proposal)<j['minimum'] or len(proposal)<=len(chosen):continue
                    if self.needs_approval(j,v,now):
                        pending.append(v)
                    else:
                        chosen=proposal
                        break
            if len(chosen)>=j['minimum']:
                for requests in self.requests.values():
                    if j in requests:requests.remove(j)
                offers[j['id']]=chosen
                free.difference_update(chosen)
                j['reason']='Ready'
            else:
                if pending:
                    for v in pending:
                        if j not in self.requests[v]:
                            j.setdefault('requested',[]).append(v)
                            self.save(j)
                            self.requests[v].append(j)
                    j['reason']='Awaiting owner approval'
                elif conflict:j['reason']='Reservation conflict'
                elif j['minimum']>len(self.own[u]) and not borrowing:
                    j['reason']='Borrowing disabled'
                else:
                    j['reason']='Waiting for lending or capacity' if borrowing and j['count']>1 else 'Waiting for own GPUs'
                if j['minimum']<=len(self.own[u]) and j['mode']!='spare':
                    # Allow short backfill only if a predicted finish bounds the wait.
                    ends=[a['end'] for a in self.active()
                          if set(a['cards'])&set(self.own[u])]
                    ends.extend(now+60*self.items[key]['minutes'] for key,ids in offers.items()
                                if set(ids).intersection(self.own[u]))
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
        if op=='pending':
            return [j['id'] for j in self.items.values() if j['user']==u and j['state'] in ('queued','waiting')]
        if op=='poll':
            if a.get('protocol')!=3:raise ValueError('Upgrade GPUQ worker for paired lending')
            if not self.storage_error:self.expire(now)
            ready=set(a.get('ready',a.get('specs',{})))
            invalid=set(a.get('invalid',[]))
            # A job submitted after the worker took its snapshot still protects its owner.
            inspected=ready | invalid | set(a.get('missing',[]))
            specs=a.get('specs',{})
            for job in self.items.values():
                if job['user']==u and job['state'] in ('queued','waiting'):
                    key=job['id']
                    if 'ready' not in a and key not in inspected:continue
                    if key in invalid or (key in specs and specs[key]!=[job[k] for k in ('count','minimum','minutes','mode')]):
                        self.invalid.add(key)
                        ready.discard(key)
                    else:self.invalid.discard(key)
                    if key in ready:self.missing.discard(key)
                    else:self.missing.add(job['id'])
            lend=a.get('lend','auto')
            if type(lend)!=bool and lend!='auto':raise ValueError('Invalid lending mode')
            self.workers[u]=dict(seen=now,low_space=bool(a.get('low_space')),settings_error=bool(a.get('settings_error')),lend=lend,borrow=a.get('borrow') is True,
                **{k:integer(a.get(k,self.cfg[k]),0,10**9) for k in ('idle_minutes','long_minutes')})
            offers=self.plan(now)
            # Only claim IDs whose local launch specification is still present.
            for key,ids in offers.items():
                j=self.items[key]
                if j['user']!=u or key not in ready:continue
                j['competitors']=([k for k in self.competitors if self.items[k]['user']!=u]
                                  if key in self.competitors and any(self.owner[i]!=u for i in ids) else [])
                j.pop('retry_after',None)
                j.update(cards=ids,borrowed=[i for i in ids if self.owner[i]!=u],
                         start=now,end=now+60*j['minutes'],state='running',reason='Pending launch',
                         phase='pending',attempt=uuid.uuid4().hex,expires=now+self.cfg.get('grant_seconds',60))
                self.save(j)
            return [j for j in self.active() if j['user']==u]
        if op=='status':
            offers=self.plan(now)
            live,history=[],[]
            hours=dict.fromkeys(self.own,0)
            for item in self.items.values():
                ended='ended' in item or (item['state']=='reserved' and item['end']<=now)
                (history if ended else live).append(item)
                if 'mode' in item and item.get('start') is not None:
                    hours[item['user']]+=max(0,item.get('ended',now)-max(item['start'],now-604800))*len(item['cards'])/3600
            page=integer(a.get('page',0),0,10**9)
            history.sort(key=lambda x:x.get('ended',x.get('end',0)),reverse=True)
            recent=history[page*100:(page+1)*100]
            def public(item):
                return {k:v for k,v in item.items() if k!='competitors'}

            return dict(user=u,now=now,cards=list(self.cards.values()),owners=self.own,
                        workers={v:self.availability(v,now,offers) for v in self.own},
                        messages=self.messages(u),
                        requests=self.requests[u],
                        history_count=len(history),page=page,hours=hours,
                        jobs=[public(x) for x in live+recent[::-1]],error='' if self.fresh(now) else self.storage_error or self.error or 'Telemetry stale')
        j=self.items[a['id']]
        if op=='detail':
            if j['state']=='queued':self.plan(now)
            return {k:v for k,v in j.items() if k!='competitors'}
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
        if op in ('launch_error','retry'):
            if op=='retry':
                # The supervisor exited before the durable launch intent was recorded.
                if j.get('phase')!='launching':raise ValueError('Unsafe retry')
                j.pop('confirmed',None)
            if (j['state']!='running' or j.get('confirmed') or not j.get('attempt')
                    or a.get('attempt')!=j['attempt']):raise ValueError('Unsafe launch failure')
            self.release_pending(j,now)
            prior=self.prelaunch_idle.pop(j['id'],{})
            if self.fresh(now):
                for owner,since in prior.items():
                    if all(not self.cards[i]['busy'] for i in self.own[owner]):
                        self.idle[owner]=since
            if j['state']=='queued':
                j.update(retry_after=now+120,reason='Launch retry delayed')
                self.save(j)
            return False
        if op=='uncertain':
            if not j.get('confirmed'):raise ValueError('Unconfirmed launch')
            j.update(phase='uncertain',reason='Check supervisor')
            self.save(j)
            return j
        if op=='confirm':
            if j.get('confirmed'):raise ValueError('Already confirmed')
            busy=set(a.get('busy_ids',[])).intersection(j['cards'])
            if a.get('telemetry_failed'):busy.update(j['cards'])
            for i in busy:
                self.idle.pop(self.owner[i],None)
                if i in self.cards:self.cards[i]['busy']=True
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
            self.save(j)
            self.prelaunch_idle[j['id']]={u:self.idle[u] for u in {self.owner[i] for i in j['cards']} if u in self.idle}
            self.sample(now)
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
            if a.get('stopped'):
                state='cancelled' if j.get('cancel_requested') else 'stopped'
                j['reason']='Cancelled' if state=='cancelled' else 'Stopped'
            elif j.get('cancel_requested'):
                j['reason']='Exited before cancellation'
            else:j['reason']='' if code==0 else f'Exit {code}'
            j.pop('competitors',None)
            j.update(state=state,ended=now,code=code,phase='finished')
            for k in ('started_at','finished_at','actual_seconds'):
                if k in a:j[k]=a[k]
        else:raise ValueError('Invalid request')
        self.save(j)
        self.advance(now)
        return j
