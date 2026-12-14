"""Views over the local queue. No device allocation or job execution here."""
import time

from .runtime import rpc


def inbox(status):
    me = status['user']
    own = set(status['owners'][me])
    loans, returns, reservations = [], [], []
    for j in status['jobs']:
        if j['state'] == 'reserved' and j['end'] > status['now']:
            reservations.append(j)
        if j['state'] != 'running' or not j['borrowed']:
            continue
        if j['user'] == me or own.intersection(j['borrowed']):
            loans.append(j)
            if 'return_requested' in j:
                returns.append(dict(id=j['id'], borrower=j['user'], cards=j['borrowed'],
                                    reason=j.get('return_reason',j['reason']), requested=j['return_requested']))
    return dict(user=me, now=status['now'], returns=returns, loans=loans, reservations=reservations,
                messages=status.get('messages',[]),requests=status.get('requests',[]))


def check(status):
    me=status['user']
    owned=status['owners'][me]
    live=[j for j in status['jobs'] if j['state'] in ('running','queued','waiting')]
    held={i:j['id'] for j in live if j['state']=='running' for i in j['cards']}
    cards=[]
    for card in status['cards']:
        i=card['id']
        state=('allocated' if i in held else 'unknown' if status['error']
               else 'external' if card['busy'] else 'idle')
        cards.append(dict(id=i, state=state, job=held.get(i), used_mib=card['used'],
                          total_mib=card['total'], util=card['util']))
    return dict(user=me, now=status['now'], owned=owned, workers=status['workers'],
                error=status['error'], cards=cards,
                idle_owned=[c['id'] for c in cards if c['id'] in owned and c['state']=='idle'],
                queue=[{k:j[k] for k in ('id','name','user','state','phase','count','reason','minutes','started_at') if k in j} for j in live],
                **{k:v for k,v in inbox(status).items() if k in ('returns','reservations','requests')})


def job(key):
    for j in rpc('status')['jobs']:
        if j['id']==key and 'mode' in j:
            return j
    raise ValueError('Unknown job ID. Use gpuq queue or gpuq history for full IDs.')


def wait(key,timeout):
    if timeout<0:raise ValueError('Timeout must be nonnegative')
    deadline=time.monotonic()+timeout
    while True:
        j=job(key)
        if j['state']=='done':return j,0
        if 'ended' in j:return j,1
        remaining=deadline-time.monotonic()
        if remaining<=0:return j,124
        time.sleep(min(5,remaining))
