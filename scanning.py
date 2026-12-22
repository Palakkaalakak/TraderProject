"""Bounded background scanner. Every report records attempted and missing coverage."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date
import secrets
import threading
import time

import research as r
import storage as s
import universes

LOCK=threading.Lock()
JOBS={}
WORKERS=ThreadPoolExecutor(max_workers=2,thread_name_prefix='scan')


def status(owner,id):
    with LOCK:
        job=JOBS.get(id)
        if job and job['owner']==owner: return {k:v for k,v in job.items() if k!='owner'}
    raise LookupError('Scan job not found. Check the saved scan reports.')


def start(owner,work):
    with LOCK:
        for k,j in list(JOBS.items()):
            if j['state'] in ('done','error') and time.monotonic()-j['touched']>3600: del JOBS[k]
        if any(j['owner']==owner and j['state'] in ('queued','running') for j in JOBS.values()): raise ValueError('A scan is already running in this workspace.')
        if sum(j['state'] in ('queued','running') for j in JOBS.values())>=6: raise ValueError('Scan queue is full. Try again shortly.')
        id=secrets.token_hex(12); JOBS[id]=dict(id=id,owner=owner,state='queued',message='Loading the universe…',done=0,total=0,touched=time.monotonic())
    def update(**kwargs):
        with LOCK: JOBS[id].update(kwargs,touched=time.monotonic())
    def run():
        update(state='running')
        try: work(id,update)
        except ValueError as e: update(state='error',message=str(e))
        except Exception:
            import traceback
            traceback.print_exc(); update(state='error',message='Scan stopped unexpectedly. Try again.')
    WORKERS.submit(run)
    return status(owner,id)


def run(owner,request,id,update,broker,validate,signal):
    kind=request['universe']; strat=request['strategy']; asof=request['date']
    profiles=[strat] if strat else list(r.MIN_BARS)
    modes={k:('us' if k in r.SCREEN_FILTERS else 'sp500') if kind=='auto' else kind for k in profiles}
    stale_universe=[]; membership={}; labels={}
    with s.db() as c:
        for mode in set(modes.values()):
            if mode in ('sp500','us'):
                members,label,stale=universes.members(mode)
                if stale: stale_universe.append(mode)
            elif mode=='watchlist': members=[t['symbol'] for t in s.records(c,owner,'watchlist')]; label='My watchlist'
            elif mode=='imported': members=[row[0] for row in c.execute("SELECT id FROM records WHERE owner=? AND kind='history' AND json_extract(body,'$.source')='Imported CSV'",(owner,))]; label='Imported OHLCV'
            else: members=request['symbols']; label='Custom tickers'
            membership[mode]=set(members); labels[mode]=label
        refs={row[0] for row in c.execute("SELECT id FROM records WHERE owner=? AND kind='history'",(owner,))}
        spy=s.get(c,owner,'history','SPY'); market=r.regime([b for b in spy['bars'] if b['date']<=asof]) if spy else 'Unknown'
    keys=sorted(set().union(*membership.values())); matches=[]; eligible=defaultdict(list); missing=[]; older=[]; checked=0; fetch_fail=0
    update(total=len(keys),message='Checking stored bars and fetching missing IBKR history…' if request['fetch'] and broker.connected else 'Checking stored candles…')
    for i,key in enumerate(keys,1):
        applicable=[k for k in profiles if key in membership[modes[k]]]
        item=None
        if key in refs:
            with s.db() as c: item=s.get(c,owner,'history',key)
        bars=item['bars'] if item else []; source=item['source'] if item else 'No history'; refresh=item and source=='IBKR daily history' and (date.fromisoformat(asof)-date.fromisoformat(bars[-1]['date'])).days>3
        if request['fetch'] and broker.connected and (not bars or refresh):
            try:
                received=validate(broker.history(key))
                if received:
                    bars=received; source='IBKR daily history'
                    with s.db() as c: s.put(c,owner,'history',dict(bars=bars,source=source,updated=s.now()),key)
                else: fetch_fail+=1
            except ValueError: fetch_fail+=1
            time.sleep(.3)
        bars=[b for b in bars if b['date']<=asof]
        # Avoid treating old or suspended prices as current signals. Holidays/weekends are tolerated.
        if bars and (date.fromisoformat(asof)-date.fromisoformat(bars[-1]['date'])).days>5:
            older.append(key)
        else:
            affordable={k:r.eligibility(k,bars) for k in applicable}
            if not any(x is not None for x in affordable.values()): missing.append(key)
            else:
                checked+=1
                for k,sides in affordable.items():
                    if sides: eligible[k].append(dict(symbol=key,sides=sorted(sides)))
                if any(affordable.values()):
                    for k,d,rule in r.scans(bars):
                        if d in (affordable.get(k) or ()):
                            matches.append((key,k,d,bars[-1]['date'],bars[-1]['close'],rule,source,market))
        if i%10==0 or i==len(keys): update(done=i,checked=checked,match_count=len(matches))
    with s.db() as c:
        c.execute('BEGIN IMMEDIATE')
        signals=[signal(c,owner,*row) for row in matches]
        report=s.put(c,owner,'scan_runs',dict(as_of=asof,universe=kind,sources=labels,stale_universes=stale_universe,strategy=strat or 'all',requested=len(keys),checked=checked,matches=len(signals),missing=missing,older=older,broker_failures=fetch_fail,eligible={k:eligible[k] for k in profiles},signal_ids=[t['id'] for t in signals],created=s.now()),id)
    update(state='done',report=report,message='Scan complete.')
