"""Bounded background scanner. Every report records attempted and missing coverage."""
from collections import defaultdict
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import secrets
import threading
import time

import research as r
import storage as s
import universes

LOCK=threading.Lock()
JOBS={}
WORKERS=ThreadPoolExecutor(max_workers=2,thread_name_prefix='scan')
HISTORY_WORKERS=24
HISTORY=ThreadPoolExecutor(max_workers=HISTORY_WORKERS,thread_name_prefix='ib-history')
# Shared across workspaces. IBKR can still throttle on load; never keep a scan open for it.
PACE_LOCK=threading.Lock()
NEXT_REQUEST=0.0
REQUESTS_PER_SECOND=10
SCAN_SECONDS=600
SAVE_RESERVE=15
try:
    EXCHANGE=ZoneInfo('America/New_York')
except ZoneInfoNotFoundError:
    # Windows launchers install tzdata; allow basic app startup before dependencies.
    EXCHANGE=None


def last_session(asof,now=None):
    now=now or datetime.now(EXCHANGE)
    target=min(date.fromisoformat(asof),now.date())
    # Wait for the regular daily bar; weekends roll back to Friday. Holidays may
    # return no new bar, and a successful refresh is remembered for that session.
    if target==now.date() and (now.hour,now.minute)<(16,15): target-=timedelta(days=1)
    while target.weekday()>=5: target-=timedelta(days=1)
    return target


def duration_for(bars,target,required):
    if not bars or len(bars)<required: return '2 Y'
    gap=(target-date.fromisoformat(bars[-1]['date'])).days
    return f'{max(5,gap+3)} D' if gap<=55 else '2 Y'


def merge_bars(old,new):
    rows={b['date']:b for b in old}; rows.update((b['date'],b) for b in new)
    return [rows[k] for k in sorted(rows)]


def paced_history(broker,key,duration,deadline):
    global NEXT_REQUEST
    with PACE_LOCK:
        now=time.monotonic(); slot=max(now,NEXT_REQUEST)
        if slot>=deadline: return None
        NEXT_REQUEST=slot+1/REQUESTS_PER_SECOND
    if slot>now: time.sleep(slot-now)
    remaining=deadline-time.monotonic()
    if remaining<=0 or not broker.connected: return None
    return broker.history(key,duration=duration,timeout=min(9,remaining))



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
        if sum(j['state'] in ('queued','running') for j in JOBS.values())>=2: raise ValueError('Two scans are already running. Try again shortly.')
        deadline=time.monotonic()+SCAN_SECONDS; id=secrets.token_hex(12); JOBS[id]=dict(id=id,owner=owner,state='queued',message='Loading the universe…',done=0,total=0,touched=time.monotonic())
    def update(**kwargs):
        with LOCK: JOBS[id].update(kwargs,touched=time.monotonic())
    def run():
        update(state='running')
        try: work(id,update,deadline)
        except ValueError as e: update(state='error',message=str(e))
        except Exception:
            import traceback
            traceback.print_exc(); update(state='error',message='Scan stopped unexpectedly. Try again.')
    WORKERS.submit(run)
    return status(owner,id)


def run(owner,request,id,update,broker,validate,signal,deadline):
    started=time.monotonic(); cutoff=deadline-SAVE_RESERVE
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
        spy=s.get(c,owner,'history','SPY')
    target=last_session(asof)
    latest=last_session(datetime.now(EXCHANGE).date().isoformat())
    market=r.regime([b for b in spy['bars'] if b['date']<=target.isoformat()]) if spy else 'Unknown'
    member_keys=set().union(*membership.values()); index=membership.get('sp500',set())
    # Warm the index first when scanning several universes, then continue through
    # the cold universe; already-completed history survives for the next run.
    keys=sorted(member_keys,key=lambda k:(k not in index,k))
    matches=[]; eligible=defaultdict(list); missing=[]; older=[]; checked=0; fetch_fail=0
    done=0; fetched=0; cached=0; refresh=0; pending={}; candidates=[]; updates={}
    def progress(message):
        update(total=len(keys),done=done,checked=checked,match_count=len(matches),fetched=fetched,cached=cached,
               pending=len(pending),message=message)
    def evaluate(key,bars,source,applicable):
        nonlocal checked,done
        bars=[b for b in bars if b['date']<=target.isoformat()]
        done+=1
        if bars and (target-date.fromisoformat(bars[-1]['date'])).days>5:
            older.append(key); return
        affordable={k:r.eligibility(k,bars) for k in applicable}
        if not any(sides is not None for sides in affordable.values()): missing.append(key); return
        checked+=1
        for k,sides in affordable.items():
            if sides: eligible[k].append(dict(symbol=key,sides=sorted(sides)))
        if any(affordable.values()):
            for k,d,rule in r.scans(bars):
                if d in (affordable.get(k) or ()):
                    matches.append((key,k,d,bars[-1]['date'],bars[-1]['close'],rule,source,market))
    def flush():
        if not updates: return
        with s.db() as c:
            c.execute('BEGIN IMMEDIATE')
            for key,body in updates.items():
                if c.execute("SELECT 1 FROM records WHERE owner=? AND kind='history' AND id=? AND json_extract(body,'$.source')='Imported CSV'",(owner,key)).fetchone(): continue
                s.put(c,owner,'history',body,key)
        updates.clear()
    progress('Checking stored daily bars…')
    classified=0
    for key in keys:
        if time.monotonic()>=cutoff: break
        classified+=1
        applicable=[k for k in profiles if key in membership[modes[k]]]
        item=None
        if key in refs:
            with s.db() as c: item=s.get(c,owner,'history',key)
        bars=item['bars'] if item else []; source=item['source'] if item else 'No history'
        pull=not bars
        if bars and source=='IBKR daily history':
            pull=(bars[-1]['date']<target.isoformat() or len(bars)<max(r.MIN_BARS[k] for k in applicable)) and item.get('checked_session','')<target.isoformat()
        if request['fetch'] and broker.connected and pull:
            candidates.append((key,item,applicable))
        else:
            if bars: cached+=1
            evaluate(key,bars,source,applicable)
        if classified%50==0: progress('Checking stored daily bars…')
    # Keep index names first, then make forward progress on a cold universe
    # before refreshing names fetched on the preceding run.
    candidates.sort(key=lambda x:(x[0] not in index,x[1] is not None,x[0]))
    submitted=0; unfinished=[]
    progress('Fetching missing or newer IBKR bars in parallel…' if candidates else 'Preparing scan report…')
    while (submitted<len(candidates) or pending) and time.monotonic()<cutoff:
        if not broker.connected and not pending: break
        while submitted<len(candidates) and len(pending)<HISTORY_WORKERS and time.monotonic()<cutoff and broker.connected:
            key,item,applicable=candidates[submitted]; submitted+=1
            old=item['bars'] if item else []
            duration=duration_for(old,target,max(r.MIN_BARS[k] for k in applicable))
            task=HISTORY.submit(paced_history,broker,key,duration,cutoff)
            pending[task]=(key,old,applicable,duration)
        completed,_=wait(pending,timeout=min(.4,max(0,cutoff-time.monotonic())),return_when=FIRST_COMPLETED)
        for task in completed:
            key,old,applicable,duration=pending.pop(task)
            if time.monotonic()>=cutoff:
                unfinished.append(key); continue
            try:
                result=task.result()
                if result is None:
                    unfinished.append(key); continue
                received=[b for b in validate(result) if b['date']<=latest.isoformat()]
            except ValueError:
                received=[]
            if received:
                bars=merge_bars(old,received)
                updates[key]=dict(bars=bars,source='IBKR daily history',updated=s.now(),checked_session=target.isoformat())
                fetched+=1; refresh+=duration!='2 Y'
                evaluate(key,bars,'IBKR daily history',applicable)
            else:
                fetch_fail+=1
                # Do not silently issue a previous-session signal after a failed refresh.
                (older if old else missing).append(key); done+=1
        if len(updates)>=32: flush()
        progress('Fetching missing or newer IBKR bars in parallel…')
    unfinished.extend(values[0] for values in pending.values())
    unfinished.extend(key for key,_,_ in candidates[submitted:])
    unfinished.extend(keys[classified:])
    for task in pending: task.cancel()
    progress('Saving completed results…')
    flush()
    limited=time.monotonic()>=cutoff and bool(unfinished)
    with s.db() as c:
        c.execute('BEGIN IMMEDIATE')
        signals=[signal(c,owner,*row) for row in matches]
        report=s.put(c,owner,'scan_runs',dict(as_of=asof,universe=kind,sources=labels,stale_universes=stale_universe,strategy=strat or 'all',requested=len(keys),checked=checked,matches=len(signals),missing=missing,older=older,broker_failures=fetch_fail,eligible={k:sorted(eligible[k],key=lambda x:x['symbol']) for k in profiles},signal_ids=[t['id'] for t in signals],created=s.now(),time_limit=limited,unfinished=sorted(unfinished),fetched=fetched,cached=cached,incremental=refresh,elapsed_seconds=round(time.monotonic()-started,1)),id)
    update(state='done',report=report,message='Time limit reached; partial results saved.' if limited else 'Scan complete.')
