"""Paced background scanner. Time targets are not cancellation deadlines."""
from collections import defaultdict, deque
from bisect import bisect_right
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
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
HISTORY_WORKERS=32
HISTORY=ThreadPoolExecutor(max_workers=HISTORY_WORKERS,thread_name_prefix='ib-history')
# Shared across workspaces. Keep individual calls bounded even on a slow feed.
PACE_LOCK=threading.Lock()
INFLIGHT_LOCK=threading.RLock()
INFLIGHT={}
NEXT_REQUEST=0.0
REQUESTS_PER_SECOND=12
SCAN_SECONDS=600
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


def covered_tail(bars,day,limit=500):
    # Multiple non-overlapping historical backfills are not one indicator window.
    end=bisect_right(bars,day,key=lambda b:b['date'])
    tail=bars[max(0,end-limit):end]
    for i in range(len(tail)-1,0,-1):
        if (date.fromisoformat(tail[i]['date'])-date.fromisoformat(tail[i-1]['date'])).days>7:
            return tail[i:]
    return tail


def history_request(bars,target,required):
    prior=covered_tail(bars,target.isoformat())
    if len(prior)>=required:
        gap=(target-date.fromisoformat(prior[-1]['date'])).days
        if gap<=55: return f'{max(5,gap+3)} D', True
    # ~20.5 regular sessions/month, allowing for holidays and short months.
    months=max(1,(required*2+43)//41)
    return (f'{months} M' if months<24 else '2 Y'), False


def duration_for(bars,target,required):
    return history_request(bars,target,required)[0]


def save_watchlist(c,owner,report,name,source):
    if source not in ('eligible','matched'): raise ValueError('Select matched or eligible symbols')
    if source=='matched' and report.get('output')=='eligible': raise ValueError('Formation rules were not evaluated in this report')
    grouped=report.get(source) or {}
    symbols=sorted({x['symbol'] for rows in grouped.values() for x in rows})
    if source=='matched' and not grouped and report.get('signal_ids'):
        symbols=sorted({row['symbol'] for id in report['signal_ids'] if (row:=s.get(c,owner,'signals',id))})
    if not symbols: raise ValueError('No symbols to save from these results')
    return s.put(c,owner,'scan_watchlists',dict(name=name,source=source,symbols=symbols,scan_id=report['id'],strategy=report['strategy'],grade=report.get('grade'),as_of=report['as_of'],partial=any(report.get(k) for k in ('missing','unfinished','older','insufficient_profiles','missing_context')) or bool(report.get('quality_unavailable')),created=s.now()))


def merge_bars(old,new):
    rows={b['date']:b for b in old}; rows.update((b['date'],b) for b in new)
    return [rows[k] for k in sorted(rows)]


def paced_history(broker,key,duration,end):
    global NEXT_REQUEST
    with PACE_LOCK:
        now=time.monotonic(); slot=max(now,NEXT_REQUEST)
        NEXT_REQUEST=slot+1/REQUESTS_PER_SECOND
    if slot>now: time.sleep(slot-now)
    if not broker.connected: return None
    return broker.history(key,duration=duration,timeout=9,end=end)



def submit_history(broker,symbol,duration,end):
    """Coalesce identical in-flight IBKR reads across workspaces."""
    key=(id(broker),symbol,duration,end)
    with INFLIGHT_LOCK:
        existing=INFLIGHT.get(key)
        if existing: return existing
        task=HISTORY.submit(paced_history,broker,symbol,duration,end)
        INFLIGHT[key]=task
        def forget(done):
            with INFLIGHT_LOCK:
                if INFLIGHT.get(key) is done: INFLIGHT.pop(key,None)
        task.add_done_callback(forget)
        return task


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
    started=time.monotonic()
    kind=request['universe']; strat=request['strategy']; asof=request['date']
    profiles=[strat] if strat else list(r.MIN_BARS)
    grade=request.get('grade',1); output=request.get('output','entries'); eligible_only=output=='eligible'
    cap_variant=request.get('cap_variant','tos'); quality=request.get('quality',False)
    active_grade=lambda k:min(grade,len(r.GRADE_RULES[k]))
    required=lambda k:r.required_bars(k,active_grade(k),eligible_only)
    planned=lambda k:max(20 if quality else 1,r.history_bars(k,active_grade(k),eligible_only))
    modes={k:('us' if k in r.SCREEN_FILTERS else 'sp500') if kind=='auto' else kind for k in profiles}
    stale_universe=[]; membership={}; labels={}
    with s.db() as c:
        for mode in set(modes.values()):
            if mode in ('sp500','us'):
                members,label,stale=universes.members(mode)
                if stale: stale_universe.append(mode)
            elif mode=='watchlist': members=[t['symbol'] for t in s.records(c,owner,'watchlist')]; label='My watchlist'
            elif mode.startswith('saved:'):
                item=s.get(c,owner,'scan_watchlists',mode[6:])
                if not item: raise ValueError('Saved watchlist not found')
                members=item['symbols']; label=item['name']
            elif mode=='imported': members=[row[0] for row in c.execute("SELECT id FROM records WHERE owner=? AND kind='history' AND json_extract(body,'$.source')='Imported CSV'",(owner,))]; label='Imported OHLCV'
            else: members=request['symbols']; label='Custom tickers'
            membership[mode]=set(members); labels[mode]=label
        index_history=s.market_history(c,owner,'SPX')
        etf_history=s.market_history(c,owner,'SPY')
    target=last_session(asof)
    latest=last_session(datetime.now(EXCHANGE).date().isoformat())
    end=None
    if target<latest or target<datetime.now(EXCHANGE).date():
        midnight=datetime.fromisoformat((target+timedelta(days=1)).isoformat()).replace(tzinfo=EXCHANGE or timezone.utc)
        end=midnight.astimezone(timezone.utc).strftime('%Y%m%d-%H:%M:%S')
    spx=[b for b in (index_history or {}).get('bars',[]) if b['date']<=target.isoformat()]
    spy=[b for b in (etf_history or {}).get('bars',[]) if b['date']<=target.isoformat()]
    benchmark=spx if len(spx)>=34 and spx[-1]['date']==target.isoformat() else spy
    benchmark_job=None; deferred=deque()
    if (not eligible_only and grade>=3 and {'cap','smr','bmr'}.intersection(profiles)
            and (len(benchmark)<34 or benchmark[-1]['date']!=target.isoformat()) and request['fetch'] and broker.connected):
        benchmark_job=submit_history(broker,'SPY','5 M',end)
    market=r.regime(benchmark)
    member_keys=set().union(*membership.values()); index=membership.get('sp500',set())
    # Warm the index first when scanning several universes, then continue through
    # the cold universe; already-completed history survives for the next run.
    keys=sorted(member_keys,key=lambda k:(k not in index,k))
    matches=[]; eligible=defaultdict(list); missing=[]; older=[]; checked=0; fetch_fail=0
    insufficient=defaultdict(int); context=defaultdict(int); matched=defaultdict(list); quality_rejected=[]; quality_unavailable=[]
    done=0; fetched=0; cached=0; refresh=0; pending={}; ready=deque(); updates={}; reused_shared=0; last_progress=0
    preview=deque(maxlen=12)
    history_requested=0
    def progress(message):
        nonlocal last_progress
        now=time.monotonic()
        if now-last_progress<.2 and not message.startswith('Saving'): return
        last_progress=now
        elapsed=now-started
        eta=None
        if history_requested and elapsed>=5 and fetched+fetch_fail:
            eta=round((len(ready)+len(pending))*max(1/REQUESTS_PER_SECOND,elapsed/(fetched+fetch_fail)))
        update(total=len(keys),done=done,checked=checked,match_count=sum(map(len,matched.values())),fetched=fetched,cached=cached,
               pending=len(pending),elapsed_seconds=round(elapsed,1),target_exceeded=now>=deadline,
               remaining=len(keys)-done,estimated_download_seconds=eta,candidates=list(preview),message=message)
    def evaluate(key,bars,source,applicable):
        nonlocal checked,done
        if benchmark_job is not None and {'cap','smr','bmr'}.intersection(applicable) and bars and bars[-1]['date']>=target.isoformat():
            deferred.append((key,bars,source,applicable)); return
        bars=covered_tail(bars,target.isoformat(),max(planned(k) for k in applicable))
        done+=1
        if bars and bars[-1]['date']!=target.isoformat():
            older.append(key); return
        affordable={}
        metrics=r.liquidity(bars) if quality else None
        for k in applicable:
            if len(bars)<required(k):
                insufficient[k]+=1; continue
            rules=r.SCREEN_FILTERS.get(k,{})
            if k=='cap' and cap_variant=='tos' and not eligible_only: rules={}
            sides={d for d,(w,v,f) in rules.items() if sum(b['volume'] for b in bars[-w:])/w>v and bars[-1]['close']>f} if rules else {'Long'}
            affordable[k]=sides
        if not affordable: missing.append(key); return
        if quality and metrics is None: quality_unavailable.append(key); return
        checked+=1
        if quality and not r.execution_quality(metrics): quality_rejected.append(key); return
        for k,sides in affordable.items():
            if sides: eligible[k].append(dict(symbol=key,sides=sorted(sides)))
        if eligible_only: return
        for k,d,rule,evidence in r.grade_matches(bars,[k for k,sides in affordable.items() if sides],grade,benchmark,cap_variant):
            if d not in affordable[k]: continue
            if any(e['passed'] is None for e in evidence): context[k]+=1
            if not all(e['passed'] for e in evidence): continue
            scan=dict(grade=active_grade(k),evidence=evidence,ruleset=r.RULESET,variant=cap_variant if k=='cap' else 'daily',quality=metrics)
            matched[k].append(dict(symbol=key,side=d,date=bars[-1]['date'],scan=scan,rule=rule))
            preview.appendleft(dict(symbol=key,strategy=k,side=d,date=bars[-1]['date']))
            if output=='entries':
                matches.append((key,k,d,bars[-1]['date'],bars[-1]['close'],rule,source,market,scan))
    def flush():
        if not updates: return
        with s.db() as c:
            c.execute('BEGIN IMMEDIATE')
            for key,body in updates.items():
                shared=s.cached_broker_history(c,key) or {}
                attempts=shared.get('scan_attempts',{}).copy()
                for day,n in body.get('scan_attempts',{}).items(): attempts[day]=max(n,attempts.get(day,0))
                s.put_broker_history(c,key,{**body,'bars':merge_bars(shared.get('bars',[]),body['bars']),
                                     'scan_attempts':dict(list(attempts.items())[-30:])})
        updates.clear()

    next_key=0; unfinished=[]
    progress('Pipelining cached checks and IBKR downloads…')
    with s.db() as reader:
        while next_key<len(keys) or ready or pending or deferred:
            if benchmark_job is not None and benchmark_job.done():
                try:
                    result=benchmark_job.result()
                    if result:
                        rows=[b for b in validate(result) if b['date']<=target.isoformat()]
                        benchmark=merge_bars(spy,rows)
                        if rows:
                            staged=updates.get('SPY',{})
                            updates['SPY']=dict(**{**staged,'bars':merge_bars(staged.get('bars',[]),rows),'source':'IBKR daily history','updated':s.now()})
                except ValueError: pass
                benchmark_job=None
                market=r.regime(benchmark)
            if benchmark_job is None:
                for _ in range(min(32,len(deferred))): evaluate(*deferred.popleft())
            # Keep reading/evaluating cache while I/O runs, and hand off cold
            # symbols immediately without waiting for the cache pass to finish.
            for _ in range(32):
                if next_key>=len(keys): break
                key=keys[next_key]; next_key+=1
                applicable=[k for k in profiles if key in membership[modes[k]]]
                item=s.market_history(reader,owner,key)
                bars=item['bars'] if item else []; source=item['source'] if item else 'No history'
                need=max(planned(k) for k in applicable)
                prior=covered_tail(bars,target.isoformat())
                attempted=(item or {}).get('scan_attempts',{}).get(target.isoformat(),0)
                pull=not item or (source=='IBKR daily history' and (not prior or prior[-1]['date']<target.isoformat() or len(prior)<need) and attempted<need)
                if request['fetch'] and broker.connected and pull:
                    duration,incremental=history_request(bars,target,need)
                    history_requested+=1
                    ready.append((key,item,applicable,incremental,need,duration))
                    if len(pending)<HISTORY_WORKERS:
                        cold=ready.popleft(); sym,_,_,_,_,duration=cold
                        pending[submit_history(broker,sym,duration,end)]=cold
                else:
                    if bars: cached+=1
                    if source=='IBKR daily history': reused_shared+=1
                    evaluate(key,bars,source,applicable)
            while ready and len(pending)<HISTORY_WORKERS and broker.connected:
                cold=ready.popleft(); sym,_,_,_,_,duration=cold
                pending[submit_history(broker,sym,duration,end)]=cold
            waiting=set(pending)
            if benchmark_job is not None: waiting.add(benchmark_job)
            if waiting and next_key>=len(keys) and (not deferred or benchmark_job is not None):
                wait(waiting,timeout=.2,return_when=FIRST_COMPLETED)
            for task in [f for f in pending if f.done()]:
                key,item,applicable,incremental,need,_=pending.pop(task)
                old=item['bars'] if item else []
                try:
                    result=task.result()
                    if result is None:
                        unfinished.append(key); continue
                    received=[b for b in validate(result) if b['date']<=target.isoformat()]
                except ValueError:
                    received=[]
                if received:
                    bars=merge_bars(old,received)
                    attempts={**(item or {}).get('scan_attempts',{}),target.isoformat():need}
                    staged=updates.get(key,{})
                    updates[key]=dict(bars=merge_bars(staged.get('bars',[]),bars),source='IBKR daily history',updated=s.now(),scan_attempts=dict(list(attempts.items())[-30:]))
                    fetched+=1; refresh+=incremental
                    evaluate(key,bars,'IBKR daily history',applicable)
                else:
                    fetch_fail+=1; (older if old else missing).append(key); done+=1
            if len(updates)>=32: flush()
            progress('Pipelining cached checks and IBKR downloads…')
            if next_key>=len(keys) and not pending and not deferred and ready and not broker.connected: break
    unfinished.extend(job[0] for job in pending.values())
    unfinished.extend(job[0] for job in ready)
    unfinished.extend(job[0] for job in deferred)
    unfinished.extend(keys[next_key:])
    # Another workspace may still be waiting on the same bounded broker reads.
    progress('Saving completed results…')
    flush()
    exceeded=time.monotonic()>=deadline
    with s.db() as c:
        c.execute('BEGIN IMMEDIATE')
        signals=[signal(c,owner,*row) for row in matches]
        report=s.put(c,owner,'scan_runs',dict(as_of=asof,universe=kind,sources=labels,stale_universes=stale_universe,strategy=strat or 'all',requested=len(keys),checked=checked,matches=sum(map(len,matched.values())),matched=dict(matched),grade=grade,grades={k:active_grade(k) for k in profiles},output=output,cap_variant=cap_variant,ruleset=r.RULESET,history_bars={k:planned(k) for k in profiles},quality_policy=quality,quality_rejected=len(quality_rejected),quality_unavailable=len(quality_unavailable),insufficient_profiles=dict(insufficient),missing_context=dict(context),missing=missing,older=older,broker_failures=fetch_fail,eligible={k:sorted(eligible[k],key=lambda x:x['symbol']) for k in profiles},signal_ids=[t['id'] for t in signals],created=s.now(),time_limit=False,target_exceeded=exceeded,unfinished=sorted(unfinished),fetched=fetched,cached=cached,broker_cache_reused=reused_shared,incremental=refresh,elapsed_seconds=round(time.monotonic()-started,1)),id)
        if output!='entries' and (eligible if eligible_only else matched):
            saved=save_watchlist(c,owner,report,request.get('watchlist_name') or f"{strat or 'All strategies'} · {asof}",'eligible' if eligible_only else 'matched')
            report=s.put(c,owner,'scan_runs',{**report,'watchlist_id':saved['id']},id)
    update(state='done',report=report,message='Scan finished; see data coverage.' if unfinished or missing or older else 'Scan complete.')
