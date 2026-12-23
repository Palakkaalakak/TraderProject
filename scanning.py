"""Bounded background scanner. Every report records attempted and missing coverage."""
from collections import defaultdict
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


def history_request(bars,target,required):
    prior=[b for b in bars if b['date']<=target.isoformat()]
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


def paced_history(broker,key,duration,deadline,end):
    global NEXT_REQUEST
    with PACE_LOCK:
        now=time.monotonic(); slot=max(now,NEXT_REQUEST)
        if slot>=deadline: return None
        NEXT_REQUEST=slot+1/REQUESTS_PER_SECOND
    if slot>now: time.sleep(slot-now)
    remaining=deadline-time.monotonic()
    if remaining<=0 or not broker.connected: return None
    return broker.history(key,duration=duration,timeout=min(9,remaining),end=end)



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
        refs={row[0] for row in c.execute("SELECT id FROM records WHERE owner=? AND kind='history'",(owner,))}
        index_history=s.get(c,owner,'history','SPX')
        etf_history=s.get(c,owner,'history','SPY')
    target=last_session(asof)
    latest=last_session(datetime.now(EXCHANGE).date().isoformat())
    end=None
    if target<latest or target<datetime.now(EXCHANGE).date():
        midnight=datetime.fromisoformat((target+timedelta(days=1)).isoformat()).replace(tzinfo=EXCHANGE or timezone.utc)
        end=midnight.astimezone(timezone.utc).strftime('%Y%m%d-%H:%M:%S')
    spx=[b for b in (index_history or {}).get('bars',[]) if b['date']<=target.isoformat()]
    spy=[b for b in (etf_history or {}).get('bars',[]) if b['date']<=target.isoformat()]
    benchmark=spx if len(spx)>=34 and spx[-1]['date']==target.isoformat() else spy
    if (not eligible_only and grade>=3 and {'cap','smr','bmr'}.intersection(profiles)
            and (len(benchmark)<34 or benchmark[-1]['date']!=target.isoformat()) and request['fetch'] and broker.connected):
        try:
            result=HISTORY.submit(paced_history,broker,'SPY','5 M',cutoff,end).result(timeout=min(10,max(.01,cutoff-time.monotonic())))
            if result: benchmark=merge_bars(spy,validate(result))
        except (ValueError,TimeoutError): pass
    market=r.regime([b for b in benchmark if b['date']<=target.isoformat()])
    member_keys=set().union(*membership.values()); index=membership.get('sp500',set())
    # Warm the index first when scanning several universes, then continue through
    # the cold universe; already-completed history survives for the next run.
    keys=sorted(member_keys,key=lambda k:(k not in index,k))
    matches=[]; eligible=defaultdict(list); missing=[]; older=[]; checked=0; fetch_fail=0
    insufficient=defaultdict(int); context=defaultdict(int); matched=defaultdict(list); quality_rejected=[]; quality_unavailable=[]
    done=0; fetched=0; cached=0; refresh=0; pending={}; candidates=[]; updates={}
    def progress(message):
        update(total=len(keys),done=done,checked=checked,match_count=len(matches),fetched=fetched,cached=cached,
               pending=len(pending),message=message)
    def evaluate(key,bars,source,applicable):
        nonlocal checked,done
        bars=[b for b in bars if b['date']<=target.isoformat()]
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
            if output=='entries':
                matches.append((key,k,d,bars[-1]['date'],bars[-1]['close'],rule,source,market,scan))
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
            prior=[b for b in bars if b['date']<=target.isoformat()]
            need=max(planned(k) for k in applicable)
            attempted=item.get('scan_attempts',{}).get(target.isoformat(),0)
            pull=(not prior or prior[-1]['date']<target.isoformat() or len(prior)<need) and attempted<need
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
            need=max(planned(k) for k in applicable)
            duration,incremental=history_request(old,target,need)
            task=HISTORY.submit(paced_history,broker,key,duration,cutoff,end)
            pending[task]=(key,item,applicable,incremental,need)
        completed,_=wait(pending,timeout=min(.4,max(0,cutoff-time.monotonic())),return_when=FIRST_COMPLETED)
        for task in completed:
            key,item,applicable,incremental,need=pending.pop(task)
            old=item['bars'] if item else []
            if time.monotonic()>=cutoff:
                unfinished.append(key); continue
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
                updates[key]=dict(bars=bars,source='IBKR daily history',updated=s.now(),scan_attempts=dict(list(attempts.items())[-30:]))
                fetched+=1; refresh+=incremental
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
        report=s.put(c,owner,'scan_runs',dict(as_of=asof,universe=kind,sources=labels,stale_universes=stale_universe,strategy=strat or 'all',requested=len(keys),checked=checked,matches=sum(map(len,matched.values())),matched=dict(matched),grade=grade,grades={k:active_grade(k) for k in profiles},output=output,cap_variant=cap_variant,ruleset=r.RULESET,history_bars={k:planned(k) for k in profiles},quality_policy=quality,quality_rejected=len(quality_rejected),quality_unavailable=len(quality_unavailable),insufficient_profiles=dict(insufficient),missing_context=dict(context),missing=missing,older=older,broker_failures=fetch_fail,eligible={k:sorted(eligible[k],key=lambda x:x['symbol']) for k in profiles},signal_ids=[t['id'] for t in signals],created=s.now(),time_limit=limited,unfinished=sorted(unfinished),fetched=fetched,cached=cached,incremental=refresh,elapsed_seconds=round(time.monotonic()-started,1)),id)
        if output!='entries' and (eligible if eligible_only else matched):
            saved=save_watchlist(c,owner,report,request.get('watchlist_name') or f"{strat or 'All strategies'} · {asof}",'eligible' if eligible_only else 'matched')
            report=s.put(c,owner,'scan_runs',{**report,'watchlist_id':saved['id']},id)
    update(state='done',report=report,message='Time limit reached; partial results saved.' if limited else 'Scan complete.')
