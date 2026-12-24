"""Paced background scanner. Time targets are not cancellation deadlines."""
from collections import Counter, defaultdict, deque
from bisect import bisect_left, bisect_right
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo
from functools import lru_cache
from weakref import WeakKeyDictionary
from heapq import heappop, heappush
from dataclasses import dataclass, field
import secrets
import threading
import time

from broker import HISTORY_REPLY_TIMEOUT, HistoryError, daily_history_duration
import research as r
import storage as s
import universes

LOCK=threading.Lock()
JOBS={}
WORKERS=ThreadPoolExecutor(max_workers=2,thread_name_prefix='scan')
HISTORY_MIN = 2
HISTORY_START = 6
HISTORY_WORKERS = 16  # Maximum across both scans, not per workspace.
HISTORY = ThreadPoolExecutor(max_workers=HISTORY_WORKERS, thread_name_prefix='ib-history')
REQUESTS_PER_SECOND = 8
HISTORY_START_RATE = 4
HISTORY_SLOW_SECONDS = 10  # Stop admitting work before any request times out.
HISTORY_QUICK_SECONDS = 2  # Only ramp up on healthy round trips.
HISTORY_SPAN_GAP = 45  # Split around long already-cached intervals.
HISTORY_BACKOFF = 8
HISTORY_IDENTICAL_DELAY = 15
SCAN_SECONDS = 600  # Progress indicator only.
MAX_STALLED_ATTEMPTS = 3
RETRY_DELAY = 2
RECONNECT_SECONDS = 90
SETTLE = timedelta(minutes=15)
BENCHMARK_BARS = 100  # Fixed EMA/MACD warm-up; independent of cache retention.
BENCHMARK_RULES = {'cap', 'smr', 'bmr'}
BROKER_SOURCE = 'IBKR daily history'


@lru_cache(maxsize=6)
def calendar(decade):
    try:
        import exchange_calendars as xc
    except ImportError as error:
        raise ValueError('Run the Update TraderLab launcher to install the exchange calendar.') from error
    return xc.get_calendar('XNYS', start=f'{decade-3}-01-01', end=f'{decade+10}-01-10')


def exchange_now():
    return datetime.now(ZoneInfo('America/New_York'))


def last_session(asof, now=None):
    now = (now or exchange_now()).astimezone(ZoneInfo('America/New_York'))
    requested = date.fromisoformat(asof)
    if requested > now.date():
        raise ValueError('The scan date is in the future in New York.')
    if requested.year < 1900:
        raise ValueError('Choose a scan date from 1900 onward.')
    cal = calendar(requested.year//10*10)
    day = cal.date_to_session(requested, direction='previous')
    if day.date() == now.date() and now < cal.session_close(day)+SETTLE:
        day = cal.previous_session(day)
    return day.date()


@lru_cache(maxsize=128)
def session_dates(day, length):
    cal = calendar(date.fromisoformat(day).year//10*10)
    return tuple(d.date().isoformat() for d in cal.sessions_window(day, -length))


def session_coverage(bars, sessions):
    first = bisect_left(bars, sessions[0], key=lambda b: b['date'])
    end = bisect_right(bars, sessions[-1], key=lambda b: b['date'])
    return {b['date']: b for b in bars[first:end]}


def history_request(missing, today, padding=2):
    """Request the missing interval, ending at its own last session, not today."""
    last = first = date.fromisoformat(missing[-1])
    # Nearby gaps share a request; don't pull a long, already-covered middle.
    for day in reversed(missing[:-1]):
        previous = date.fromisoformat(day)
        if (first-previous).days > HISTORY_SPAN_GAP:
            break
        first = previous
    duration = daily_history_duration((last-first).days+padding)
    if missing[-1] == today:
        end = calendar(last.year//10*10).session_close(last)+SETTLE
    else:
        end = datetime.combine(last+timedelta(days=1), datetime.min.time(), ZoneInfo('America/New_York'))
    return duration, end.astimezone(timezone.utc).strftime('%Y%m%d-%H:%M:%S')


def save_watchlist(c, owner, report, name, source):
    if report.get('coverage') != 'complete':
        raise ValueError('Rerun this scan with verified session coverage before saving a watchlist.')
    if source not in ('eligible', 'matched'):
        raise ValueError('Select matched or eligible symbols')
    if source == 'matched' and report['output'] == 'eligible':
        raise ValueError('Formation rules were not evaluated in this report')
    symbols = sorted({x['symbol'] for rows in report[source].values() for x in rows})
    if not symbols:
        raise ValueError('No symbols to save from these results')
    return s.put(c, owner, 'scan_watchlists', dict(name=name, source=source, symbols=symbols, scan_id=report['id'],
                 strategy=report['strategy'], grade=report['grade'], as_of=report['as_of'], session=report['session'],
                 coverage='complete', created=s.now()))


def merge_bars(old,new):
    rows={b['date']:b for b in old}; rows.update((b['date'],b) for b in new)
    return [rows[k] for k in sorted(rows)]


def validate_history(raw, validate, target):
    """Keep usable IBKR bars, but never use a malformed or disputed session."""
    try:
        return [b for b in validate(raw) if b['date'] <= target], 0
    except (ValueError, KeyError, TypeError):
        rows, seen, rejected = {}, set(), 0
        for item in raw:
            try:
                bar, = validate([item])
            except (ValueError, KeyError, TypeError):
                rejected += 1
                continue
            day = bar['date']
            if day > target:
                continue
            if day in seen:
                if day in rows and bar == rows[day]:
                    continue  # Identical duplicates carry the same observation.
                rows.pop(day, None)
                rejected += 1
            else:
                rows[day] = bar
            seen.add(day)
        return [rows[d] for d in sorted(rows)], rejected


class HistoryDispatch:
    """One adaptive admission window per Gateway; no worker waits to obtain a slot."""
    def __init__(self):
        self.lock = threading.RLock()
        self.generation = None
        self.active = {}  # request key -> (future, submitted time)
        self.symbols = set()  # At most one open historical query per contract.
        self.next_send = self.paused_until = 0.0
        self.limit = HISTORY_START
        self.rate = HISTORY_START_RATE
        self.good = 0
        self.draining = False

    def _slowdown(self, now, hard=False):
        if now >= self.paused_until and (hard or not self.draining):
            self.limit = max(HISTORY_MIN, self.limit//2 if hard else self.limit-2)
            self.rate = max(1, self.rate/2 if hard else self.rate-1)
        self.good = 0
        self.draining = bool(self.active)
        if hard:
            self.paused_until = max(self.paused_until, now+HISTORY_BACKOFF)

    def snapshot(self):
        with self.lock:
            now = time.monotonic()
            oldest = max((now-sent for _, sent in self.active.values()), default=0)
            return dict(active=len(self.active), limit=self.limit, rate=self.rate,
                        oldest_seconds=round(oldest, 1), backoff_seconds=round(max(0, self.paused_until-now), 1),
                        draining=self.draining or oldest >= HISTORY_SLOW_SECONDS)

    def poll_delay(self):
        with self.lock:
            if self.draining or len(self.active) >= self.limit:
                return .15
            return min(.15, max(.001, max(self.next_send, self.paused_until)-time.monotonic()))

    def busy(self, symbol):
        with self.lock:
            return symbol in self.symbols

    def submit(self, broker, symbol, duration, end):
        """Return a future only after admission, or None while the feed catches up."""
        key = (symbol, duration, end)
        with self.lock:
            if not broker.connected:
                return None
            generation = getattr(broker, 'generation', 0)
            if self.generation != generation:
                if self.active:
                    return None
                self.generation = generation
                self.limit, self.rate = HISTORY_START, HISTORY_START_RATE
                self.good, self.draining = 0, False
                self.next_send = self.paused_until = 0.0
            if key in self.active:
                return self.active[key][0]
            now = time.monotonic()
            if not self.draining and any(now-sent >= HISTORY_SLOW_SECONDS for _, sent in self.active.values()):
                self._slowdown(now)
            if self.draining and self.active:
                return None  # Stop launching new work; let the old requests finish.
            self.draining = False
            if symbol in self.symbols or len(self.active) >= self.limit or now < max(self.next_send, self.paused_until):
                return None
            self.next_send = now+1/min(self.rate, REQUESTS_PER_SECOND)
            task = HISTORY.submit(broker.history, symbol, duration=duration, end=end, timeout=HISTORY_REPLY_TIMEOUT)
            self.active[key] = task, now
            self.symbols.add(symbol)
            task.add_done_callback(lambda done: self._finished(key, done))
            return task

    def _finished(self, key, task):
        with self.lock:
            _, sent = self.active.pop(key)
            self.symbols.remove(key[0])
            now = time.monotonic()
            if task.cancelled():
                return
            error = task.exception()
            pressure = isinstance(error, HistoryError) and (error.pacing or error.timed_out)
            if pressure or now-sent >= HISTORY_SLOW_SECONDS:
                self._slowdown(now, hard=pressure)
            elif error is None and task.result() and now-sent < HISTORY_QUICK_SECONDS and not self.draining and now >= self.paused_until:
                self.good += 1
                if self.good >= self.limit:
                    self.limit = min(HISTORY_WORKERS, self.limit+1)
                    self.rate = min(REQUESTS_PER_SECOND, self.rate+1)
                    self.good = 0


DISPATCH_LOCK = threading.Lock()
DISPATCHERS = WeakKeyDictionary()


def history_dispatch(broker):
    with DISPATCH_LOCK:
        controller = DISPATCHERS.get(broker)
        if controller is None:
            controller = DISPATCHERS[broker] = HistoryDispatch()
        return controller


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
        except ValueError as e: update(state='error',message=str(e),candidates=[],match_count=0)
        except Exception:
            import traceback
            traceback.print_exc(); update(state='error',message='Scan stopped unexpectedly. No results were saved.',candidates=[],match_count=0)
    WORKERS.submit(run)
    return status(owner,id)


@dataclass
class Work:
    symbol: str
    profiles: tuple
    bars: list
    source: str
    context: bool = False
    stalls: int = 0
    downloaded: bool = False
    incremental: bool = False
    request: dict | None = None
    last_sent: float = 0
    padding: int = 2
    recovered: set = field(default_factory=set)
    retry_latest: bool = False


def run(owner, request, id, update, broker, validate, signal, deadline):
    started = time.monotonic()
    now = exchange_now()
    kind, strat, asof = (request[k] for k in ('universe', 'strategy', 'date'))
    today, target = now.date().isoformat(), last_session(asof, now).isoformat()
    is_latest = target == last_session(today, now).isoformat()
    profiles = [strat] if strat else list(r.MIN_BARS)
    grade, output = request.get('grade', 1), request.get('output', 'entries')
    variant, quality = request.get('cap_variant', 'tos'), request.get('quality', False)
    eligible_only = output == 'eligible'
    history_source = request.get('history_source', 'preferred')
    lookup = s.cached_broker_history if history_source == 'ibkr' else None

    def read_history(db, symbol):
        return (lookup(db, symbol) if lookup else s.market_history(db, owner, symbol)) or {}

    grades = {k: min(grade, len(r.GRADE_RULES[k])) for k in profiles}
    planned = {k: max(20 if quality else 1, r.history_bars(k, grades[k], eligible_only)) for k in profiles}
    filters = {k: ({} if k == 'cap' and variant == 'tos' and not eligible_only else r.SCREEN_FILTERS.get(k, {})) for k in profiles}
    gates = {k: max((row[0] for row in filters[k].values()), default=1) for k in profiles}
    modes = {k: ('us' if k in r.SCREEN_FILTERS else 'sp500') if kind == 'auto' else kind for k in profiles}
    stale_universe, membership, labels = [], {}, {}
    with s.db() as db:
        for mode in sorted(set(modes.values())):
            if mode in ('sp500', 'us'):
                members, label, stale = universes.members(mode)
                if stale: stale_universe.append(mode)
            elif mode == 'watchlist':
                members, label = [t['symbol'] for t in s.records(db, owner, 'watchlist')], 'My watchlist'
            elif mode.startswith('saved:'):
                item = s.get(db, owner, 'scan_watchlists', mode[6:])
                if not item: raise ValueError('Saved watchlist not found')
                members, label = item['symbols'], item['name']
            elif mode == 'imported':
                members = [row[0] for row in db.execute("SELECT id FROM records WHERE owner=? AND kind='history' AND json_extract(body,'$.source')='Imported CSV'", (owner,))]
                label = 'Imported OHLCV'
            else:
                members, label = request['symbols'], 'Custom tickers'
            if not members: raise ValueError(f'{label} has no tickers to scan.')
            membership[mode], labels[mode] = set(members), label
        spx = read_history(db, 'SPX')
        spy = read_history(db, 'SPY')
    keys = sorted(set().union(*membership.values()), key=lambda k: (k not in membership.get('sp500', ()), k))
    sessions = session_dates(target, max(200, *planned.values()))

    def exact(item, n):
        wanted = sessions[-n:]
        rows = session_coverage(item.get('bars', []), wanted)
        return [rows[d] for d in wanted] if all(d in rows for d in wanted) else []

    benchmark = exact(spx, BENCHMARK_BARS)
    benchmark_symbol = 'SPX' if benchmark else None
    if not benchmark:
        benchmark = exact(spy, BENCHMARK_BARS)
        benchmark_symbol = 'SPY' if benchmark else None
    regime = r.regime(exact(spx, 200) or exact(spy, 200))  # Optional trade metadata, not a gate.
    context_pending = not benchmark and not eligible_only and any(grades.get(k, 0) >= 3 for k in BENCHMARK_RULES)
    context_issue = 'SPX and SPY lack contiguous same-session benchmark history'
    context_request = context_provider_error = None
    matched, eligible = defaultdict(list), defaultdict(list)
    stats, sources = Counter(), Counter()
    checks = {k: dict(requested=len(membership[modes[k]]), checked=0, eligible=0, matches=0) for k in profiles}

    def strategy_checks():
        return {k: {**counts, 'unresolved': counts['requested']-counts['checked']} for k, counts in checks.items()}
    entries, blockers, deferred = [], [], []
    ready, delayed, pending, staged = deque(), [], {}, {}
    controller = history_dispatch(broker)
    rejected_parameters = {}  # Reuse an explicit validation rejection for the same parameters in this run.
    scope = dict(universe=kind, sources=labels, history_source=history_source,
                 symbols=keys if kind == 'custom' else None, strategy=strat or 'all')
    preview = deque(maxlen=12)
    last_progress, offline_since, last_flush = 0, None, time.monotonic()

    def progress(message, force=False):
        nonlocal last_progress
        t = time.monotonic()
        if t-last_progress < .2 and not force: return
        last_progress = t
        update(as_of=asof, session=target, scope=scope, total=len(keys), done=stats['done'], checked=stats['checked'],
               fetched=stats['fetched'], cached=stats['cached'], pending=len(pending), candidates=list(preview),
               history_requests=stats['history_requests'], history_retries=stats['history_retries'],
               history_timeouts=stats['history_timeouts'], ibkr_download=controller.snapshot(),
               match_count=stats['matches'], elapsed_seconds=round(t-started, 2), target_exceeded=t>=deadline, message=message)

    def coverage(work):
        depth = max([BENCHMARK_BARS if work.context else 1, *(planned[k] for k in work.profiles)])
        rows = session_coverage(work.bars, sessions[-depth:])
        metrics = r.liquidity([rows[d] for d in sessions[-20:]]) if quality and work.profiles and all(d in rows for d in sessions[-20:]) else None
        rejected = metrics is not None and not r.execution_quality(metrics)
        sides, needs = {}, {}
        for k in work.profiles:
            n = planned[k]
            if rejected:
                n = 20
            elif all(d in rows for d in sessions[-gates[k]:]):
                sides[k] = {side for side, (w, vol, floor) in filters[k].items()
                            if rows[target]['close'] > floor and sum(rows[d]['volume'] for d in sessions[-w:])/w > vol} if filters[k] else {'Long'}
                if not sides[k]: n = max(gates[k], 20 if quality else 1)
            needs[k] = n
        required = sessions[-max([BENCHMARK_BARS if work.context else 1, *needs.values()]):]
        return rows, metrics, sides, needs, tuple(d for d in required if d not in rows), rejected, required

    def evaluate(work, check):
        rows, metrics, sides, needs, missing, rejected, _ = check
        resolved = 0
        for k in work.profiles:
            # A missing old bar for a long-lookback rule must not hide a short
            # rule's match. It still blocks publishing the full scan.
            if missing and missing[-1] >= sessions[-needs[k]]:
                continue
            directions = sides.get(k, set())
            hits, context_missing = [], False
            if directions and not eligible_only:
                bars = [rows[d] for d in sessions[-planned[k]:]]
                for _, direction, rule, evidence in r.grade_matches(bars, [k], grades[k], benchmark, variant):
                    if direction not in directions or any(e['passed'] is False for e in evidence): continue
                    if any(e['passed'] is None for e in evidence):
                        context_missing = True
                        continue
                    scan = dict(grade=grades[k], evidence=evidence, ruleset=r.RULESET, history_source=work.source,
                                variant=variant if k == 'cap' else 'daily', quality=metrics)
                    hits.append((direction, rule, scan))
            if context_missing:
                blockers.append(dict(symbol=work.symbol, strategies=[k], missing_sessions=0, first_session=target,
                                     last_session=target, reason=context_issue, source=work.source,
                                     request=context_request, provider_error=context_provider_error))
            else:
                resolved += 1
                checks[k]['checked'] += 1
            if directions:
                eligible[k].append(dict(symbol=work.symbol, sides=sorted(directions)))
                checks[k]['eligible'] += 1
            for direction, rule, scan in hits:
                matched[k].append(dict(symbol=work.symbol, side=direction, date=target, rule=rule, scan=scan))
                checks[k]['matches'] += 1
                stats['matches'] += 1
                preview.appendleft(dict(symbol=work.symbol, strategy=k, side=direction, date=target))
                if output == 'entries':
                    entries.append((work.symbol, k, direction, target, rows[target]['close'], rule, work.source, regime, scan))
        if rejected:
            stats['quality_rejected'] += 1
        if resolved == len(work.profiles):
            stats['checked'] += 1
            sources[work.source] += 1

    def finish(work, check, problem='', provider_error=None):
        nonlocal benchmark, benchmark_symbol, context_pending, context_issue, context_request, context_provider_error
        if work.context:
            benchmark = exact({'bars': work.bars}, BENCHMARK_BARS)
            if benchmark: benchmark_symbol = 'SPY'
            elif problem:
                context_issue = 'Required benchmark unavailable (SPX or SPY); SPY: '+problem
                context_request, context_provider_error = work.request, provider_error
            context_pending = False
            for waiting, data in deferred: evaluate(waiting, data)
            deferred.clear()
            if work.profiles:
                work.context = False
                check = coverage(work)
        if not work.profiles: return
        stats['done'] += 1
        _, _, _, needs, missing, _, _ = check
        if missing:
            affected = [k for k, n in needs.items() if missing[-1] >= sessions[-n]]
            blockers.append(dict(symbol=work.symbol, strategies=affected, missing_sessions=len(missing),
                                 first_session=missing[0], last_session=missing[-1], sample_sessions=list(missing[-8:]),
                                 reason=problem, source=work.source, request=work.request, provider_error=provider_error))
        elif work.downloaded:
            stats['fetched'] += 1
            stats['incremental'] += work.incremental
        else:
            stats['cached'] += 1
            stats['broker_cache_reused'] += work.source == BROKER_SOURCE
        if context_pending and BENCHMARK_RULES.intersection(work.profiles): deferred.append((work, check))
        else: evaluate(work, check)

    def accept(work):
        check = coverage(work)
        missing, required = check[-3], check[-1]
        if not missing: finish(work, check)
        elif work.source not in (BROKER_SOURCE, 'No history'):
            finish(work, check, 'Private data is missing required sessions; replace or extend the CSV')
        elif not request['fetch']:
            finish(work, check, 'Cached bars are missing and IBKR fetch is disabled')
        elif not broker.connected and not getattr(broker, 'enabled', False):
            finish(work, check, 'IB Gateway/TWS is not connected')
        else:
            work.incremental = (missing[0], missing[-1]) != (required[0], required[-1])
            ready.append((work, check))

    def flush():
        nonlocal last_flush
        if not staged: return
        with s.db() as db:
            db.execute('BEGIN IMMEDIATE')
            for key, bars in staged.items():
                stored = s.cached_broker_history(db, key) or {}
                s.put_broker_history(db, key, dict(source=BROKER_SOURCE, updated=s.now(), bars=merge_bars(stored.get('bars', []), bars)))
        staged.clear()
        last_flush = time.monotonic()

    def dispatch():
        now = time.monotonic()
        while delayed and delayed[0][0] <= now:
            _, _, work, check = heappop(delayed)
            ready.appendleft((work, check))
        # One pass is normally enough. A contract already in flight under a
        # different window shouldn't hold up other contracts in this scan.
        for _ in range(len(ready)):
            if not broker.connected: break
            work, check = ready[0]
            duration, end = history_request(check[-3], today, padding=work.padding)
            if work.retry_latest and check[-3][-1] == target:
                end = None  # IBKR's documented 'up to now' form; coverage still pins target.
            params = dict(duration=duration, end_utc=end)
            if (error := rejected_parameters.get((duration, end))) is not None:
                ready.popleft()
                work.request = params
                finish(work, check, str(error), dict(code=error.code, detail=error.detail))
                continue
            if work.request == params and now-work.last_sent < HISTORY_IDENTICAL_DELAY:
                ready.popleft()
                heappush(delayed, (work.last_sent+HISTORY_IDENTICAL_DELAY, work.symbol, work, check))
                continue
            task = controller.submit(broker, work.symbol, duration, end)
            if task is None:
                if not controller.busy(work.symbol): break
                ready.rotate(-1)
                continue
            ready.popleft()
            stats['history_requests'] += 1
            stats['history_retries'] += work.request is not None
            work.request, work.last_sent = params, now
            pending[task] = work, check

    def collect(future, work, check):
        previous = check[-3]
        retry, issue, provider_error = True, 'IBKR returned no bars for the requested sessions', None
        try_latest = is_latest and previous[-1] == target and not work.retry_latest
        try:
            raw = future.result() or []
        except HistoryError as error:
            retry, issue = error.retryable, str(error)
            stats['history_timeouts'] += error.timed_out
            provider_error = dict(code=error.code, detail=error.detail)
            if try_latest and error.no_data:
                work.retry_latest, retry = True, True
            if error.detail and (error.code in (336, 337, 343) or 'must be made in years' in error.detail.lower()):
                rejected_parameters[(work.request['duration'], work.request['end_utc'])] = error
        else:
            bars, invalid = validate_history(raw, validate, target)
            if invalid:
                stats['invalid_ibkr_bars'] += invalid
            if bars:
                work.source, work.downloaded = BROKER_SOURCE, True
                work.bars = merge_bars(work.bars, bars)
                staged[work.symbol] = merge_bars(staged.get(work.symbol, []), bars)
                check = coverage(work)
                if not check[-3]: finish(work, check); return
                issue = 'IBKR returned stale or truncated history; required sessions are still missing'
            if invalid:
                issue = 'IBKR returned invalid daily bars and required sessions are still missing'
            if check[-3] == previous:
                work.padding += 2  # Widen only after a no-progress reply, not on a timeout.
                if try_latest:
                    work.retry_latest = True
        recovered = set(previous).difference(check[-3], work.recovered)
        work.recovered.update(recovered)
        progressed = bool(recovered)
        work.stalls = 0 if progressed else work.stalls+1
        if progressed:
            work.padding = 2
        if retry and work.stalls < MAX_STALLED_ATTEMPTS:
            after = time.monotonic()+(RETRY_DELAY*2**(work.stalls-1) if work.stalls else 0)
            heappush(delayed, (after, work.symbol, work, check))
        else:
            stats['broker_failures'] += 1
            finish(work, check, issue, provider_error)

    def ticker(symbol, item, context=False):
        return Work(symbol, tuple(k for k in profiles if symbol in membership[modes[k]]),
                    item.get('bars', []), item.get('source', 'No history'), context)

    progress('Checking exchange sessions and fetching missing bars…', True)
    preloaded_spy = context_pending
    if preloaded_spy: accept(ticker('SPY', spy, True))
    next_key = 0
    with s.db() as db:
        while next_key < len(keys) or ready or delayed or pending:
            for _ in range(32):
                if next_key >= len(keys): break
                key = keys[next_key]; next_key += 1
                if key == 'SPY' and preloaded_spy: continue
                accept(ticker(key, read_history(db, key)))
                if len(pending) < HISTORY_WORKERS and broker.connected: dispatch()
            for task in [f for f in pending if f.done()]: collect(task, *pending.pop(task))
            if len(staged) >= 32 or time.monotonic()-last_flush >= 2: flush()
            dispatch()
            if (ready or delayed) and not broker.connected:
                offline_since = offline_since or time.monotonic()
                if time.monotonic()-offline_since >= RECONNECT_SECONDS:
                    while delayed:
                        _, _, work, check = heappop(delayed)
                        ready.append((work, check))
                    while ready: finish(*ready.popleft(), 'IB Gateway/TWS did not reconnect; retry when it is online')
            else:
                offline_since = None
            pressure = controller.snapshot() if ready or pending or delayed else {}
            message = ('Waiting for IBKR to reconnect…' if offline_since else
                       'IBKR is responding slowly; letting open requests finish…' if pressure.get('draining') else
                       'Waiting before sending more requests to IBKR…' if pressure.get('backoff_seconds') else
                       'Checking exchange sessions and fetching missing bars…')
            progress(message)
            if next_key == len(keys):
                pause = controller.poll_delay() if ready and broker.connected else .15
                if delayed:
                    pause = min(pause, max(.001, delayed[0][0]-time.monotonic()))
                if pending: wait(pending, timeout=pause, return_when=FIRST_COMPLETED)
                elif ready or delayed: time.sleep(pause)
    flush()
    elapsed = round(time.monotonic()-started, 2)
    if blockers or stats['checked'] != len(keys):
        affected = sorted({b['symbol'] for b in blockers})
        reasons = Counter(b['reason'] for b in blockers).most_common(1)
        common = f' Main blocker: {reasons[0][0]}.' if reasons else ''
        message = (f'{stats["checked"]}/{len(keys)} tickers fully evaluated for {target}; {len(affected)} unresolved. '
                   f'{stats["matches"]} rule matches verified individually.{common} No completed scan saved; valid downloads are retained.')
        diagnostic = dict(id=id, state='error', code='coverage_incomplete', message=message, scope=scope,
                          as_of=asof, session=target, total=len(keys), checked=stats['checked'], done=stats['done'],
                          blockers=blockers, candidates=[], match_count=stats['matches'], verified_matches=dict(matched),
                          strategy_checks=strategy_checks(), output=output, quality_policy=quality, pending=0,
                          elapsed_seconds=elapsed, history_requests=stats['history_requests'], history_retries=stats['history_retries'],
                          history_timeouts=stats['history_timeouts'], invalid_ibkr_bars=stats['invalid_ibkr_bars'])
        with s.db() as db:
            s.put(db, owner, 'scan_diagnostics', {**diagnostic, 'job_id': id}, 'latest')
        update(**diagnostic)
        return
    progress('Saving verified results…', True)
    with s.db() as db:
        db.execute('BEGIN IMMEDIATE')
        db.execute("DELETE FROM records WHERE owner=? AND kind='scan_diagnostics'", (owner,))
        signals = [signal(db, owner, *row) for row in entries]
        report = s.put(db, owner, 'scan_runs', dict(
            coverage='complete', as_of=asof, session=target, calendar='XNYS', universe=kind, sources=labels, stale_universes=stale_universe,
            scan_symbols=scope['symbols'], history_source=history_source, invalid_ibkr_bars=stats['invalid_ibkr_bars'],
            strategy=strat or 'all', requested=len(keys), checked=stats['checked'], matches=stats['matches'], matched=dict(matched),
            grade=grade, grades=grades, output=output, cap_variant=variant, ruleset=r.RULESET, history_bars=planned, quality_policy=quality,
            quality_rejected=stats['quality_rejected'], strategy_checks=strategy_checks(), data_sources=dict(sources), benchmark=benchmark_symbol, broker_failures=stats['broker_failures'],
            eligible={k: sorted(eligible[k], key=lambda x: x['symbol']) for k in profiles}, signal_ids=[t['id'] for t in signals],
            created=s.now(), target_exceeded=time.monotonic()>=deadline, fetched=stats['fetched'], cached=stats['cached'],
            broker_cache_reused=stats['broker_cache_reused'], incremental=stats['incremental'], history_requests=stats['history_requests'],
            history_retries=stats['history_retries'], history_timeouts=stats['history_timeouts'],
            elapsed_seconds=elapsed), id)
        if output != 'entries' and (eligible if eligible_only else matched):
            saved = save_watchlist(db, owner, report, request.get('watchlist_name') or f'{strat or "All strategies"} · {target}',
                                  'eligible' if eligible_only else 'matched')
            report = s.put(db, owner, 'scan_runs', {**report, 'watchlist_id': saved['id']}, id)
    update(state='done', report=report, message='Scan complete.', pending=0)
