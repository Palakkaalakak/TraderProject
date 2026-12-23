"""Local IBKR Fundamentals Explorer sync, following VMI's browser sign-in flow."""
from concurrent.futures import ThreadPoolExecutor
import math
import threading
import time

import storage as s

SITE = 'https://ndcdyn.interactivebrokers.com'
LOGIN = SITE + '/sso/Login?forwardTo=22&RL=1&ip2loc=US'
BASE = SITE + '/tws.proxy/fundamentals/'
LOCK = threading.Lock()
POOL = ThreadPoolExecutor(max_workers=1, thread_name_prefix='fundamentals')
JOBS = {}
CACHE_SECONDS = 86400


def get(c, owner, symbol):
    record = s.get(c, owner, 'fundamentals', symbol)
    return {'symbol': symbol, 'record': record,
            'stale': not record or time.time()-record['fetched_at'] >= CACHE_SECONDS}


def status(owner, symbol):
    with LOCK:
        return JOBS.get((owner, symbol), {}).copy()


def start(owner, symbol, broker):
    key = (owner, symbol)
    with LOCK:
        if JOBS.get(key, {}).get('state') == 'running': return JOBS[key].copy()
        if any(job['state']=='running' for job in JOBS.values()):
            raise ValueError('Finish the open fundamentals refresh first.')
        JOBS.clear()
        JOBS[key] = dict(state='running', message='Resolving the ticker through IB Gateway or TWS…')
        first = JOBS[key].copy()

    def update(message, state='running'):
        with LOCK: JOBS[key] = dict(state=state, message=message)

    def work():
        try:
            with s.db() as c: saved = s.get(c, owner, 'fundamentals_contract', symbol)
            cid = saved['conid'] if saved else broker.fundamentals_conid(symbol)
            with s.db() as c: s.put(c, owner, 'fundamentals_contract', {'conid': cid}, symbol)
            payload = browser_fetch(cid, update)
            with s.db() as c:
                s.put(c, owner, 'fundamentals', {**payload, 'source':'IBKR Fundamentals Explorer',
                    'conid':cid, 'fetched_at':time.time(), 'updated':s.now()}, symbol)
            update('Fundamentals saved.', 'done')
        except ValueError as exc:
            update(str(exc), 'error')
        except Exception:
            update('Fundamentals refresh failed. The previous snapshot was kept.', 'error')

    POOL.submit(work)
    return first


def estimates(rows, cid):
    out = {}
    for row in rows:
        if not isinstance(row, dict) or str(row.get('conid')) != str(cid): continue
        name = row.get('field_name')
        if name not in ('LONG_TERM_GROWTH','BETA'): continue
        try: value = float(str(row.get('display_value')).strip().replace(',', '').rstrip('%'))
        except ValueError: continue
        if math.isfinite(value): out['eps_growth_5y' if name=='LONG_TERM_GROWTH' else 'beta'] = value/100 if name=='LONG_TERM_GROWTH' else value
    return out


def browser_fetch(cid, update):
    try:
        from playwright.sync_api import sync_playwright, Error
    except ImportError:
        raise ValueError('Playwright is missing. Run the TraderLab Update launcher.') from None
    with sync_playwright() as pw:
        for channel in ('msedge','chrome',None):
            try:
                browser = pw.chromium.launch(headless=False, **({'channel':channel} if channel else {}))
                break
            except Error: continue
        else:
            raise ValueError('No desktop browser could start. Install Edge or Chrome, or run python -m playwright install chromium in the TraderLab environment.')
        try:
            ctx = browser.new_context()
            page = ctx.new_page()
            page.goto(LOGIN, wait_until='domcontentloaded', timeout=30000)
            update('Sign in with your IBKR PAPER username in the browser window. TraderLab does not collect your password.')

            def read(path, params, timeout=12000):
                # Only these fixed, read-only Fundamentals Explorer endpoints are used.
                response = ctx.request.get(BASE+path, params=params, timeout=timeout, max_redirects=0)
                try:
                    if response.status != 200: return None
                    try: return response.json()
                    except ValueError: return None
                finally:
                    response.dispose()

            deadline = time.monotonic()+600
            while not page.is_closed() and time.monotonic()<deadline:
                probe = read('data_list', {'conids':'265598','field_names':'BETA'}, timeout=5000)
                if isinstance(probe, list): break
                time.sleep(2)
            else:
                raise ValueError('The IBKR sign-in window closed or sign-in timed out. Retry the refresh.')
            update('Signed in. Downloading read-only fundamentals…')
            analyst = read('data_list', {'conids':str(cid),'field_names':'LONG_TERM_GROWTH,BETA'})
            data = estimates(analyst if isinstance(analyst,list) else [], cid)
            statements = {}
            for period in ('annual','quarterly'):
                for kind in ('income','balance','cash'):
                    payload = read(f'financials/{cid}', {'annual':str(period=='annual').lower(),'type':kind})
                    table = payload.get('table') if isinstance(payload,dict) else None
                    if isinstance(table,dict) and isinstance(table.get('rows'),list) and isinstance(table.get('columns'),list) and table['rows'] and table['columns']:
                        statements.setdefault(period,{})[kind] = {**table, 'generalInfo':payload.get('generalInfo')}
            if not statements and not data:
                raise ValueError('IBKR returned no usable fundamentals. Check entitlement or sign in again.')
            return dict(estimates=data, statements=statements,
                        missing_statements=[f'{period} {kind}' for period in ('annual','quarterly')
                            for kind in ('income','balance','cash') if kind not in statements.get(period,{})])
        except Error:
            raise ValueError('IBKR browser connection was interrupted. Retry the refresh.') from None
        finally:
            browser.close()
