"""TraderLab local web service. Run with Python 3.11+; IBKR integration is optional."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
import csv
from datetime import date
from http.cookies import SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import math
import os
import re
import sqlite3
import threading
import time
from statistics import mean
from urllib.parse import urlsplit, parse_qs

import research as r
import storage as s
from broker import MarketGateway
import github_workspace as gh

CAT={x[0]:{'key':x[0],'name':x[1],'source':x[2],'rule':x[3],'version':'1.0','screen':not x[3].startswith('Manual:')} for x in r.CATALOG}
BROKER=MarketGateway()
POOL=ThreadPoolExecutor(max_workers=4)
ATTEMPTS={}; AUTH_LOCK=threading.Lock()


def text(value,limit=500): return str(value or '').strip()[:limit]
def symbol(value):
    value=text(value,32).upper()
    if not re.fullmatch(r'[A-Z][A-Z0-9.-]{0,11}',value): raise ValueError('Enter a valid US ticker')
    return value

def number(value,low=0,high=1e9):
    try: v=float(value)
    except (TypeError,ValueError): raise ValueError('A numeric value is missing or invalid') from None
    if not math.isfinite(v) or not low<=v<=high: raise ValueError(f'Number must be between {low:g} and {high:g}')
    return v

def integer(value,low,high):
    v=number(value,low,high)
    if v!=int(v): raise ValueError('Enter a whole number')
    return int(v)

def iso(value): return date.fromisoformat(str(value)).isoformat()
def side(value):
    if value not in ('Long','Short'): raise ValueError('Choose Long or Short')
    return 1 if value=='Long' else -1

def candles(rows):
    by={}
    for item in rows:
        b={'date':iso(item['date']),**{k:number(item[k],0 if k=='volume' else .000001,1e13) for k in ('open','high','low','close','volume')}}
        if not b['low']<=min(b['open'],b['close'])<=max(b['open'],b['close'])<=b['high']: raise ValueError('Invalid candle range on '+b['date'])
        if b['date'] in by: raise ValueError('Duplicate candle date '+b['date'])
        by[b['date']]=b
    return [by[k] for k in sorted(by)]

def history(c,owner,sym):
    item=s.get(c,owner,'history',sym)
    return (item['bars'],item['source']) if item else ([], 'No history')

def versions(c,owner): return list(CAT.values())+s.records(c,owner,'versions')

def make_signal(c,owner,sym,key,direction,day,price,rule,source,regime):
    id=f'{key}:{sym}:{direction}:{day}'
    return s.get(c,owner,'signals',id) or s.put(c,owner,'signals',dict(symbol=sym,strategy=key,name=CAT[key]['name'],version='1.0',side=direction,date=day,price=price,rule=rule,source=source,regime=regime,status='Review',note=''),id)

def portfolios(c,owner):
    default=s.get(c,owner,'portfolios','default') or {'id':'default','name':'Main portfolio','capital':100000}
    return [default]+[p for p in s.records(c,owner,'portfolios') if p['id']!='default']


def active_portfolio(c,owner,key):
    row=next((p for p in portfolios(c,owner) if p['id']==(key or 'default')),None)
    if not row: raise LookupError('Portfolio not found in this workspace')
    return row


def dashboard(c,owner,key):
    portfolio=active_portfolio(c,owner,key); capital=portfolio['capital']
    trades=s.ledger(c,owner,'trades',key); signals=s.records(c,owner,'signals'); out=[t for t in trades if t['status']=='Closed']; ordered=sorted(out,key=lambda t:t['exit_date']); eq=[capital]
    for t in ordered: eq.append(round(eq[-1]+t['pnl'],2))
    wins=sum(t['pnl']>0 for t in out)
    open_trades=[t for t in trades if t['status']=='Open']
    exposure=sum(abs(t['entry']*t['qty']) for t in open_trades)
    risks=sum(abs(t['entry']-t['stop'])*t['qty'] for t in open_trades)
    benchmark,_=history(c,owner,'SPY')
    return dict(equity=round(eq[-1],2),capital=capital,curve=eq,portfolio=portfolio,dates=['Starting balance']+[t['exit_date'] for t in ordered],pnl=round(eq[-1]-capital,2),win=round(100*wins/len(out),1) if out else None,closed=len(out),open=len(open_trades),risk=round(risks,2),exposure=round(exposure,2),signals=signals[:80],regime=r.regime(benchmark),strategies=sum(t['screen'] for t in CAT.values()),option_books=len(s.ledger(c,owner,'option',key)),broker=BROKER.status,connected=BROKER.connected)

def prepare(c,owner,key,data,backfill=False):
    sym=symbol(data.get('symbol')); direction=data.get('side'); sign=side(direction)
    entry,stop,target=(number(data.get(k),.000001) for k in ('entry','stop','target'))
    if not sign*(entry-stop)>0 or not sign*(target-entry)>0: raise ValueError('Stop and target must sit on opposite, correct sides of entry')
    risk=number(data.get('risk_pct',1),.01,10); lev=number(data.get('buying_power',1),1,4)
    metrics=dashboard(c,owner,key); equity=max(0,metrics['equity'])
    slip=number(data.get('slippage_bps',2),0,1000)/10000
    bid=number(data.get('bid') or entry,.000001); ask=number(data.get('ask') or entry,.000001)
    if bid>ask: raise ValueError('Bid cannot exceed ask')
    fill=entry if backfill else round((ask if sign==1 else bid)*(1+sign*slip),6)
    if sign*(fill-stop)<=0 or sign*(target-fill)<=0: raise ValueError('Simulated fill would be beyond the stop or target')
    unit=abs(fill-stop); fees=number(data.get('fees') or 0,0,100000)
    size=min(math.floor(max(0,equity*risk/100-fees)/unit),math.floor(max(0,equity*lev-metrics['exposure']-fees)/fill))
    requested=integer(data['qty'],1,10000000) if data.get('qty') else size
    liquidity=integer(data['liquidity'],0,10000000) if data.get('liquidity') not in ('',None) else requested
    qty=min(requested,liquidity) if not backfill else requested
    when=iso(data.get('date') or s.day())
    if when>s.day() or (not backfill and when!=s.day()): raise ValueError('Only admins can backfill past dates; future entries are not supported')
    strategy=text(data.get('strategy'),50) or 'manual'; version=text(data.get('version'),24) or '1.0'
    if strategy!='manual' and not any(v['key']==strategy and v['version']==version for v in versions(c,owner)): raise ValueError('Unknown strategy version')
    spy,_=history(c,owner,'SPY')
    return dict(symbol=sym,side=direction,strategy=strategy,version=version,portfolio=key,entry=fill,planned=entry,stop=stop,target=target,qty=qty,requested=requested,recommended=size,fees=fees,status='Open',date=when,source='Admin backfill' if backfill else 'Paper simulation',note=text(data.get('note')),risk_pct=risk,buying_power=lev,sector=text(data.get('sector'),45) or r.SECTORS.get(sym,'Unknown'),regime=r.regime([b for b in spy if b['date']<when]),assumptions=dict(bid=bid,ask=ask,slippage_bps=slip*10000,liquidity=liquidity),created=s.now())

def optimize(c,owner,portfolio,data):
    key=text(data.get('strategy'),50); ver=text(data.get('version'),24) or '1.0'; hold=integer(data.get('hold',10),2,60); cost=number(data.get('cost_bps',5),0,1000); delta=number(data.get('delta',10),1,80)/100
    capital=number(data.get('capital',100000),100,100000000); margin_risk=number(data.get('margin_risk',1),.01,10); margin_rate=number(data.get('margin_rate',7),0,100); borrow_rate=number(data.get('borrow_rate',3),0,100)
    selected=[]; missing=0
    for t in s.ledger(c,owner,'trades',portfolio):
        if t['status']!='Closed' or (key and (t['strategy']!=key or t['version']!=ver)): continue
        bars,source=history(c,owner,t['symbol']); bars=[b for b in bars if b['date']>t['date']][:hold]
        if len(bars)!=hold: missing+=1; continue
        risk=abs(t['entry']-t['stop']); sign=side(t['side']); distance=abs(t['target']-t['entry']); entry=t['entry']
        if not risk: continue
        outcomes=[r.bracket(bars,sign,entry,t['stop'],entry+sign*distance*k,entry*cost/10000+(t['fees']+t.get('exit_fees',0))/t['qty'],hold) for k in (1-delta,1,1+delta)]
        selected.append(dict(id=t['id'],date=t['date'],end=bars[-1]['date'],regime=t['regime'],values=[x['pnl']/risk for x in outcomes],source=source,entry=entry,risk=risk,side=sign,pnl=outcomes[1]['pnl'],bars=outcomes[1]['bars']))
    if not selected: raise ValueError('No eligible closed trades with a complete bar window. Import history for the traded tickers.')
    selected.sort(key=lambda t:t['date']); days=sorted({x['date'] for x in selected}); windows=[]
    def stats(rows,i):
        return dict(n=len(rows),avg=round(mean(x['values'][i] for x in rows),3),win=round(100*sum(x['values'][i]>0 for x in rows)/len(rows),1)) if rows else dict(n=0,avg=None,win=None)
    for start in range(max(2,len(days)//2),len(days),max(1,len(days)//5)):
        end=min(len(days),start+max(1,len(days)//5)); train=[x for x in selected if x['end']<days[start]]; test=[x for x in selected if x['date'] in days[start:end]]
        if len(train)<3 or not test: continue
        best=max((1,0,2),key=lambda j:stats(train,j)['avg']); windows.append(dict(start=days[start],end=days[end-1],choice=best,train=stats(train,best),test=stats(test,best),baseline=stats(test,1)))
    return s.put(c,owner,'experiments',dict(name=text(data.get('name'),80) or 'Take-profit sensitivity',strategy=key or 'All equity strategies',version=ver,hold=hold,cost=cost,delta=delta,created=s.now(),missing=missing,portfolio=portfolio,samples=selected,windows=windows,margin=dict(capital=capital,risk_pct=margin_risk,apr=margin_rate,short_apr=borrow_rate,rows=r.margin_scenarios(selected,capital,margin_risk,margin_rate,borrow_rate)),results=[stats(selected,i) for i in range(3)],regimes={g:stats([x for x in selected if x['regime']==g],1) for g in sorted({x['regime'] for x in selected})}))

class Web(BaseHTTPRequestHandler):
    server_version='TraderLab'
    def cookie(self):
        try:
            jar=SimpleCookie(self.headers.get('Cookie','')); return jar['trader'].value if 'trader' in jar else ''
        except Exception: return ''

    def reply(self,status,body,kind='application/json',cookie=None,filename=None):
        if kind=='application/json': body=json.dumps(body,allow_nan=False).encode()
        self.send_response(status); self.send_header('Content-Type',kind); self.send_header('Content-Length',str(len(body)))
        self.send_header('Cache-Control','no-store'); self.send_header('X-Content-Type-Options','nosniff'); self.send_header('Referrer-Policy','same-origin')
        self.send_header('Content-Security-Policy',"default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'; base-uri 'none'")
        if cookie is not None: self.send_header('Set-Cookie',f'trader={cookie}; Path=/; HttpOnly; SameSite=Lax; Max-Age={1209600 if cookie else 0}'+('; Secure' if os.getenv('TRADER_SECURE_COOKIE')=='1' else ''))
        if filename: self.send_header('Content-Disposition',f'attachment; filename="{filename}"')
        self.end_headers()
        try: self.wfile.write(body)
        except (BrokenPipeError,ConnectionResetError): pass

    def local_setup(self):
        host=self.headers.get('Host','').split(':')[0].lower()
        return (os.getenv('TRADER_LOCAL_SETUP','1')=='1' and self.client_address[0]=='127.0.0.1' and host in ('127.0.0.1','localhost')
                and not any(self.headers.get(h) for h in ('Forwarded','X-Forwarded-For','X-Forwarded-Host')))

    def session_info(self,who=None):
        return {'name':who[0] if who else None,'admin':bool(who and who[1]),'setup_available':self.local_setup(),
                'github_configured':gh.config_path().exists(),'github_required':os.getenv('TRADER_GITHUB_REQUIRED')=='1'}

    def do_GET(self): self.dispatch(False)
    def do_POST(self): self.dispatch(True)

    def dispatch(self,post):
        path=urlsplit(self.path); route=path.path; q={k:v[0] for k,v in parse_qs(path.query).items()}
        if not route.startswith('/api/'):
            files={'/':('index.html','text/html; charset=utf-8'),'/app.js':('app.js','text/javascript; charset=utf-8'),'/style.css':('style.css','text/css; charset=utf-8'),'/icon.svg':('icon.svg','image/svg+xml')}
            if post or route not in files: return self.reply(404,{'error':'Not found'})
            name,kind=files[route]; return self.reply(200,(s.ROOT/'static'/name).read_bytes(),kind)
        try:
            data={}
            if post:
                # A same-origin custom header requires a CORS preflight from other origins; no CORS is enabled.
                if self.headers.get('X-Trader-Request')!='1' or self.headers.get_content_type()!='application/json': return self.reply(403,{'error':'Same-origin JSON request required'})
                size=integer(self.headers.get('Content-Length','0'),1,6_000_000)
                data=json.loads(self.rfile.read(size));
                if not isinstance(data,dict): raise ValueError('Expected a JSON object')
            token=self.cookie()
            with s.db() as c:
                who=s.session(c,token)
                if post and route in ('/api/login','/api/signup','/api/logout'):
                    user,new=self.auth(c,route,data,token); c.commit(); return self.reply(200,user,cookie=new)
                if route=='/api/session' and not post:
                    return self.reply(200,self.session_info(who))
                if route=='/api/github-setup' and post:
                    if not self.local_setup(): raise PermissionError('Use the launcher and open localhost to configure GitHub.')
                    result=gh.setup(c,text(data.get('token'),255),text(data.get('key'),160),str(data.get('first','')),str(data.get('second','')),data.get('mode'))
                    c.commit()
                    return self.reply(200,result)

                if not who: return self.reply(401,{'error':'Sign in to open a workspace'})
                result=self.api(c,*who,route,data if post else q,post)
                c.commit()
            if isinstance(result,tuple): return self.reply(200,*result)
            self.reply(200,result)
        except PermissionError as e: self.reply(403,{'error':str(e)})
        except LookupError as e: self.reply(404,{'error':str(e)})
        except (ValueError,TypeError,OverflowError,sqlite3.IntegrityError) as e: self.reply(400,{'error':str(e) or 'Invalid request'})
        except Exception:
            import traceback
            traceback.print_exc(); self.reply(500,{'error':'Request could not be completed'})

    def auth(self,c,route,data,token):
        if route=='/api/logout':
            if token: c.execute('DELETE FROM sessions WHERE token=?',(s.token_digest(token),))
            return self.session_info(),''
        ip=self.client_address[0]; now=time.monotonic()
        with AUTH_LOCK:
            if len(ATTEMPTS)>=500: ATTEMPTS.clear()
            hits=ATTEMPTS[ip]=[t for t in ATTEMPTS.get(ip,[]) if now-t<60]
            if len(hits)>=20: raise PermissionError('Too many account attempts. Wait one minute.')
            hits.append(now)
        name=text(data.get('name'),128).lower(); password=str(data.get('password','')); second=str(data.get('second',''))
        if not s.NAME.fullmatch(name) or not 1<=len(password)<=128 or len(second)>128: raise ValueError('Enter a valid username and password')
        signup=route=='/api/signup'
        if os.getenv('TRADER_GITHUB_REQUIRED')=='1' and not gh.config_path().exists():
            raise PermissionError('Set up the GitHub workspace on localhost before signing in or registering.')
        if signup:
            closed=c.execute("SELECT value FROM settings WHERE key='signup_closed'").fetchone()
            if (closed and closed[0]=='1') or os.getenv('TRADER_SIGNUP','1')!='1': raise PermissionError('Registration is closed')
            if len(password)<12 or name=='admin': raise ValueError('Use a non-reserved username and a password of at least 12 characters')
            capital=round(number(data.get('capital',100000),1,100000000),2)
            c.execute('INSERT INTO accounts(name,password) VALUES(?,?)',(name,s.password_hash(password)))
            s.put(c,name,'portfolios',{'name':'Main portfolio','capital':capital,'created':s.now()},'default')
        row=c.execute('SELECT * FROM accounts WHERE name=?',(name,)).fetchone()
        ok=s.verify(row['password'] if row else s.DUMMY,password)
        if not row or not ok or row['disabled'] or (row['admin'] and not s.verify(row['second'],second)): raise PermissionError('Invalid credentials or disabled account')
        if token: c.execute('DELETE FROM sessions WHERE token=?',(s.token_digest(token),))
        new=s.make_session(c,name); return self.session_info((name,bool(row['admin']))),new

    def api(self,c,owner,admin,path,d,post):
        route=path.removeprefix('/api/')
        portfolio=active_portfolio(c,owner,d.get('portfolio'))['id'] if route in ('dashboard','trades','option','experiments','review','portfolio','export','size','trade','close','experiment','lifecycle') else 'default'
        if not post:
            if route=='dashboard': return dashboard(c,owner,portfolio)
            if route=='portfolios': return portfolios(c,owner)
            if route in ('trades','experiments','option'): return s.ledger(c,owner,route,portfolio)
            if route=='strategies': return versions(c,owner)
            if route in ('signals','watchlist','scan_runs'): return s.records(c,owner,route)
            if route=='history':
                sym=symbol(d.get('symbol')); bars,source=history(c,owner,sym); return dict(symbol=sym,bars=bars,source=source)
            if route=='chain':
                sym=symbol(d.get('symbol')); expiry=text(d.get('expiry'),10).replace('-','')
                if expiry and not re.fullmatch(r'\d{8}',expiry): raise ValueError('Invalid expiration')
                return BROKER.chain(sym,expiry)
            if route=='review':
                follow=integer(d.get('follow',5),1,45); out=[]
                for t in s.ledger(c,owner,'trades',portfolio):
                    if t['status']=='Closed':
                        bars,source=history(c,owner,t['symbol']); out.append({**t,'metrics':r.excursions(bars,t['entry'],side(t['side']),t['date'],t['exit_date'],follow,exit_price=t['exit']),'history_source':source})
                missed=[]
                for t in s.records(c,owner,'signals'):
                    if t['status']=='Missed':
                        bars,source=history(c,owner,t['symbol']); m=r.excursions(bars,t['price'],side(t['side']),t['date'],t['date'],follow); last=m['follow'][-1]['close'] if m['follow'] else None
                        missed.append({**t,'metrics':m,'return':round(side(t['side'])*(last/t['price']-1)*100,2) if last else None,'history_source':source})
                return dict(closed=out,missed=missed,follow=follow)
            if route=='portfolio':
                positions=[t for t in s.ledger(c,owner,'trades',portfolio) if t['status']=='Open']; sectors=defaultdict(float); series={}
                for t in positions:
                    sectors[t['sector']]+=t['entry']*t['qty']; sym=t['symbol']; bars,_=history(c,owner,sym); series[sym]={b['date']:b['close']/a['close']-1 for a,b in zip(bars[-61:],bars[-60:])} if len(bars)>=61 else {b['date']:b['close']/a['close']-1 for a,b in zip(bars,bars[1:])}
                return dict(positions=positions,sectors=sectors,correlation=r.portfolio_correlations(series))
            if route=='health':
                histories=s.records(c,owner,'history')
                return dict(broker=BROKER.status,connected=BROKER.connected,mode='Private workspace',histories=[{**{k:v for k,v in h.items() if k!='bars'},'count':len(h['bars']),'last':h['bars'][-1]['date'],'weekday_gaps':sum((date.fromisoformat(b['date'])-date.fromisoformat(a['date'])).days>3 for a,b in zip(h['bars'],h['bars'][1:]))} for h in histories])
            if route=='admin':
                if not admin: raise PermissionError('Administrator only')
                row=c.execute("SELECT value FROM settings WHERE key='signup_closed'").fetchone()
                return dict(users=[dict(x) for x in c.execute('SELECT name,admin,disabled FROM accounts ORDER BY name')],signup_closed=bool(row and row[0]=='1'),audit=s.records(c,'admin','audit'))
            if route=='export':
                kind=d.get('kind','trades');
                if kind not in ('trades','signals','experiments','option','watchlist','scan_runs'): raise ValueError('Unsupported export')
                rows=s.ledger(c,owner,kind,portfolio) if kind in ('trades','experiments','option') else s.records(c,owner,kind); fields=sorted({k for row in rows for k in row}) or ['id']; stream=io.StringIO(); writer=csv.DictWriter(stream,fieldnames=fields); writer.writeheader()
                def safe(v):
                    if isinstance(v,(list,dict)): return json.dumps(v,ensure_ascii=False)
                    if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@')): return "'"+v
                    return v
                writer.writerows({k:safe(v) for k,v in row.items()} for row in rows)
                return stream.getvalue().encode('utf-8-sig'),'text/csv; charset=utf-8',None,kind+'.csv'
            raise LookupError('Page not found')
        if route=='github-sync':
            if not admin or not self.local_setup(): raise PermissionError('Use the local administrator session to sync.')
            return gh.sync(c)
        if route=='portfolio':
            c.execute('BEGIN IMMEDIATE'); name=text(d.get('name'),60)
            if not name: raise ValueError('Enter a portfolio name')
            action=d.get('action','create')
            if action=='rename':
                row=active_portfolio(c,owner,portfolio)
                return s.put(c,owner,'portfolios',{**row,'name':name},portfolio)
            if action!='create': raise ValueError('Unknown portfolio action')
            capital=round(number(d.get('capital'),1,100000000),2)
            return s.put(c,owner,'portfolios',dict(name=name,capital=capital,created=s.now()))
        if route=='import':
            sym=symbol(d.get('symbol')); reader=csv.DictReader(io.StringIO(str(d.get('csv','')).lstrip('\ufeff'))); reader.fieldnames=[f.strip().lower() for f in (reader.fieldnames or [])]
            if not {'date','open','high','low','close','volume'}.issubset(reader.fieldnames): raise ValueError('CSV needs date, open, high, low, close and volume columns')
            bars=candles(list(reader));
            if not 1<=len(bars)<=25000 or bars[-1]['date']>s.day(): raise ValueError('Import 1–25,000 historical daily candles, no future dates')
            return s.put(c,owner,'history',dict(bars=bars,source='Imported CSV',updated=s.now()),sym)
        if route=='scan':
            keys=list(dict.fromkeys(symbol(x) for x in str(d.get('symbols','')).split() if x));
            if not 1<=len(keys)<=100: raise ValueError('Enter 1–100 tickers separated by spaces')
            rule=text(d.get('strategy'),50); asof=iso(d.get('date') or s.day()); missing=[]; found=[]; spy,_=history(c,owner,'SPY'); market=r.regime([b for b in spy if b['date']<=asof]); hist={key:history(c,owner,key) for key in keys}
            if asof>s.day(): raise ValueError('Scan dates cannot be in the future')
            if d.get('fetch') and BROKER.connected:
                pending=[key for key,(bars,source) in hist.items() if not bars or (source=='IBKR daily history' and (date.fromisoformat(asof)-date.fromisoformat(bars[-1]['date'])).days>=1)]
                if len(pending)>16: raise ValueError('Fetch up to 16 tickers from IBKR per scan, or import CSV first')
                jobs={key:POOL.submit(BROKER.history,key) for key in pending}
                for key,job in jobs.items():
                    try:
                        bars=candles(job.result()); hist[key]=(bars,'IBKR daily history');
                        if bars: s.put(c,owner,'history',dict(bars=bars,source=hist[key][1],updated=s.now()),key)
                    except ValueError: pass
            for key,(bars,source) in hist.items():
                bars=[b for b in bars if b['date']<=asof]
                if len(bars)<50: missing.append(key); continue
                for strat,direction,match in r.scans(bars):
                    if not rule or rule==strat: found.append(make_signal(c,owner,key,strat,direction,bars[-1]['date'],bars[-1]['close'],match,source,market))
            run=s.put(c,owner,'scan_runs',dict(symbols=keys,as_of=asof,strategy=rule or 'all',checked=len(keys)-len(missing),matches=len(found),missing=missing,signal_ids=[t['id'] for t in found],created=s.now()))
            return {**run,'found':found}
        if route=='manual_signal':
            sym=symbol(d.get('symbol')); key=text(d.get('strategy'),50); direction=d.get('side'); side(direction); when=iso(d.get('date') or s.day()); price=number(d.get('price'),.000001); note=text(d.get('note'))
            if key not in CAT or when>s.day() or not note: raise ValueError('Select a strategy, historical date and verification notes')
            benchmark,_=history(c,owner,'SPY'); c.execute('BEGIN IMMEDIATE')
            return make_signal(c,owner,sym,key,direction,when,price,note,'Manual candidate',r.regime([b for b in benchmark if b['date']<=when]))
        if route=='signal':
            c.execute('BEGIN IMMEDIATE'); row=s.get(c,owner,'signals',text(d.get('id'),100)); status=d.get('status'); note=text(d.get('note'))
            if not row: raise LookupError('Signal not found')
            if status not in ('Review','Verified','Missed','Rejected') or (status in ('Missed','Rejected') and not note): raise ValueError('Choose a review status; missed or rejected signals need a reason')
            return s.put(c,owner,'signals',{**row,'status':status,'note':note,'reviewed':s.now()},row['id'])
        if route=='size': return prepare(c,owner,portfolio,d)
        if route=='trade':
            c.execute('BEGIN IMMEDIATE'); fill=prepare(c,owner,portfolio,d)
            if not fill['qty']: raise ValueError('No fill: risk budget, buying power or displayed liquidity is zero')
            if fill['requested']>fill['recommended']: raise ValueError('Requested size exceeds the selected risk or buying-power cap')
            if d.get('signal'):
                candidate=s.get(c,owner,'signals',text(d['signal'],100))
                if not candidate or candidate['status']!='Verified' or any(fill[k]!=candidate[k] for k in ('symbol','side','strategy','version')): raise ValueError('This candidate must be verified and match the ticket')
                fill['signal_id']=candidate['id']
            return s.put(c,owner,'trades',fill)
        if route=='close':
            c.execute('BEGIN IMMEDIATE'); t=s.get(c,owner,'trades',text(d.get('id'),40))
            if not t or t.get('portfolio','default')!=portfolio or t['status']!='Open': raise LookupError('Open trade not found')
            price=number(d.get('price'),.000001); fee=number(d.get('fees') or 0,0,100000); close_day=s.day()
            return s.put(c,owner,'trades',{**t,'exit':price,'exit_date':close_day,'exit_fees':fee,'pnl':round(side(t['side'])*(price-t['entry'])*t['qty']-t['fees']-fee,2),'status':'Closed'},t['id'])
        if route=='strategy':
            key=text(d.get('key'),50); name=text(d.get('version'),24); rule=text(d.get('rule'),1200)
            if key not in CAT or not re.fullmatch(r'[a-zA-Z0-9][a-zA-Z0-9.\-]{0,23}',name) or not rule: raise ValueError('Select a baseline and provide a unique version label and rules')
            c.execute('BEGIN IMMEDIATE'); id=f'{key}:{name}'
            if name=='1.0' or s.get(c,owner,'versions',id): raise ValueError('This version is immutable; use another label')
            return s.put(c,owner,'versions',{**CAT[key],'version':name,'rule':rule,'screen':False,'parent':'1.0','created':s.now()},id)
        if route=='experiment': return optimize(c,owner,portfolio,d)
        if route=='watchlist':
            sym=symbol(d.get('symbol'))
            if d.get('remove'): c.execute('DELETE FROM records WHERE owner=? AND kind=? AND id=?',(owner,'watchlist',sym)); return {'removed':True}
            return s.put(c,owner,'watchlist',dict(symbol=sym,note=text(d.get('note')),date=s.day()),sym)
        if route=='option':
            c.execute('BEGIN IMMEDIATE'); legs=d.get('legs',[])
            if not isinstance(legs,list) or not 1<=len(legs)<=8: raise ValueError('Add 1–8 option legs')
            sym=symbol(d.get('symbol')); result=[]
            for i,l in enumerate(legs):
                expiry=iso(l.get('expiry')); right=l.get('right'); quantity=integer(l.get('qty'),-100,100)
                if expiry<s.day() or right not in ('C','P') or not quantity: raise ValueError('Each leg needs a current expiration, right, and nonzero signed contracts')
                result.append(dict(index=i,expiry=expiry,right=right,qty=quantity,strike=number(l.get('strike'),.01),premium=number(l.get('premium'),0),multiplier=100,status='Open',quote_quality=text(l.get('quote_quality'),32) or 'Manual',quote_at=number(l['quote_at'],0,1e11) if l.get('quote_at') else None))
            cash=round(-sum(l['qty']*l['premium']*100 for l in result),2)
            return s.put(c,owner,'option',dict(symbol=sym,portfolio=portfolio,legs=result,opening_cash=cash,created=s.now(),note=text(d.get('note')),events=[],status='Open'))
        if route=='lifecycle':
            c.execute('BEGIN IMMEDIATE'); book=s.get(c,owner,'option',text(d.get('id'),40)); event=d.get('event'); prices=0; shares=0; spot=None; replacement=None
            if not book or book.get('portfolio','default')!=portfolio: raise LookupError('Position not found in this portfolio')
            leg=book['legs'][integer(d.get('leg'),0,len(book['legs'])-1)]
            if leg['status']!='Open': raise ValueError('Leg is no longer open')
            if event in ('Expire','Assign','Exercise'):
                if event=='Expire' and s.day()<leg['expiry']: raise ValueError('Expiration date has not arrived')
                if event=='Assign' and leg['qty']>0 or event=='Exercise' and leg['qty']<0: raise ValueError('Assign a short leg or exercise a long leg')
                spot=number(d.get('spot'),.01); intrinsic=max(0,(spot-leg['strike'])*(1 if leg['right']=='C' else -1))
                if event=='Expire' and intrinsic>=.01: raise ValueError('ITM expiration: record assignment or exercise instead')
                if event!='Expire': shares=leg['qty']*100*(1 if leg['right']=='C' else -1); prices=-shares*leg['strike']
            elif event in ('Close','Roll'):
                prices=number(d.get('premium'),0)*leg['qty']*100
                if event=='Roll':
                    new_expiry=iso(d.get('expiry')); new_strike=number(d.get('strike'),.01); new_premium=number(d.get('new_premium'),0)
                    if new_expiry<s.day() or (new_expiry==leg['expiry'] and new_strike==leg['strike']): raise ValueError('Choose a different strike or expiration for the replacement')
                    replacement={**leg,'index':len(book['legs']),'expiry':new_expiry,'strike':new_strike,'premium':new_premium,'status':'Open'}; prices-=new_premium*leg['qty']*100
            else: raise ValueError('Unknown lifecycle event')
            leg['status']=event
            if replacement: book['legs'].append(replacement)
            book['events'].append(dict(event=event,date=s.now(),leg=leg['index'],cash=round(prices,2),shares=shares,spot=spot,note=text(d.get('note'))))
            book['status']='Open' if any(x['status']=='Open' for x in book['legs']) else 'Closed'
            return s.put(c,owner,'option',book,book['id'])
        if route=='admin':
            if not admin: raise PermissionError('Administrator only')
            c.execute('BEGIN IMMEDIATE'); action=d.get('action'); target=text(d.get('owner'),32).lower() or owner; note=text(d.get('reason'))
            if not note: raise ValueError('An audit reason is required')
            if not c.execute('SELECT 1 FROM accounts WHERE name=?',(target,)).fetchone(): raise LookupError('Workspace not found')
            before=None; after=None
            if action=='signup':
                c.execute("INSERT INTO settings VALUES('signup_closed',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",('1' if d.get('closed') else '0',))
            elif action=='disable':
                if target=='admin': raise PermissionError('Cannot disable administrator')
                c.execute('UPDATE accounts SET disabled=? WHERE name=?',(bool(d.get('disabled')),target)); c.execute('DELETE FROM sessions WHERE owner=?',(target,))
            elif action in ('backfill','correct'):
                if action=='correct':
                    before=s.get(c,target,'trades',text(d.get('id'),40))
                    if not before: raise LookupError('Trade not found in this workspace')
                target_portfolio=active_portfolio(c,target,(before or {}).get('portfolio') if before else d.get('target_portfolio'))['id']
                fill=prepare(c,target,target_portfolio,{**(before or {}),**d},True)
                if not fill['qty']: raise ValueError('Enter a fill quantity')
                exit_value=d.get('exit') or (before or {}).get('exit')
                if exit_value:
                    exit_price=number(exit_value,.000001); exit_date=iso(d.get('exit_date') or (before or {}).get('exit_date') or s.day()); exit_fees=number(d.get('exit_fees') or (before or {}).get('exit_fees') or 0,0,100000)
                    if not fill['date']<=exit_date<=s.day(): raise ValueError('Exit date must be between entry and today')
                    fill.update(exit=exit_price,exit_date=exit_date,exit_fees=exit_fees,status='Closed',pnl=round(side(fill['side'])*(exit_price-fill['entry'])*fill['qty']-exit_fees-fill['fees'],2))
                after=s.put(c,target,'trades',fill,before['id'] if before else None)
            else: raise ValueError('Unknown admin command')
            return s.put(c,'admin','audit',dict(action=action,owner=target,reason=note,actor=owner,date=s.now(),before=before,after=after))
        raise LookupError('Endpoint not found')

def serve(on_start=None):
    s.init()
    host=os.getenv('TRADER_HOST','127.0.0.1'); port=int(os.getenv('PORT','8000'))
    with ThreadingHTTPServer((host,port),Web) as server:
        url=f'http://{host}:{server.server_port}'
        print(f'TraderLab running on {url}',flush=True)
        if on_start: on_start(url)
        server.serve_forever()


if __name__=='__main__': serve()
