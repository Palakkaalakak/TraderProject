"""TraderLab local web service. Run with Python 3.11+; IBKR integration is optional."""
from collections import defaultdict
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
import secrets
import threading
import time
from statistics import mean
from urllib.parse import urlsplit, parse_qs

import research as r
import scanning
import guides
import fundamentals
import storage as s
from broker import MarketGateway
import github_workspace as gh

CAT={x[0]:{'key':x[0],'name':x[1],'source':x[2],'rule':x[3],'version':'1.0','screen':x[0] in r.MIN_BARS} for x in r.CATALOG}
BROKER=MarketGateway()
ATTEMPTS={}; CHALLENGES={}; AUTH_LOCK=threading.Lock()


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
    item=s.market_history(c,owner,sym)
    return (item['bars'],item['source']) if item else ([], 'No history')

def versions(c,owner): return list(CAT.values())+s.records(c,owner,'versions')

def make_signal(c,owner,sym,key,direction,day,price,rule,source,regime,scan=None):
    id=f'{key}:{sym}:{direction}:{day}'
    row=s.get(c,owner,'signals',id)
    if row:
        previous=row.get('scan') or {}
        if scan and scan['grade']>previous.get('grade',0):
            return s.put(c,owner,'signals',{**row,'scan':scan,'scan_rule':rule},id)
        return row
    return s.put(c,owner,'signals',dict(symbol=sym,strategy=key,name=CAT[key]['name'],version='1.0',side=direction,date=day,price=price,rule=rule,source=source,regime=regime,status='Review',note='',scan=scan),id)

def portfolios(c,owner):
    rows=s.records(c,owner,'portfolios')
    if not any(p['id']=='default' for p in rows) and c.execute("SELECT 1 FROM records WHERE owner=? AND kind IN ('trades','option','experiments') AND COALESCE(json_extract(body,'$.portfolio'),'default')='default' LIMIT 1",(owner,)).fetchone():
        # Preserve older ledgers that predate configurable portfolios.
        rows.append({'id':'default','name':'Main portfolio','capital':100000})
    return rows


def active_portfolio(c,owner,key):
    rows=portfolios(c,owner)
    row=next((p for p in rows if p['id']==key),None) if key else (rows[0] if rows else None)
    if not row: raise LookupError('Portfolio not found in this workspace')
    return row


def dashboard(c,owner,key):
    portfolio=active_portfolio(c,owner,key) if key else None; capital=portfolio['capital'] if portfolio else 0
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
                if post and route in ('/api/login','/api/signup','/api/logout','/api/admin-challenge','/api/admin-login'):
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
        name=text(data.get('name'),128).lower(); password=str(data.get('password',''))
        if not 1<=len(password)<=128: raise ValueError('Enter a valid password')
        signup=route=='/api/signup'
        if os.getenv('TRADER_GITHUB_REQUIRED')=='1' and not gh.config_path().exists():
            raise PermissionError('Set up the GitHub workspace on localhost before signing in or registering.')
        elevated=False
        if route in ('/api/admin-challenge','/api/admin-login'):
            admin=c.execute("SELECT * FROM accounts WHERE name='admin' AND admin=1 AND disabled=0").fetchone()
            if route=='/api/admin-challenge':
                name=name or 'admin'
                if not s.NAME.fullmatch(name): raise ValueError('Enter a valid username')
                ok=s.verify(admin['password'] if admin else s.DUMMY,password)
                if not admin or not ok: raise PermissionError('Invalid credentials or disabled account')
                nonce=secrets.token_urlsafe(32)
                with AUTH_LOCK:
                    for k,(_,expiry,_) in list(CHALLENGES.items()):
                        if expiry<=now: del CHALLENGES[k]
                    if len(CHALLENGES)>=500: CHALLENGES.pop(next(iter(CHALLENGES)))
                    CHALLENGES[s.token_digest(nonce)]=(name,now+120,ip)
                return {'challenge':nonce,'name':name},None
            with AUTH_LOCK:
                challenge=CHALLENGES.pop(s.token_digest(text(data.get('challenge'),128)),None)
            if not challenge or challenge[1]<=now or challenge[2]!=ip:
                raise PermissionError('Incorrect second password or expired sign-in. Start again.')
            name=challenge[0]
            ok=s.verify(admin['second'] if admin else s.DUMMY,password)
            if not admin or not ok: raise PermissionError('Incorrect second password or expired sign-in. Start again.')
            target=c.execute('SELECT disabled FROM accounts WHERE name=?',(name,)).fetchone()
            if not target or target['disabled']: raise PermissionError('Workspace not found or disabled')
            elevated=True
        else:
            if not s.NAME.fullmatch(name): raise ValueError('Enter a valid username')
            if signup:
                closed=c.execute("SELECT value FROM settings WHERE key='signup_closed'").fetchone()
                if (closed and closed[0]=='1') or os.getenv('TRADER_SIGNUP','1')!='1': raise PermissionError('Registration is closed')
                if len(password)<12 or name=='admin': raise ValueError('Use a non-reserved username and a password of at least 12 characters')
                c.execute('INSERT INTO accounts(name,password) VALUES(?,?)',(name,s.password_hash(password)))
            row=c.execute('SELECT * FROM accounts WHERE name=?',(name,)).fetchone()
            ok=s.verify(row['password'] if row and not row['admin'] else s.DUMMY,password)
            if not row or not ok or row['admin'] or row['disabled']: raise PermissionError('Invalid credentials or disabled account')
        if token: c.execute('DELETE FROM sessions WHERE token=?',(s.token_digest(token),))
        new=s.make_session(c,name,elevated)
        return self.session_info((name,elevated)),new

    def api(self,c,owner,admin,path,d,post):
        route=path.removeprefix('/api/')
        portfolio=None
        if route in ('dashboard','trades','option','experiments','review','portfolio','export','size','trade','close','experiment','lifecycle','jade_position','option_ticket','option_mark'):
            shared_export=route=='export' and d.get('kind') in ('signals','watchlist','scan_runs')
            if not shared_export and not (post and route=='portfolio' and d.get('action','create')=='create'):
                if portfolios(c,owner) or d.get('portfolio'):
                    portfolio=active_portfolio(c,owner,d.get('portfolio'))['id']
                elif post:
                    raise ValueError('Create a paper portfolio first')
        if route=='fundamentals':
            sym=symbol(d.get('symbol')); snapshot=fundamentals.get(c,owner,sym)
            if post:
                if not self.local_setup(): raise PermissionError('Open TraderLab locally to launch the IBKR sign-in browser.')
                if snapshot['stale'] or d.get('force') is True:
                    return {**snapshot,'job':fundamentals.start(owner,sym,BROKER)}
            return {**snapshot,'job':fundamentals.status(owner,sym)}
        if not post:
            if route=='dashboard': return dashboard(c,owner,portfolio)
            if route=='portfolios': return portfolios(c,owner)
            if route in ('trades','experiments','option'): return s.ledger(c,owner,route,portfolio)
            if route=='scanner_workspace':
                report=c.execute("SELECT body FROM records WHERE owner=? AND kind='scan_runs' AND json_extract(body,'$.coverage')='complete' ORDER BY rowid DESC LIMIT 1",(owner,)).fetchone()
                return {'signals':s.records(c,owner,'signals'),'latest':json.loads(report[0]) if report else None,'lists':s.records(c,owner,'scan_watchlists'),
                        'diagnostic':s.get(c,owner,'scan_diagnostics','latest')}
            if route=='scan_job': return scanning.status(owner,text(d.get('id'),64))
            if route=='strategy_guide':
                key=text(d.get('key'),50)
                if key not in CAT: raise LookupError('Unknown strategy')
                return {'sections':guides.guide(key),'strategy':CAT[key],'filters':r.SCREEN_FILTERS.get(key),'minimum_bars':r.MIN_BARS.get(key),'grades':r.GRADE_RULES.get(key),'history_profile':r.HISTORY_PROFILE.get(key),'history_by_grade':[r.history_bars(key,g) for g in range(1,len(r.GRADE_RULES.get(key,()))+1)],'eligibility_bars':r.history_bars(key,1,True) if key in r.MIN_BARS else None}
            if route=='strategies': return versions(c,owner)
            if route in ('signals','watchlist','scan_runs'): return s.records(c,owner,route)
            if route=='scan_watchlists': return s.records(c,owner,'scan_watchlists')
            if route=='history':
                sym=symbol(d.get('symbol')); key=text(d.get('strategy'),50)
                if d.get('history_source')=='ibkr':
                    item=s.cached_broker_history(c,sym) or {}; bars,source=item.get('bars',[]),item.get('source','No IBKR history')
                else: bars,source=history(c,owner,sym)
                return dict(symbol=sym,bars=bars,source=source,indicators=r.chart_indicators(key,bars) if key in CAT else [])
            if route=='chain':
                sym=symbol(d.get('symbol')); expiry=text(d.get('expiry'),10).replace('-','')
                if expiry and not re.fullmatch(r'\d{8}',expiry): raise ValueError('Invalid expiration')
                return BROKER.chain(sym,expiry)
            if route=='option_templates':
                return [dict(key=k,name=v[0],guide=v[1],roles=v[2],shares=k in r.SHARE_TEMPLATES) for k,v in r.OPTION_TEMPLATES.items()]
            if route=='option_mark':
                book=s.get(c,owner,'option',text(d.get('id'),40))
                if not book or not book.get('strategy') or book.get('portfolio','default')!=portfolio: raise LookupError('Position not found')
                return option_mark(book)
            if route=='jade_scan':
                sym=symbol(d.get('symbol')); expiry=text(d.get('expiry'),10).replace('-','')
                if expiry and not re.fullmatch(r'\d{8}',expiry): raise ValueError('Invalid expiration')
                snap=BROKER.chain(sym,expiry,'jade')
                out={k:snap.get(k) for k in ('expiries','expiry','spot','loading','status','error')}
                return {**out,'candidates':r.jade_candidates(snap,s.day(),time.time()),'covered_contracts':len(snap.get('rows',[]))}
            if route=='jade_position':
                book=s.get(c,owner,'option',text(d.get('id'),40))
                if not book or book.get('strategy')!='jade' or book.get('portfolio','default')!=portfolio: raise LookupError('Jade Lizard not found')
                return jade_mark(book)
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
            if route=='shared-course':
                if not admin or not self.local_setup(): raise PermissionError('Use the local administrator session.')
                filename=text(d.get('name'),64)
                return gh.sync_course(filename).encode('utf-8'),'text/plain; charset=utf-8',None,filename
            if route=='broker_status': return BROKER.info()
            if route=='health':
                histories=s.records(c,owner,'history'); private={h['id'] for h in histories}
                shared=c.execute("SELECT symbol,json_array_length(body,'$.bars'),json_extract(body,'$.bars[#-1].date'),json_extract(body,'$.updated') FROM broker_history ORDER BY symbol")
                summaries=[dict(id=key,count=count,last=last,updated=updated,source='IBKR daily history',weekday_gaps=None) for key,count,last,updated in shared if key not in private]
                return dict(broker=BROKER.status,connected=BROKER.connected,mode='Private workspace',histories=summaries+[{**{k:v for k,v in h.items() if k!='bars'},'count':len(h['bars']),'last':h['bars'][-1]['date'],'weekday_gaps':sum((date.fromisoformat(b['date'])-date.fromisoformat(a['date'])).days>3 for a,b in zip(h['bars'],h['bars'][1:]))} for h in histories])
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
        if route in ('shared-history','shared-course'):
            if not admin or not self.local_setup(): raise PermissionError('Use the local administrator session to sync.')
            if route=='shared-history': return gh.sync_history(candles,d.get('publish') is True)
            return gh.sync_course(text(d.get('name'),64),d.get('content',''))
        if route=='github-sync':
            if not admin or not self.local_setup(): raise PermissionError('Use the local administrator session to sync.')
            return gh.sync(c)
        if route=='portfolio':
            c.execute('BEGIN IMMEDIATE'); name=text(d.get('name'),60)
            action=d.get('action','create')
            if action in ('delete','rename') and not portfolio: raise LookupError('Portfolio not found in this workspace')
            if action=='delete':
                row=active_portfolio(c,owner,portfolio)
                if d.get('confirm')!=row['name']: raise ValueError('Type the exact portfolio name to confirm deletion')
                c.execute("DELETE FROM records WHERE owner=? AND ((kind='portfolios' AND id=?) OR (kind IN ('trades','option','experiments') AND COALESCE(json_extract(body,'$.portfolio'),'default')=?))",(owner,portfolio,portfolio))
                return {'deleted':portfolio}
            if not name: raise ValueError('Enter a portfolio name')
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
            strategy=text(d.get('strategy'),50); today=scanning.exchange_now().date().isoformat(); asof=iso(d.get('date') or today)
            if strategy and strategy not in r.MIN_BARS: raise ValueError('Choose an automated candidate screen')
            if asof>today: raise ValueError('Scan dates cannot be in the future in New York')
            raw_symbols=str(d.get('symbols') or '').strip()
            universe=d.get('universe') or ('custom' if raw_symbols else 'auto')
            if universe not in ('auto','sp500','us','watchlist','imported','custom') and not (isinstance(universe,str) and universe.startswith('saved:') and s.get(c,owner,'scan_watchlists',universe[6:])): raise ValueError('Invalid scan universe')
            if raw_symbols and universe!='custom': raise ValueError('Choose Custom tickers to scan the entered symbols. No broad scan was started.')
            keys=list(dict.fromkeys(symbol(x) for x in re.split(r'[\s,]+',raw_symbols) if x)) if universe=='custom' else []
            if universe=='custom' and not 1<=len(keys)<=100: raise ValueError('Enter 1–100 tickers for the custom universe')
            grade=integer(d.get('grade') or 1,1,4); output=d.get('output') or 'entries'; variant=d.get('cap_variant') or 'tos'
            if strategy and grade>len(r.GRADE_RULES[strategy]): raise ValueError('This strategy does not define that grade')
            if output not in ('entries','matched','eligible') or variant not in ('tos','tc2000'): raise ValueError('Invalid output or scanner variant')
            history_source=d.get('history_source') or 'preferred'
            if history_source not in ('preferred','ibkr'): raise ValueError('Select a valid scan history source')
            request=dict(strategy=strategy,date=asof,universe=universe,symbols=keys,history_source=history_source,fetch=d.get('fetch') is True,grade=grade,output=output,cap_variant=variant,quality=d.get('quality') is True,watchlist_name=text(d.get('watchlist_name'),80))
            return scanning.start(owner,lambda id,progress,deadline: scanning.run(owner,request,id,progress,BROKER,candles,make_signal,deadline))
        if route=='scan_watchlists':
            if d.get('remove'):
                c.execute('DELETE FROM records WHERE owner=? AND kind=? AND id=?',(owner,'scan_watchlists',text(d.get('id'),64)))
                return {'removed':True}
            report=s.get(c,owner,'scan_runs',text(d.get('scan_id'),64)); name=text(d.get('name'),80)
            if not report: raise LookupError('Scan report not found')
            if not name: raise ValueError('Enter a watchlist name')
            return scanning.save_watchlist(c,owner,report,name,d.get('source'))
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
        if route=='option_ticket': return option_ticket(c,owner,portfolio,d)
        if route=='option':
            c.execute('BEGIN IMMEDIATE'); legs=d.get('legs',[])
            if d.get('strategy')=='jade': return open_jade(c,owner,portfolio,d)
            if d.get('strategy') and d['strategy'] not in r.OPTION_TEMPLATES: raise ValueError('Unknown options strategy')
            if d.get('strategy') in r.OPTION_TEMPLATES:
                ticket=option_ticket(c,owner,portfolio,d)
                if not ticket['available']: raise ValueError(ticket['reason'])
                if d.get('reviewed') is not True: raise ValueError('Confirm chart, liquidity and event review first')
                failed=[check['label'] for check in ticket['course_checks'] if check['required'] and not check['passed']]
                if failed: raise ValueError('Course entry checks not met: '+', '.join(failed))
                if ticket['opening_cash']<number(d.get('min_cash'),-1e9,1e9): raise ValueError('Quotes moved below your minimum net opening cash')
                if ticket['risk_reserve'] is None:
                    raise ValueError('Set a paper stress reserve before recording an unbounded-risk position')
                if ticket['risk_reserve']>ticket['allocation']: raise ValueError('Insufficient paper allocation')
                snapshot={k:v for k,v in ticket.items() if k not in ('available','allocation')}
                return s.put(c,owner,'option',dict(**snapshot,portfolio=portfolio,created=s.now(),events=[],status='Open',note=text(d.get('note'))))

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
            if event in ('PackageClose','Settle','Dividend','Flatten'):
                if not book.get('strategy'): raise ValueError('This action requires a named options position')
                return option_event(c,owner,book,event,d)
            leg=book['legs'][integer(d.get('leg'),0,len(book['legs'])-1)]
            if leg['status']!='Open': raise ValueError('Leg is no longer open')
            if event in ('Expire','Assign','Exercise'):
                if event=='Expire' and s.day()<leg['expiry']: raise ValueError('Expiration date has not arrived')
                if event=='Assign' and leg['qty']>0 or event=='Exercise' and leg['qty']<0: raise ValueError('Assign a short leg or exercise a long leg')
                spot=number(d.get('spot'),.01); intrinsic=max(0,(spot-leg['strike'])*(1 if leg['right']=='C' else -1))
                if event=='Expire' and intrinsic>=.01: raise ValueError('ITM expiration: record assignment or exercise instead')
                if event!='Expire': shares=leg['qty']*100*(1 if leg['right']=='C' else -1); prices=-shares*leg['strike']
            elif event in ('Close','Roll'):
                quotes=[]
                if book.get('strategy') in r.OPTION_TEMPLATES:
                    _,quotes=option_quotes(book['symbol'],[leg],closing=True)
                    if not quotes: raise ValueError('Closing quote or size unavailable; refresh the contract first')
                    if d.get('premium') in ('',None): raise ValueError('Enter your closing price limit')
                    limit=number(d['premium'],0)
                    if (quotes[0][0]-limit)*leg['qty']<0: raise ValueError('Closing price moved past your limit')
                prices=(quotes[0][0] if quotes else number(d.get('premium'),0))*leg['qty']*100
                if event=='Roll':
                    if book.get('strategy')=='jade': raise ValueError('Jade Lizard course workflow closes rather than rolls. Record a new position separately.')
                    new_expiry=iso(d.get('expiry')); new_strike=number(d.get('strike'),.01); new_premium=number(d.get('new_premium'),0)
                    if new_expiry<s.day() or (new_expiry==leg['expiry'] and new_strike==leg['strike']): raise ValueError('Choose a different strike or expiration for the replacement')
                    if book.get('strategy') in r.OPTION_TEMPLATES:
                        tentative={**leg,'expiry':new_expiry,'strike':new_strike}
                        validate_option_roll(book,leg,tentative)
                        _,replacement_quotes=option_quotes(book['symbol'],[tentative])
                        if not replacement_quotes: raise ValueError('Replacement quote or size unavailable; retry after live quotes arrive')
                        if (replacement_quotes[0][0]-new_premium)*leg['qty']>0: raise ValueError('Replacement price moved past your limit')
                        new_premium=replacement_quotes[0][0]
                    replacement={**leg,'index':len(book['legs']),'expiry':new_expiry,'strike':new_strike,'premium':new_premium,'status':'Open'}; prices-=new_premium*leg['qty']*100
                    if book.get('strategy') in r.OPTION_TEMPLATES:
                        replacement.update(quote_quality='Streaming',quote_at=replacement_quotes[0][1])
                        if book['strategy'] in ('cash-secured','wheel-put','crouching') and new_strike>leg['strike']:
                            reserve=round(book['risk_reserve']+(new_strike-leg['strike'])*100*abs(leg['qty']),2)
                            if reserve-book['risk_reserve']>option_allocation(c,owner,portfolio): raise ValueError('Replacement exceeds paper allocation')
                            book['risk_reserve']=reserve
            else: raise ValueError('Unknown lifecycle event')
            if (event in ('Close','Exercise') and leg['qty']>0 and book.get('strategy') in r.OPTION_TEMPLATES
                    and any(x['status']=='Open' and x['right']==leg['right'] and x['qty']<0 for x in book['legs'])):
                raise ValueError('Close linked short legs or the entire package before removing protection')
            leg['status']=event
            if replacement: book['legs'].append(replacement)
            book['events'].append(dict(event=event,date=s.now(),leg=leg['index'],cash=round(prices,2),shares=shares,spot=spot,note=text(d.get('note')),quote_at=quotes[0][1] if event in ('Close','Roll') and quotes else None))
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
            return s.put(c,'admin','audit',dict(action=action,owner=target,reason=note,actor='admin',workspace=owner,date=s.now(),before=before,after=after))
        raise LookupError('Endpoint not found')


def open_jade(c,owner,portfolio,d):
    sym=symbol(d.get('symbol')); expiry=iso(d.get('expiry')); qty=integer(d.get('qty'),1,100)
    strikes=[number(d.get(name),.01) for name in ('put','short_call','long_call')]
    credit_floor=number(d.get('credit_floor'),.01)
    buying_power=number(d.get('buying_power'),.01); fees=number(d.get('fees') or 0,0,100000)
    if d.get('reviewed') is not True: raise ValueError('Confirm underlying and chain review first')
    snap=BROKER.chain(sym,expiry.replace('-',''),'jade')
    match=next((x for x in r.jade_candidates(snap,s.day(),time.time()) if [l['strike'] for l in x['legs']]==strikes),None)
    if not match:
        default=BROKER.chain(sym,'','jade')
        if default.get('expiry')==expiry.replace('-',''):
            match=next((x for x in r.jade_candidates(default,s.day(),time.time()) if [l['strike'] for l in x['legs']]==strikes),None)
    if not match or qty>match['max_qty'] or match['credit']<credit_floor:
        raise ValueError('Current executable prices or size no longer qualify. Refresh Jade Lizard discovery.')
    gain=round(qty*match['credit']*100-fees,2); reserve=round(qty*match['max_loss']+fees,2)
    if round(qty*match['upside']*100-fees,2)<0: raise ValueError('Credit minus fees no longer covers the call width')
    if (gain/buying_power)<=.10: raise ValueError('Maximum net profit must exceed 10% of verified buying power for this size')
    if reserve>option_allocation(c,owner,portfolio): raise ValueError('Downside reserve exceeds available paper allocation')
    rows=[dict(index=i,expiry=expiry,right=l['right'],qty=l['qty']*qty,strike=l['strike'],premium=l['premium'],multiplier=100,status='Open',quote_quality=l['quote_quality'],quote_at=l['quote_at'],delta=l['delta']) for i,l in enumerate(match['legs'])]
    return s.put(c,owner,'option',dict(symbol=sym,portfolio=portfolio,strategy='jade',legs=rows,opening_cash=gain,risk_reserve=reserve,buying_power=buying_power,opening_fees=fees,roi=gain/buying_power,breakeven=round(match['breakeven']+fees/(100*qty),4),upside=round(qty*match['upside']*100-fees,2),created=s.now(),note=text(d.get('note')),events=[],status='Open'))



def option_quotes(symbol,legs,closing=False):
    groups=defaultdict(set)
    for leg in legs: groups[leg['expiry']].add((leg['strike'],leg['right']))
    snaps=[BROKER.chain(symbol,expiry.replace('-',''),tuple(sorted(pairs))) for expiry,pairs in groups.items()]
    rows={(row['expiry'],row['strike'],row['right']):row for snap in snaps for row in snap.get('rows',[])}
    quotes=[]; now=time.time()
    for leg in legs:
        row=rows.get((leg['expiry'].replace('-',''),leg['strike'],leg['right']),{})
        side='ask' if (leg['qty']>0)!=closing else 'bid'
        price=r.executable_quote(row,side,now)
        if price is None or row.get(side+'_size',0)<abs(leg['qty']): return snaps,[]
        quotes.append((price,row[side+'_at']))
    return snaps,quotes


def option_allocation(c,owner,portfolio):
    capital=active_portfolio(c,owner,portfolio)['capital']
    used=sum(t['entry']*t['qty'] for t in s.ledger(c,owner,'trades',portfolio) if t['status']=='Open')
    used+=sum(b.get('risk_reserve',0) for b in s.ledger(c,owner,'option',portfolio)
              if b['status']=='Open' or b.get('stock_shares',0)+sum(e['shares'] for e in b['events']))
    return round(max(0,capital-used),2)


def option_ticket(c,owner,portfolio,d):
    key=text(d.get('strategy'),40)
    if key not in r.OPTION_TEMPLATES: raise ValueError('Choose a named options strategy')
    name,_,roles=r.OPTION_TEMPLATES[key]; sym=symbol(d.get('symbol'))
    qty=integer(d.get('qty'),1,100); fees=number(d.get('fees') or 0,0,100000)
    expiries=[iso(d.get('expiry'))]; pairs=d.get('strikes')
    if any(role[3] for role in roles): expiries.append(iso(d.get('far_expiry')))
    if expiries[0]<s.day() or (len(expiries)==2 and expiries[1]<=expiries[0]): raise ValueError('Check the near and deferred expiration dates')
    if not isinstance(pairs,list) or len(pairs)!=len(roles): raise ValueError('Select one strike for each named leg')
    strikes=[number(x,.01,1e6) for x in pairs]
    if not r.valid_option_strikes(key,strikes): raise ValueError('Strikes do not match the named strategy’s leg relationships')
    shares=100*qty if key in r.SHARE_TEMPLATES else 0
    basis=number(d.get('share_basis'),.01,1e6) if shares else None
    if shares and d.get('held_shares') is not True: raise ValueError('Confirm the paper lot and its share basis')
    earnings=None
    if key.startswith('earnings-'):
        earnings=iso(d.get('earnings_date'))
        if not s.day()<=earnings<expiries[0]: raise ValueError('Choose a known earnings date before the option expiry')
    legs=[dict(index=i,expiry=expiries[g],right=right,qty=qty*ratio,strike=strikes[i],multiplier=100,status='Open',role=role) for i,(role,right,ratio,g) in enumerate(roles)]
    snaps,prices=option_quotes(sym,legs)
    if not prices: return dict(available=False,reason='Waiting for fresh bid/ask and enough quoted size on every selected contract. Check the expiry and strikes.')
    for leg,(price,stamp) in zip(legs,prices): leg.update(premium=price,quote_at=stamp,quote_quality='Streaming')
    cash=round(-sum(l['qty']*l['premium']*100 for l in legs)-fees,2)
    if key in ('bull-call','bear-put','diagonal','hammer','calendar-call','calendar-put','c2d') and cash>=0:
        raise ValueError('This preset expects a net debit')
    if key in ('bull-put','bear-call','iron','cash-secured','wheel-put','covered','wheel-call') and cash<=0:
        raise ValueError('This preset requires a net credit after fees')
    payoff=r.option_payoff(legs,cash,shares,basis)
    if payoff and not shares and payoff['best'] is not None and payoff['best']<=0: raise ValueError('No positive expiration payoff at the received prices')
    checks=[]
    if key in ('bull-call','bear-put'):
        risk=-payoff['worst']; maximum=payoff['best']; risk_budget=.02*active_portfolio(c,owner,portfolio)['capital']
        spot=next((snap.get('spot') for snap in snaps if snap.get('spot_streaming') and 0<=time.time()-snap.get('spot_at',0)<=25),None)
        contract=next((row for snap in snaps for row in snap.get('rows',[]) if row['strike']==legs[0]['strike'] and row['right']==legs[0]['right'] and row['expiry']==legs[0]['expiry'].replace('-','')), {})
        delta=contract.get('delta'); dte=(date.fromisoformat(expiries[0])-date.fromisoformat(s.day())).days
        checks=[dict(label='Reward at least 2× maximum loss',value=round(maximum/risk,3) if risk>0 else None,passed=risk>0 and maximum>=2*risk,required=True),
                dict(label='Debit below 2% of configured paper capital (account-value proxy)',value=round(risk_budget,2),passed=risk<risk_budget,required=True),
                dict(label='Underlying above $20',value=spot,passed=spot>20 if spot is not None else None,required=key=='bull-call'),
                dict(label='Long option near 0.50–0.60 absolute delta',value=delta,passed=.50<=abs(delta)<=.60 if delta is not None else None,required=False),
                dict(label='Expiration: about 30 days preferred',value=dte,passed=None,required=False)]
    if shares: reserve=shares*basis+max(0,-cash)
    elif key in ('cash-secured','wheel-put'): reserve=100*qty*strikes[0]
    elif key=='crouching': reserve=100*qty*strikes[0]+max(0,-cash)
    elif key=='collar': reserve=100*qty*(strikes[2]-strikes[1])+max(0,-cash)
    elif payoff is None: reserve=max(0,-cash)
    else: reserve=number(d.get('stress_reserve'),1,1e8) if payoff['worst'] is None else max(0,-payoff['worst'])
    return dict(available=True,strategy=key,name=name,symbol=sym,legs=legs,opening_cash=cash,opening_fees=fees,
                stock_shares=shares,share_basis=basis,earnings_date=earnings,payoff=payoff,course_checks=checks,
                risk_reserve=round(reserve,2) if reserve is not None else None,allocation=option_allocation(c,owner,portfolio))


def validate_option_roll(book,leg,new):
    key=book['strategy']; legs=[l for l in book['legs'] if l['status']=='Open' and l is not leg]
    if leg['qty']>0: raise ValueError('Only the short income leg can roll in this workflow')
    if key in ('cash-secured','wheel-put'): return
    if key in ('covered','wheel-call') and book.get('stock_shares',0)+sum(e['shares'] for e in book['events'])>=100*abs(leg['qty']): return
    if key=='crouching' and leg['right']=='P':
        long_call=next((l for l in legs if l['right']=='C' and l['qty']>0),None)
        if long_call and new['expiry']<long_call['expiry'] and new['strike']<long_call['strike']: return
    if key in ('diagonal','hammer','c2d','calendar-call','calendar-put','collar'):
        hedge=next((l for l in legs if l['qty']>0 and l['right']==leg['right']),None)
        if hedge and new['expiry']<hedge['expiry'] and (new['strike']>=hedge['strike'] if leg['right']=='C' else new['strike']<=hedge['strike']): return
    raise ValueError('Replacement would leave the named structure unprotected. Close and reopen the complete package instead.')


def option_mark(book):
    if book.get('strategy')=='jade': return jade_mark(book)
    legs=[l for l in book['legs'] if l['status']=='Open']
    if not legs: return dict(available=False,reason='No open legs')
    _,quotes=option_quotes(book['symbol'],legs,closing=True)
    if not quotes: return dict(available=False,reason='Waiting for fresh closing quotes and size on all open contracts')
    cash=round(sum(l['qty']*100*q[0] for l,q in zip(legs,quotes)),2)
    return dict(available=True,quotes=quotes,close_cash=cash,pnl=round(book['opening_cash']+cash+sum(e['cash'] for e in book['events']),2) if not book.get('stock_shares') and not any(e['shares'] for e in book['events']) else None)


def jade_mark(book):
    legs=[l for l in book['legs'] if l['status']=='Open']
    if not legs: return dict(available=False,reason='No open legs')
    expiry=legs[0]['expiry'].replace('-',''); mode=tuple((l['strike'],l['right']) for l in legs)
    snap=BROKER.chain(book['symbol'],expiry,mode)
    now=time.time(); prices=r.package_close(snap,legs,now)
    if not prices: return dict(available=False,reason='Waiting for fresh streaming prices and sufficient size on every open leg')
    cash=round(sum(l['qty']*100*q[0] for l,q in zip(legs,prices)),2)
    pnl=round(book['opening_cash']+cash,2); spot=snap.get('spot') if snap.get('spot_streaming') and 0<=now-snap.get('spot_at',0)<=25 else None
    original=len(legs)==3 and not book['events']
    return dict(available=True,quotes=prices,close_cash=cash,pnl=pnl if original else None,capture=pnl/book['opening_cash'] if original else None,spot=spot,short_put_breached=bool(spot and spot<book['legs'][0]['strike']),above_long_call=bool(spot and spot>book['legs'][2]['strike']))


def option_event(c,owner,book,event,d):
    legs=[l for l in book['legs'] if l['status']=='Open']; note=text(d.get('note')); when=s.now()
    fees=number(d.get('fees') or 0,0,100000)
    if event=='PackageClose':
        mark=option_mark(book)
        if not mark['available']: raise ValueError(mark['reason'])
        if mark['close_cash'] < -number(d.get('max_debit'),-1e9,1e9): raise ValueError('Package now costs more than your maximum paper debit')
        for leg,(price,stamp) in zip(legs,mark['quotes']):
            leg['status']='Close'
            book['events'].append(dict(event='Package close',date=when,leg=leg['index'],cash=round(leg['qty']*100*price,2),shares=0,quote_at=stamp,note=note))
        if fees: book['events'].append(dict(event='Fees',date=when,leg=None,cash=-fees,shares=0,note=note))
    elif event=='Settle':
        if not legs: raise ValueError('No open options to settle')
        expiry=min(l['expiry'] for l in legs); legs=[l for l in legs if l['expiry']==expiry]
        if expiry>s.day(): raise ValueError('Settlement is only available on or after expiration')
        spot=number(d.get('spot'),.000001)
        if not note: raise ValueError('Record the actual settlement source and any exercise/assignment exceptions in notes')
        for leg in legs:
            direction=1 if leg['right']=='C' else -1
            itm=round(direction*(spot-leg['strike']),4)>=.01
            shares=leg['qty']*100*direction if itm else 0
            action=('Exercise' if leg['qty']>0 else 'Assign') if itm else 'Expire'
            leg['status']=action
            book['events'].append(dict(event=action,date=when,leg=leg['index'],cash=round(-shares*leg['strike'],2),shares=shares,spot=spot,effective=expiry,note=note))
        if fees: book['events'].append(dict(event='Fees',date=when,leg=None,cash=-fees,shares=0,note=note))
    elif event=='Dividend':
        ex=iso(d.get('ex_date')); amount=number(d.get('amount'),.000001); today=s.day()
        if ex>today or not note: raise ValueError('Enter a past or current ex-date and source')
        if any(e.get('ex_date')==ex for e in book['events']): raise ValueError('Dividend already recorded for this date')
        shares=(book.get('stock_shares',0) if book['created'][:10]<ex else 0)+sum(e['shares'] for e in book['events'] if e.get('effective',e['date'][:10])<ex)
        if not shares: raise ValueError('No delivered share position before the ex-date in this ledger')
        book['events'].append(dict(event='Dividend',date=when,leg=None,cash=round(shares*amount,2),shares=0,ex_date=ex,note=note))
    else:
        shares=book.get('stock_shares',0)+sum(e['shares'] for e in book['events'])
        if not shares or legs: raise ValueError('Close or settle the options before flattening delivered shares')
        spot=number(d.get('spot'),.000001)
        if not note: raise ValueError('Record the actual share price source used for the paper flatten')
        book['events'].append(dict(event='Flatten shares',date=when,leg=None,cash=round(shares*spot-fees,2),shares=-shares,spot=spot,note=note))
    book['status']='Open' if any(l['status']=='Open' for l in book['legs']) else 'Closed'
    return s.put(c,owner,'option',book,book['id'])

def serve(on_start=None):
    s.init()
    host=os.getenv('TRADER_HOST','127.0.0.1'); port=int(os.getenv('PORT','8000'))
    with ThreadingHTTPServer((host,port),Web) as server:
        url=f'http://{host}:{server.server_port}'
        print(f'TraderLab running on {url}',flush=True)
        if on_start: on_start(url)
        server.serve_forever()


if __name__=='__main__': serve()
