import asyncio
import json
from datetime import date, datetime, timedelta, timezone
import random
from http.cookiejar import CookieJar
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener
from unittest.mock import patch

import app
import fundamentals as fund
import traderlab_cli as cli
import broker
import scanning
import github_workspace as gh
import universes
import research as r
import storage as s


class BrokerTests(unittest.IsolatedAsyncioTestCase):
    def test_port_config(self):
        self.assertEqual(broker.configured_ports(None),(4002,4001,7497,7496))
        self.assertEqual(broker.configured_ports('auto'),broker.DEFAULT_PORTS)
        self.assertEqual(broker.configured_ports('4050'),(4050,))
        with self.assertRaises(ValueError): broker.configured_ports('65536')

    def test_daily_duration_and_gateway_rejection(self):
        for days, duration in ((2,'2 D'),(365,'365 D'),(366,'2 Y'),(730,'2 Y'),(731,'3 Y')):
            self.assertEqual(broker.daily_history_duration(days),duration)
            broker.check_daily_duration(duration)
        for duration in ('366 D','53 W','13 M','19 M','0 Y','69 Y'):
            with self.assertRaises(broker.HistoryError): broker.check_daily_duration(duration)
        message="Error validating request.-'ReqHistoricalData(20)' : cause - Historical data request for durations longer than 12 months must be made in years.;]"
        error=broker.history_error(321,message)
        self.assertEqual((error.code,error.detail,error.retryable),(321,message,False))
        self.assertFalse(broker.history_error(10197,'No market data during competing session').retryable)
        self.assertTrue(broker.history_error(162,'Historical data request pacing violation').pacing)

    async def test_history_client_arguments_and_daily_wire_date(self):
        with patch.dict('os.environ',{'TRADER_IB_ENABLED':'0'}):
            gateway=broker.MarketGateway()
        calls=[]
        class Feed:
            def isConnected(self): return True
            async def reqHistoricalDataAsync(self,stock,**kwargs):
                calls.append((stock.symbol,kwargs))
                return [SimpleNamespace(date='20261223',open=100,high=105,low=95,close=101,volume=250000)]
        gateway.port=4002; gateway.loop=asyncio.get_running_loop(); gateway.contracts={}; gateway.ib=Feed()
        with self.assertRaisesRegex(broker.HistoryError,'Invalid IBKR daily duration'):
            await asyncio.to_thread(gateway.history,'SPY',duration='14 M')
        self.assertEqual(calls,[])
        rows=await asyncio.to_thread(gateway.history,'SPY',duration='2 Y',end='20261224-05:00:00')
        self.assertEqual(rows[0]['date'],'2026-12-23')
        self.assertEqual(calls,[('SPY',dict(endDateTime='20261224-05:00:00',durationStr='2 Y',barSizeSetting='1 day',
                                           whatToShow='TRADES',useRTH=True,formatDate=1,keepUpToDate=False,timeout=broker.HISTORY_REPLY_TIMEOUT))])

    async def test_history_resolves_only_rejected_descriptors_and_never_guesses(self):
        from ib_async import RequestError, Stock
        with patch.dict('os.environ', {'TRADER_IB_ENABLED':'0'}):
            gateway=broker.MarketGateway()
        class Feed:
            requests=[]
            lookups=[]
            def isConnected(self): return True
            async def reqHistoricalDataAsync(self, stock, **kwargs):
                self.requests.append((stock.symbol,stock.conId))
                if not stock.conId and stock.symbol!='NORMAL':
                    raise RequestError(1,200,'No security definition has been found')
                return [SimpleNamespace(date='20261224',open=100,high=105,low=95,close=101,volume=250000)]
            async def qualifyContractsAsync(self, stock):
                self.lookups.append(stock.symbol)
                if stock.symbol=='AMBIG': return [None]
                return [Stock(stock.symbol,'SMART','USD',conId=1234,primaryExchange='NASDAQ')]
        gateway.port=4002; gateway.loop=asyncio.get_running_loop(); gateway.contracts={}; gateway.ib=Feed()
        for symbol in ('NORMAL','RESOLVE','RESOLVE'):
            bars=await asyncio.to_thread(gateway.history,symbol,duration='2 D')
            self.assertEqual(bars[0]['date'],'2026-12-24')
        with self.assertRaisesRegex(broker.HistoryError,'could not resolve'):
            await asyncio.to_thread(gateway.history,'AMBIG',duration='2 D')
        self.assertEqual(gateway.ib.lookups,['RESOLVE','AMBIG'])
        self.assertEqual(gateway.ib.requests,[('NORMAL',0),('RESOLVE',0),('RESOLVE',1234),('RESOLVE',1234),('AMBIG',0)])
        self.assertNotIn('AMBIG',gateway.contracts)

    async def test_ib_async_waits_for_historical_end_and_owns_wire_cancellation(self):
        from ib_async import BarData, IB
        with patch.dict('os.environ',{'TRADER_IB_ENABLED':'0'}):
            gateway=broker.MarketGateway()
        gateway.port=4002; gateway.loop=asyncio.get_running_loop(); gateway.contracts={}; gateway.ib=IB()
        client=gateway.ib.client
        client._apiReady=True

        def respond(req_id, *args):
            bar=BarData(date='20261223',open=100,high=105,low=95,close=101,volume=250000)
            gateway.loop.call_later(.02,gateway.ib.wrapper.historicalData,req_id,bar)
            gateway.loop.call_later(.11,gateway.ib.wrapper.historicalDataEnd,req_id,'','')

        with patch.object(client,'reqHistoricalData',side_effect=respond) as send, patch.object(client,'cancelHistoricalData') as cancel:
            rows=await asyncio.to_thread(gateway.history,'GDDY',duration='4 D',end='20261224-05:00:00')
            self.assertEqual([b['date'] for b in rows],['2026-12-23'])
            self.assertEqual(send.call_count,1)
            cancel.assert_not_called()
            send.side_effect=None  # Simulate a request that never receives historicalDataEnd.
            with self.assertRaises(broker.HistoryError) as err:
                await asyncio.to_thread(gateway.history,'GE',duration='4 D',timeout=.03,end='20261224-05:00:00')
            self.assertTrue(err.exception.timed_out)
            cancel.assert_called_once_with(send.call_args.args[0])

    async def test_watchdog_late_start_disconnect_and_reconnect(self):
        with patch.dict('os.environ',{'TRADER_IB_ENABLED':'0'}):
            gateway=broker.MarketGateway()
        gateway.ports=broker.DEFAULT_PORTS
        gateway.client_id=47; gateway.data_type=1; gateway.wake=asyncio.Event()
        gateway.streams={}; gateway.chains={}; gateway.metadata={}; gateway.contracts={}
        calls=[]
        class MockIB:
            active_port=None
            ready=False
            async def connectAsync(self,host,port,**settings):
                calls.append((port,settings))
                if port!=self.active_port: raise ConnectionRefusedError()
                self.ready=True
            def reqMarketDataType(self,value): self.data_type=value
            def isConnected(self): return self.ready
            def disconnect(self): self.ready=False; gateway._disconnected()
        gateway.ib=MockIB()
        async def wait_for(check):
            for _ in range(100):
                if check(): return
                await asyncio.sleep(.005)
            self.fail('Watchdog did not reach expected state')
        with patch.object(broker,'RETRY_SECONDS',.03):
            task=asyncio.create_task(gateway._watch())
            try:
                await wait_for(lambda: len(gateway.errors)==4)
                gateway.ib.active_port=4001
                await wait_for(lambda: gateway.connected)
                self.assertEqual(gateway.info()['port'],4001)
                self.assertTrue(all(settings['readonly'] for _,settings in calls))
                gateway.streams['old']=True
                before=len(calls)
                gateway.ib.active_port=None
                gateway.ib.disconnect()
                self.assertFalse(gateway.connected)
                await wait_for(lambda: len(calls)>before)
                self.assertEqual(calls[before][0],4001)
                gateway.ib.active_port=4002
                await wait_for(lambda: gateway.generation==2)
                self.assertEqual(gateway.info()['port'],4002)
                self.assertEqual(gateway.streams,{})
            finally:
                task.cancel()
                with self.assertRaises(asyncio.CancelledError): await task


def session_bars(end='2026-03-31', n=60):
    return [dict(date=d,open=100,high=105,low=95,close=101,volume=250000) for d in scanning.session_dates(end,n)]


def cap_fixture():
    bars=[dict(date=d,open=40,high=41,low=39,close=40,volume=200000) for d in scanning.session_dates('2026-03-31',285)]
    for i,level in enumerate((39,36,33,29,22),start=len(bars)-6):
        bars[i].update(high=level,open=level-.3,close=level-2.8,low=level-3)
    bars[-1].update(open=20,low=19.8,close=22.5,high=23)
    benchmark=[dict(b,close=100+i,low=99+i,high=101+i,open=100+i) for i,b in enumerate(bars)]
    return bars,benchmark


def jade_fixture(stamp,when=None):
    expiry=((when or date.fromisoformat(s.day()))+timedelta(days=35)).strftime('%Y%m%d')
    def quote(right,strike,bid,ask,delta):
        return dict(expiry=expiry,right=right,strike=strike,bid=bid,ask=ask,delta=delta,bid_size=3,ask_size=3,quality='Streaming',bid_at=stamp,ask_at=stamp)
    return dict(expiry=expiry,spot=100,spot_at=stamp,spot_streaming=True,rows=[quote('P',95,1.20,1.25,-.23),quote('C',101,2.1,2.2,.45),quote('C',103,1,1.15,.33)])


class ResearchTests(unittest.TestCase):
    def test_ambiguous_candle_stops_first_and_respects_gap(self):
        b={'open':92,'high':125,'low':91,'close':120}
        self.assertEqual(r.simulate([b],1,100,95,110,1),-9)
        b={'open':108,'high':111,'low':80,'close':82}
        self.assertEqual(r.simulate([b],-1,100,105,90,1),-9)

    def test_excursions_have_independent_references(self):
        bars=[{'date':'2026-01-01','high':120,'low':80},{'date':'2026-01-02','high':105,'low':98},{'date':'2026-01-05','high':113,'low':101}]
        m=r.excursions(bars,100,1,'2026-01-01','2026-01-02',exit_price=102)
        self.assertEqual(m['during'],{'mfe':5,'mae':2,'bars':1})
        self.assertEqual(m['after'],{'mfe':11,'mae':1,'bars':1})

    def test_scan_short_inputs_are_safe(self):
        rng=random.Random(21)
        bars=[dict(open=100,high=105,low=90,close=rng.uniform(93,103),volume=250000) for i in range(400)]
        for n in (0,49,50,51,52,53,55,60,200,203,208,209,261,365,400):
            self.assertIsInstance(r.scans(bars[:n]),list)

    def test_margin_caps_and_financing(self):
        sample=dict(entry=100,risk=.10,side=1,pnl=1,bars=10)
        cash,two,four=r.margin_scenarios([sample],10000,1,10,3)
        self.assertEqual(cash['average_debit'],0)
        self.assertEqual(two['max_notional'],20000)
        self.assertEqual(four['max_notional'],40000)
        self.assertAlmostEqual(two['mean'],200-10000*.1*10/252,places=2)

    def test_ibkr_fundamentals_estimate_units(self):
        rows=[{'conid':123,'field_name':'LONG_TERM_GROWTH','display_value':'9.25%'},
              {'conid':'123','field_name':'BETA','display_value':'1.2'},
              {'conid':999,'field_name':'BETA','display_value':'5'}]
        self.assertEqual(fund.estimates(rows,123),{'eps_growth_5y':.0925,'beta':1.2})

    def test_history_rejects_duplicate_or_invalid_range(self):
        bar=dict(date='2026-01-02',open=100,high=101,low=99,close=100,volume=5)
        with self.assertRaises(ValueError): app.candles([bar,bar])
        with self.assertRaises(ValueError): app.candles([{**bar,'low':100.5}])

    def test_cap_grade_rules_reject_equal_low_and_old_collapse(self):
        bars,benchmark=cap_fixture()
        def eligible(grade, variant='tos', index=benchmark):
            return [e for _,_,_,e in r.grade_matches(bars,['cap'],grade,index,variant) if all(x['passed'] for x in e)]
        self.assertTrue(eligible(4)); self.assertTrue(eligible(4,'tc2000'))
        self.assertFalse(eligible(3,index=[]))
        bars[-1]['low']=bars[-2]['low']
        self.assertTrue(eligible(1)); self.assertTrue(eligible(1,'tc2000')); self.assertFalse(eligible(2))
        bars[-1]['low']=19.8
        bars[-95]['low']=17.5  # old, lower collapse not at TOS's fixed 120-bar offset
        self.assertTrue(eligible(2)); self.assertFalse(eligible(3))
        evidence=list(r.grade_matches(bars,['cap'],3,benchmark,'tos'))[0][-1]
        self.assertFalse(next(x['passed'] for x in evidence if '130' in x['rule']))

    def test_cap_indicator_alignment_and_liquidity_spike(self):
        bars,_=cap_fixture()
        for b in bars[-20:]: b['volume']=1000
        bars[-11]['volume']=15000000
        self.assertIn('Long',r.eligibility('cap',bars))
        self.assertFalse(r.execution_quality(r.liquidity(bars)))
        series={a['label']:a['values'] for a in r.chart_indicators('cap',bars)}
        self.assertIsNone(series['Williams %R (260)'][258]); self.assertLess(series['Williams %R (260)'][-2],-80)
        pre={a['label']:a['values'] for a in r.chart_indicators('cap',bars[:-1])}
        self.assertEqual(series['Williams %R (260)'][:-1],pre['Williams %R (260)'])

    def test_graded_history_plan(self):
        self.assertEqual(set(r.GRADE_RULES),set(r.MIN_BARS))
        self.assertLess(r.history_bars('fs'),r.history_bars('cap'))
        self.assertEqual(r.history_bars('cap',1,True),60)
        self.assertEqual(r.history_bars('bmr',2),131)
        self.assertEqual(scanning.session_coverage([{'date':'2027-02-01'}],('2026-06-02',)),{})

    def test_jade_discovery_requires_sided_fresh_quotes_and_delta(self):
        stamp=time.time(); chain=jade_fixture(stamp)
        rows=r.jade_candidates(chain,s.day(),stamp)
        self.assertEqual(len(rows),1)
        self.assertEqual((rows[0]['credit'],rows[0]['width'],rows[0]['upside'],rows[0]['max_qty']),(2.15,2,.15,3))
        self.assertFalse(r.jade_candidates(chain,s.day(),stamp+26))
        chain['rows'][0]['bid_at']=stamp-26
        self.assertFalse(r.jade_candidates(chain,s.day(),stamp))
        chain['rows'][0]['bid_at']=stamp; chain['rows'][0]['delta']=-.26
        self.assertFalse(r.jade_candidates(chain,s.day(),stamp))


class ApiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.tmp=tempfile.TemporaryDirectory(dir=s.ROOT/'tests')
        cls.patch=patch.multiple(s,DATA=Path(cls.tmp.name)); cls.patch.start()
        cls.env=patch.dict('os.environ',{'TRADER_ADMIN_PASSWORD':'test-primary-secret','TRADER_ADMIN_SECOND_PASSWORD':'test-another-secret'}); cls.env.start()
        s.init(); app.ATTEMPTS.clear()
        class Quiet(app.Web):
            def log_message(self,*args): pass
        cls.server=app.ThreadingHTTPServer(('127.0.0.1',0),Quiet)
        cls.thread=threading.Thread(target=cls.server.serve_forever,daemon=True); cls.thread.start()
        cls.base='http://127.0.0.1:'+str(cls.server.server_port)

    def setUp(self):
        # Each case has its own authentication-attempt budget.
        app.ATTEMPTS.clear()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown(); cls.server.server_close(); cls.thread.join(); cls.env.stop(); cls.patch.stop(); cls.tmp.cleanup()

    @staticmethod
    def client(): return build_opener(HTTPCookieProcessor(CookieJar()))

    def call(self,client,route,data=None,code=200,token=True):
        body=None if data is None else json.dumps(data).encode(); headers={'Content-Type':'application/json'}
        if token: headers['X-Trader-Request']='1'
        try: response=client.open(Request(self.base+'/api/'+route,data=body,headers=headers),timeout=8)
        except HTTPError as exc: response=exc
        with response:
            self.assertEqual(response.code,code)
            raw=response.read()
            return json.loads(raw) if response.headers.get_content_type()=='application/json' else raw.decode('utf-8-sig')

    def wait_scan(self,client,job):
        result=self.wait_job(client,job)
        self.assertEqual(result['state'],'done',result.get('message'))
        self.assertEqual(result['report']['coverage'],'complete')
        return result['report']

    def wait_job(self,client,job):
        for _ in range(250):
            result=self.call(client,'scan_job?id='+job['id'])
            if result['state'] in ('done','error'): return result
            time.sleep(.02)
        self.fail('Scan did not reach a terminal state')

    def test_fundamentals_browser_job_cache_and_account_scope(self):
        client,other=self.client(),self.client()
        self.call(client,'fundamentals?symbol=MSFT',code=401)
        self.call(client,'signup',{'name':'fund-owner','password':'fund-test-password'})
        self.call(other,'signup',{'name':'fund-other','password':'fund-test-password'})
        with patch.object(app.Web,'local_setup',return_value=False):
            self.call(client,'fundamentals',{'symbol':'MSFT'},403)
        with patch.object(app.BROKER,'fundamentals_conid',return_value=272093) as resolve, patch.object(fund,'browser_fetch',return_value={'estimates':{'beta':1.2},'statements':{}}) as fetch:
            self.assertIsNone(self.call(client,'fundamentals?symbol=MSFT')['record'])
            fetch.assert_not_called()
            self.assertEqual(self.call(client,'fundamentals',{'symbol':'MSFT'})['job']['state'],'running')
            for _ in range(100):
                result=self.call(client,'fundamentals?symbol=MSFT')
                if result['job'].get('state')=='done': break
                time.sleep(.01)
            self.assertFalse(result['stale'])
            self.assertEqual(result['record']['estimates']['beta'],1.2)
            self.call(client,'fundamentals',{'symbol':'MSFT'})
            fetch.assert_called_once()
            resolve.assert_called_once_with('MSFT')
            self.assertIsNone(self.call(other,'fundamentals?symbol=MSFT')['record'])
            with s.db() as db:
                self.assertFalse(any(row['kind'].startswith('fundamentals') for row in gh.snapshot(db)['records']))

    def test_cli_signin_read_scan_and_logout(self):
        self.call(self.client(),'signup',{'name':'cli-user','password':'cli-test-password'})
        with patch.object(cli,'SESSION_DIR',s.DATA), patch.object(cli.sys.stdin,'isatty',return_value=True), patch.object(cli.sys.stderr,'isatty',return_value=True), patch.object(cli,'getpass',return_value='cli-test-password'):
            client=cli.Client(self.server.server_port)
            with self.assertRaisesRegex(ValueError,'HTTP 401'):
                client.request('dashboard')
            self.assertEqual(client.login('cli-user')['name'],'cli-user')
            self.assertEqual(client.request('strategy_guide',{'key':'cap'})[0]['strategy']['key'],'cap')
            job=client.request('scan',data={'strategy':'cap','symbols':'SPY','fetch':False})[0]
            self.assertEqual(client.request('scan_job',{'id':job['id']})[0]['id'],job['id'])
            old=client.file.read_text(encoding='ascii')
            client.logout()
            self.assertFalse(client.file.exists())
            # A copied old session may not be used after server-side revocation.
            client.file.write_text(old,encoding='ascii')
            try:
                with self.assertRaisesRegex(ValueError,'HTTP 401'):
                    client.request('dashboard')
            finally:
                client.file.unlink()

    def test_auth_first_and_scanner_uses_only_imported_data(self):
        c=self.client(); self.assertIsNone(self.call(c,'session')['name'])
        self.call(c,'dashboard',code=401)
        self.call(c,'signup',{'name':'scanner','password':'scanner-test-password','capital':25000})
        dash=self.call(c,'dashboard'); self.assertEqual((dash['pnl'],dash['closed'],dash['equity']),(0,0,0)); self.assertEqual(dash['signals'],[]); self.assertIsNone(dash['portfolio']); self.assertEqual(self.call(c,'portfolios'),[])
        self.assertEqual(self.call(c,'history?symbol=SPY')['bars'],[])
        self.assertEqual(self.call(c,'chain?symbol=SPY').get('rows',[]),[])
        candles='date,open,high,low,close,volume\n'+'\n'.join(f'{d},100,105,95,101,250000' for d in scanning.session_dates('2026-03-31',90))
        self.call(c,'import',{'symbol':'SPY','csv':candles})
        out=self.wait_scan(c,self.call(c,'scan',{'universe':'imported','strategy':'smr','date':'2026-03-31'})); self.assertEqual(out['checked'],1); self.assertEqual(out['eligible']['smr'][0]['symbol'],'SPY')
        self.assertEqual(self.call(c,'scan_runs')[0]['id'],out['id'])
        m=self.call(c,'manual_signal',{'strategy':'trend','symbol':'SPY','side':'Long','date':'2026-02-03','price':100,'note':'Paper observation'})
        self.call(c,'signal',{'id':m['id'],'status':'Missed','note':''},400)
        self.call(c,'signal',{'id':m['id'],'status':'Missed','note':'Was asleep'})
        self.assertEqual(self.call(c,'review')['missed'][0]['metrics']['after']['bars'],5)
        self.call(c,'experiment',{'delta':10,'hold':10,'cost_bps':5},400)

    def test_portfolio_isolation_and_rename(self):
        c=self.client(); self.call(c,'signup',{'name':'portfolio','password':'portfolio-test-pass'})
        main=self.call(c,'portfolio',{'name':'Main','capital':100000})['id']
        p=self.call(c,'portfolio',{'name':'Options research','capital':25000}); pid=p['id']
        self.assertEqual(self.call(c,'dashboard?portfolio='+pid)['equity'],25000)
        self.call(c,'portfolio',{'portfolio':pid,'action':'rename','name':'Options and stocks'})
        self.assertEqual(next(x for x in self.call(c,'portfolios') if x['id']==pid)['name'],'Options and stocks')
        t=self.call(c,'trade',{'portfolio':pid,'symbol':'AAPL','side':'Long','entry':100,'stop':95,'target':110,'qty':5})
        self.assertEqual(self.call(c,'trades?portfolio='+main),[])
        self.assertEqual(self.call(c,'trades?portfolio='+pid)[0]['id'],t['id'])
        self.call(c,'close',{'id':t['id'],'portfolio':main,'price':105},404)
        self.call(c,'close',{'id':t['id'],'portfolio':pid,'price':105})
        self.assertEqual(self.call(c,'dashboard?portfolio='+main)['pnl'],0)
        self.assertGreater(self.call(c,'dashboard?portfolio='+pid)['pnl'],0)

        self.call(c,'portfolio',{'portfolio':pid,'action':'delete','confirm':'Wrong'},400)
        self.call(c,'portfolio',{'portfolio':pid,'action':'delete','confirm':'Options and stocks'})
        self.call(c,'trades?portfolio='+pid,code=404)
        self.assertEqual([x['id'] for x in self.call(c,'portfolios')],[main])
        self.call(c,'portfolio',{'portfolio':main,'action':'delete','confirm':'Main'})
        self.assertIsNone(self.call(c,'dashboard')['portfolio'])

    def test_isolation_paper_fills_and_account_errors(self):
        a,b=self.client(),self.client()
        self.call(a,'signup',{'name':'paper1','password':'a-strong-test-password'},403,token=False)
        self.call(a,'signup',{'name':'paper1','password':'a-strong-test-password'})
        self.call(b,'signup',{'name':'paper2','password':'another-test-password'})
        self.assertEqual(self.call(a,'chain?symbol=SPY')['source'],'IBKR')
        self.call(a,'portfolio',{'name':'Paper','capital':100000})
        self.call(b,'portfolio',{'name':'Independent','capital':100000})
        d={'symbol':'AAPL','side':'Long','entry':100,'stop':95,'target':110,'bid':99.95,'ask':100.05,'liquidity':20,'fees':2}
        t=self.call(a,'trade',d); self.assertEqual(t['qty'],20); self.assertGreater(t['entry'],100.05)
        self.assertEqual(self.call(b,'trades'),[])
        self.call(b,'close',{'id':t['id'],'price':105},404)
        closed=self.call(a,'close',{'id':t['id'],'price':105,'fees':1}); self.assertEqual(closed['pnl'],round((105-t['entry'])*20-3,2))
        self.call(a,'admin',code=403)
        self.call(a,'strategy',{'key':'trend','version':'2.0','rule':'Variant'}); self.call(a,'strategy',{'key':'trend','version':'2.0','rule':'Overwrite'},400)
        self.assertFalse(any(v['version']=='2.0' for v in self.call(b,'strategies')))

    def test_options_lifecycle_and_admin_backfill(self):
        c=self.client(); self.call(c,'signup',{'name':'options','password':'options-test-password'})
        own=self.call(c,'portfolio',{'name':'Research','capital':100000})['id']
        expiry=(date.today()+timedelta(days=30)).isoformat(); book=self.call(c,'option',{'symbol':'SPY','legs':[{'qty':-1,'right':'P','expiry':expiry,'premium':2,'strike':100}]})
        self.assertEqual(book['opening_cash'],200)
        self.call(c,'lifecycle',{'id':book['id'],'leg':0,'event':'Expire','spot':98},400)
        event=self.call(c,'lifecycle',{'id':book['id'],'leg':0,'event':'Assign','spot':98})['events'][0]
        self.assertEqual((event['cash'],event['shares']),(-10000,100))
        admin=self.client(); self.call(admin,'login',{'name':'admin','password':'test-primary-secret'},403)
        self.call(admin,'login',{'name':'options','password':'test-primary-secret','second':'test-another-secret'},403)
        nonce=self.call(admin,'admin-challenge',{'name':'options','password':'test-primary-secret'})['challenge']
        self.call(admin,'admin-login',{'challenge':nonce,'password':'wrong'},403)
        self.call(admin,'admin-login',{'challenge':nonce,'password':'test-another-secret'},403)
        nonce=self.call(admin,'admin-challenge',{'name':'options','password':'test-primary-secret'})['challenge']
        info=self.call(admin,'admin-login',{'challenge':nonce,'password':'test-another-secret','name':'admin'})
        self.assertEqual((info['name'],info['admin']),('options',True))
        self.assertEqual(self.call(admin,'portfolios')[0]['id'],own)
        self.assertFalse(self.call(c,'session')['admin'])
        action=self.call(admin,'admin',{'action':'backfill','reason':'Missed entry while away','symbol':'SPY','side':'Long','date':'2026-01-02','exit_date':'2026-01-05','entry':100,'stop':95,'target':110,'qty':20,'exit':103})
        self.assertEqual(action['after']['pnl'],60)
        edit=self.call(admin,'admin',{'action':'correct','reason':'Correct exit','id':action['after']['id'],'exit':104})
        self.assertEqual(edit['before']['pnl'],60); self.assertEqual(edit['after']['pnl'],80)


    def test_auto_universe_and_guides(self):
        c=self.client(); self.call(c,'signup',{'name':'universes','password':'universe-test-pass'})
        with s.db() as db:
            for ticker in ('SPY','AMD','META'):
                s.put(db,'universes','history',dict(bars=session_bars(n=365),source='Imported CSV'),ticker)
        with patch.object(universes,'members',side_effect=lambda u:(['SPY'] if u=='sp500' else ['AMD','META'],u,False)) as source:
            default=self.wait_scan(c,self.call(c,'scan',{'strategy':'base','date':'2026-03-31'}))
            filtered=self.wait_scan(c,self.call(c,'scan',{'strategy':'smr','date':'2026-03-31'}))
            self.assertEqual((default['requested'],filtered['requested']),(1,2))
            self.assertEqual([x.args[0] for x in source.call_args_list],['sp500','us'])
        for strategy in self.call(c,'strategies'):
            self.assertGreaterEqual(len(self.call(c,'strategy_guide?key='+strategy['key'])['sections']),3)

    def test_watchlist_modes_and_signal_grade_upgrade(self):
        c=self.client(); self.call(c,'signup',{'name':'gradewatch','password':'grade-watchlist-password'})
        bars,benchmark=cap_fixture(); day=bars[-1]['date']
        if date.fromisoformat(day).weekday()>=5:
            shift=date.fromisoformat(day).weekday()-4
            for bar in bars+benchmark: bar['date']=(date.fromisoformat(bar['date'])-timedelta(days=shift)).isoformat()
            day=bars[-1]['date']
        with s.db() as db:
            for symbol,candles in [('WASH',bars),('SPX',benchmark)]:
                s.put(db,'gradewatch','history',dict(bars=candles,source='Imported CSV'),symbol)
        opts=dict(strategy='cap',universe='custom',symbols='WASH',date=day)
        eligibility=self.wait_scan(c,self.call(c,'scan',{**opts,'output':'eligible','watchlist_name':'Candidates later'}))
        self.assertEqual(eligibility['matches'],0); self.assertTrue(eligibility['watchlist_id'])
        report=self.wait_scan(c,self.call(c,'scan',{**opts,'output':'matched','grade':4}))
        self.assertEqual(report['matches'],1); self.assertEqual(self.call(c,'signals'),[])
        copied=self.call(c,'scan_watchlists',{'scan_id':report['id'],'source':'matched','name':'Review later'})
        self.assertEqual(copied['symbols'],['WASH'])
        self.wait_scan(c,self.call(c,'scan',{**opts,'universe':'saved:'+copied['id'],'symbols':''}))
        sig=self.call(c,'signals')[0]; self.assertEqual(sig['scan']['grade'],1)
        self.call(c,'signal',{'id':sig['id'],'note':'Keep this review','status':'Verified'})
        self.wait_scan(c,self.call(c,'scan',{**opts,'grade':4}))
        sig=self.call(c,'signals')[0]; self.assertEqual((sig['scan']['grade'],sig['status'],sig['note']),(4,'Verified','Keep this review'))
        chart=self.call(c,'history?symbol=WASH&strategy=cap')
        self.assertEqual(len(chart['indicators'][0]['values']),len(bars))
        other=self.client(); self.call(other,'signup',{'name':'unrelated','password':'other-grade-password'})
        self.call(other,'scan',{**opts,'universe':'saved:'+copied['id']},400)

    def test_jade_paper_ticket_reprices_and_closes_atomically(self):
        c=self.client(); self.call(c,'signup',{'name':'jadepaper','password':'jade-test-account'})
        portfolio=self.call(c,'portfolio',{'name':'Paper','capital':30000})['id']
        other=self.call(c,'portfolio',{'name':'Other','capital':10000})['id']
        chain=jade_fixture(time.time()); expiry=date.fromisoformat(f"{chain['expiry'][:4]}-{chain['expiry'][4:6]}-{chain['expiry'][6:]}").isoformat()
        d=dict(strategy='jade',symbol='SPY',portfolio=portfolio,expiry=expiry,qty=1,put=95,short_call=101,long_call=103,credit_floor=2.15,buying_power=1500,fees=1,reviewed=True)
        with patch.object(app.BROKER,'chain',return_value=chain):
            self.assertEqual(len(self.call(c,'jade_scan?symbol=SPY')['candidates']),1)
            self.call(c,'option',{**d,'credit_floor':2.16},400)
            self.call(c,'option',{**d,'buying_power':3000},400)
            book=self.call(c,'option',d)
            self.assertEqual((book['opening_cash'],book['upside'],book['risk_reserve']),(214,14,9286))
            self.call(c,f"jade_position?id={book['id']}&portfolio={other}",code=404)
            args=dict(event='PackageClose',id=book['id'],portfolio=portfolio,max_debit=10)
            self.call(c,'lifecycle',args,400)
            self.assertEqual(self.call(c,'option?portfolio='+portfolio)[0]['events'],[])
            closed=self.call(c,'lifecycle',{**args,'max_debit':300})
            self.assertEqual(closed['status'],'Closed'); self.assertEqual(len(closed['events']),3)
            self.assertAlmostEqual(sum(e['cash'] for e in closed['events']),-245)

    def run_direct_scan(self,owner,client,keys,budget=3,**settings):
        updates={}
        scanning.run(owner,{**dict(universe='custom',strategy='fs',date='2026-03-31',symbols=keys,fetch=True),**settings},
                     owner+'-run',updates.update,client,app.candles,app.make_signal,time.monotonic()+budget)
        return updates

    def test_parallel_history_and_incremental_cache(self):
        bars=session_bars()
        lock=threading.Lock()
        class History:
            connected=True
            calls=[]
            active=0
            peak=0
            def history(self,key,*,duration,timeout,end):
                with lock:
                    self.calls.append((key,duration)); self.end=end; self.active+=1; self.peak=max(self.peak,self.active)
                try:
                    time.sleep(.03)
                    return bars[-1:] if duration=='2 D' else bars
                finally:
                    with lock: self.active-=1
        history=History()
        with s.db() as c: s.put_broker_history(c,'AAA',dict(bars=bars[:-1],source='IBKR daily history'))
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000):
            first=self.run_direct_scan('speed',history,['AAA','BBB','CCC'])['report']
            self.assertEqual(first['fetched'],3)
            self.assertEqual(first['incremental'],1)
            self.assertGreater(history.peak,1)
            self.assertEqual(dict(history.calls),{'AAA':'2 D','BBB':'72 D','CCC':'72 D'})
            self.assertEqual(history.end,'20260401-04:00:00')
            second=self.run_direct_scan('speed',history,['AAA','BBB','CCC'])['report']
            self.assertEqual(second['cached'],3)
            self.assertEqual(len(history.calls),3)
        with s.db() as c: self.assertEqual(len(s.cached_broker_history(c,'AAA')['bars']),60)

    def test_scan_continues_past_target_without_dropping_tickers(self):
        bars=session_bars()
        class SlowHistory:
            connected=True
            def history(self,key,*,duration,timeout,end):
                if key=='SLOW': time.sleep(.6)
                return bars
        start=time.monotonic()
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000):
            report=self.run_direct_scan('deadline',SlowHistory(),['FAST','SLOW'],budget=.25)['report']
        self.assertGreaterEqual(time.monotonic()-start,.6)
        self.assertTrue(report['target_exceeded'])
        self.assertEqual(report['coverage'],'complete')
        self.assertEqual(report['checked'],2)
        with s.db() as c:
            self.assertIsNotNone(s.cached_broker_history(c,'FAST'))
            self.assertIsNotNone(s.get(c,'deadline','scan_runs',report['id']))

    def test_slow_history_drains_instead_of_cancelling_and_keeps_every_symbol(self):
        bars=session_bars()
        first_wave=threading.Event(); release=threading.Event(); lock=threading.Lock()
        class Feed:
            connected=True
            calls=[]
            active=peak=0
            def history(self,key,*,duration,end,timeout):
                with lock:
                    self.calls.append((key,timeout)); self.active+=1; self.peak=max(self.active,self.peak)
                    if len(self.calls)==4: first_wave.set()
                try:
                    if not release.wait(3): raise AssertionError('test did not release broker')
                    return bars
                finally:
                    with lock: self.active-=1
        feed=Feed(); updates={}; drained=threading.Event()
        def update(**kwargs):
            updates.update(kwargs)
            if 'letting open requests finish' in kwargs.get('message',''): drained.set()
        with patch.multiple(scanning,HISTORY_START=4,HISTORY_START_RATE=1000,REQUESTS_PER_SECOND=1000,HISTORY_SLOW_SECONDS=.08):
            pool=scanning.ThreadPoolExecutor(max_workers=1)
            try:
                task=pool.submit(scanning.run,'slowwave',dict(universe='custom',strategy='fs',symbols=['SLOW'+str(i) for i in range(12)],fetch=True,date='2026-03-31'),
                                 'slowwave-run',update,feed,app.candles,app.make_signal,time.monotonic()+.06)
                self.assertTrue(first_wave.wait(1))
                self.assertTrue(drained.wait(1))
                self.assertEqual(len(feed.calls),4)
                self.assertEqual(scanning.history_dispatch(feed).snapshot()['limit'],2)
                release.set(); task.result(timeout=3)
            finally:
                release.set(); pool.shutdown()
        report=updates['report']
        self.assertEqual((report['checked'],report['history_requests'],report['history_timeouts'],report['history_retries']),(12,12,0,0))
        self.assertTrue(report['target_exceeded'])
        self.assertEqual({timeout for _,timeout in feed.calls},{scanning.HISTORY_REPLY_TIMEOUT})

    def test_history_dispatch_shares_active_reads_and_backs_off_on_pacing(self):
        gate=threading.Event()
        class Feed:
            connected=True
            def history(self,key,**kwargs):
                gate.wait(2)
                if key=='THROTTLED': raise broker.history_error(162,'historical data pacing violation')
                return [key]
        feed=Feed(); controller=scanning.history_dispatch(feed)
        with patch.multiple(scanning,HISTORY_START_RATE=1000,REQUESTS_PER_SECOND=1000):
            pending=controller.submit(feed,'THROTTLED','4 D','end')
            self.assertIs(controller.submit(feed,'THROTTLED','4 D','end'),pending)
            self.assertIsNone(controller.submit(feed,'THROTTLED','2 D','end'))
            gate.set()
            with self.assertRaises(broker.HistoryError): pending.result(timeout=1)
            for _ in range(100):
                if controller.snapshot()['backoff_seconds']: break
                time.sleep(.002)
            self.assertGreater(controller.snapshot()['backoff_seconds'],0)
            self.assertIsNone(controller.submit(feed,'NEXT','4 D','end'))

    def test_separate_gaps_do_not_redownload_the_complete_middle(self):
        bars=session_bars(n=60)
        gap_indices=[12,59]
        gaps={bars[i]['date']:bars[i] for i in gap_indices}
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((duration,end))
                day=sorted(gaps)[-len(self.calls)]
                return [gaps[day]]
        feed=Feed()
        with s.db() as db:
            s.put_broker_history(db,'GAPPAIR',dict(bars=[b for b in bars if b['date'] not in gaps],source='IBKR daily history'))
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000):
            report=self.run_direct_scan('gappair',feed,['GAPPAIR'])['report']
        self.assertEqual(report['history_requests'],2)
        self.assertEqual(feed.calls,[scanning.history_request((d,),scanning.exchange_now().date().isoformat()) for d in reversed(sorted(gaps))])

    def test_cold_fetch_overlaps_cached_evaluation_and_is_shared(self):
        bars=session_bars()
        begun=threading.Event(); evaluated=threading.Event()
        class Market:
            connected=True
            calls=[]
            def history(self,key,**kwargs):
                self.calls.append(key); begun.set()
                evaluated.wait(1)
                return bars
        with s.db() as db: s.put(db,'pipeline','history',dict(bars=bars,source='Imported CSV'),'WARM')
        original=r.grade_matches
        def measure(data,*args):
            self.assertTrue(begun.wait(.4),'cold IO should start before cache evaluation finishes')
            evaluated.set()
            return original(data,*args)
        market=Market()
        with patch.object(r,'grade_matches',side_effect=measure), patch.object(scanning,'HISTORY_START_RATE',1000):
            first=self.run_direct_scan('pipeline',market,['COLD','WARM'])['report']
            self.assertEqual((first['cached'],first['fetched']), (1,1))
        with s.db() as db:
            self.assertEqual(s.market_history(db,'another','COLD')['bars'],bars)
            self.assertIsNone(s.market_history(db,'another','WARM'))
            priv=[{**bars[-1],'close':102}]
            s.put(db,'another','history',dict(bars=priv,source='Imported CSV'),'COLD')
            self.assertEqual(s.market_history(db,'another','COLD')['bars'],priv)
        with patch.object(scanning,'HISTORY_START_RATE',1000):
            second=self.run_direct_scan('third',market,['COLD'])['report']
        self.assertEqual((market.calls,second['broker_cache_reused']),(['COLD'],1))

    def test_calendar_holiday_and_early_close(self):
        utc=lambda d,h,m: datetime(2026,12,d,h,m,tzinfo=timezone.utc)
        self.assertEqual(scanning.last_session('2026-12-25',utc(26,18,0)),date(2026,12,24))
        self.assertEqual(scanning.last_session('2026-12-24',utc(24,18,14)),date(2026,12,23))
        self.assertEqual(scanning.last_session('2026-12-24',utc(24,18,15)),date(2026,12,24))
        self.assertNotIn('2025-01-09',scanning.session_dates('2025-01-10',5))
        self.assertNotIn('2026-04-03',scanning.session_dates('2026-04-06',5))

    def test_interior_gap_repair_retries_stale_bars_and_ignores_legacy_marker(self):
        bars=session_bars(); missing=bars[55]
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((duration,end))
                return [bars[54]] if len(self.calls)==1 else [missing]
        feed=Feed()
        with s.db() as db:
            s.put_broker_history(db,'GAP',dict(bars=bars[:55]+bars[56:],source='IBKR daily history',scan_attempts={'2026-03-31':500}))
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000,RETRY_DELAY=.01,HISTORY_IDENTICAL_DELAY=.03):
            first=self.run_direct_scan('gap',feed,['GAP'])['report']
            second=self.run_direct_scan('gap2',feed,['GAP'])['report']
        _,end=scanning.history_request((missing['date'],),'2026-03-31')
        self.assertEqual(feed.calls,[('2 D',end),('4 D',end)])
        self.assertEqual((first['incremental'],second['history_requests']),(1,0))

    def test_truncated_fetch_requests_only_missing_older_interval(self):
        bars=session_bars()
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((duration,end))
                return bars[-20:] if len(self.calls)==1 else bars[-50:-20]
        feed=Feed()
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000):
            result=self.run_direct_scan('truncate',feed,['TRUNC'])['report']
        self.assertEqual(result['history_requests'],2)
        self.assertEqual(feed.calls[1],scanning.history_request(tuple(b['date'] for b in bars[-50:-20]),'2026-03-31'))

    def test_spy_scope_cold_capitulation_and_warm_all_strategies(self):
        c=self.client(); self.call(c,'signup',{'name':'scope','password':'coverage-test-password'})
        day='2026-12-23'; bars=session_bars(day,480)
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((key,duration,end))
                broker.check_daily_duration(duration)
                return bars
        feed=Feed()
        with s.db() as db: db.execute("DELETE FROM broker_history WHERE symbol='SPY'")
        with patch.object(scanning,'exchange_now',return_value=datetime(2026,12,24,15,tzinfo=timezone.utc)), patch.object(app,'BROKER',feed), patch.object(universes,'members') as members:
            self.call(c,'scan',dict(strategy='cap',symbols='SPY',universe='sp500',date=day,fetch=True),400)
            first=self.wait_job(c,self.call(c,'scan',dict(strategy='cap',symbols='SPY',date=day,grade=3,fetch=True)))
            self.assertEqual((first['state'],first['checked'],first['total']),('done',1,1))
            self.assertEqual(first['scope']['symbols'],['SPY'])
            self.assertEqual(first['report']['session'],day)
            report=self.wait_scan(c,self.call(c,'scan',dict(symbols='SPY',date=day,grade=3,fetch=True)))
            self.assertEqual((report['checked'],report['history_requests'],report['broker_cache_reused']),(1,0,1))
            with s.db() as db: db.execute("DELETE FROM broker_history WHERE symbol='SPY'")
            cold=self.wait_scan(c,self.call(c,'scan',dict(symbols='SPY',date=day,grade=3,fetch=True)))
            self.assertEqual((cold['checked'],cold['history_requests'],cold['benchmark']),(1,1,'SPY'))
            members.assert_not_called()
        self.assertEqual(feed.calls,[('SPY','2 Y','20261224-05:00:00')]*2)

    def test_full_sp500_scope_refreshes_only_missing_session(self):
        c=self.client(); self.call(c,'signup',{'name':'refresh503','password':'coverage-test-password'})
        day='2026-12-23'; bars=session_bars(day,261)
        symbols=[f'T{i:03d}' for i in range(503)]
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((key,duration,end))
                broker.check_daily_duration(duration)
                return bars if duration=='2 Y' else bars[-1:]
        feed=Feed()
        with s.db() as db:
            for key in symbols[1:]: s.put_broker_history(db,key,dict(bars=bars[:-1],source='IBKR daily history'))
        with patch.object(scanning,'exchange_now',return_value=datetime(2026,12,24,15,tzinfo=timezone.utc)), patch.object(universes,'members',return_value=(symbols,'S&P 500',False)), patch.object(app,'BROKER',feed), patch.multiple(scanning,REQUESTS_PER_SECOND=10000,HISTORY_START_RATE=10000):
            args=dict(strategy='cap',universe='sp500',date=day,fetch=True)
            report=self.wait_scan(c,self.call(c,'scan',args))
            self.assertEqual((report['checked'],report['history_requests'],report['incremental']),(503,503,502))
            repeat=self.wait_scan(c,self.call(c,'scan',args))
            self.assertEqual((repeat['checked'],repeat['history_requests']),(503,0))
        expected={(key,'2 D' if i else '2 Y','20261224-05:00:00') for i,key in enumerate(symbols)}
        self.assertEqual(set(feed.calls),expected)

    def test_request_rejection_reports_actual_error_without_repeating_503_times(self):
        c=self.client(); self.call(c,'signup',{'name':'validation','password':'coverage-test-password'})
        symbols=[f'T{i:03d}' for i in range(503)]
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((key,duration))
                raise broker.history_error(321,'Historical data request for durations longer than 12 months must be made in years.')
        feed=Feed()
        with patch.object(universes,'members',return_value=(symbols,'S&P 500',False)), patch.object(app,'BROKER',feed), patch.object(s,'cached_broker_history',return_value=None), patch.multiple(scanning,REQUESTS_PER_SECOND=10000,HISTORY_START_RATE=10000):
            j=self.wait_job(c,self.call(c,'scan',dict(strategy='cap',universe='sp500',date='2026-03-31',fetch=True,history_source='ibkr')))
        self.assertEqual((j['state'],j['checked'],j['total']),('error',0,503))
        self.assertEqual(len(j['blockers']),503)
        self.assertLessEqual(len(feed.calls),scanning.HISTORY_WORKERS)
        self.assertEqual(j['blockers'][-1]['request']['duration'],'2 Y')
        self.assertEqual(j['blockers'][-1]['provider_error']['code'],321)
        self.assertIn('must be made in years',j['blockers'][-1]['provider_error']['detail'])
        self.assertIn('Main blocker',j['message'])
        self.assertEqual(self.call(c,'scan_runs'),[])

    def test_explicit_ibkr_history_selection_does_not_overwrite_private_csv(self):
        c=self.client(); self.call(c,'signup',{'name':'sourcetest','password':'coverage-test-password'})
        bars=session_bars()
        with s.db() as db:
            s.put(db,'sourcetest','history',dict(source='Imported CSV',bars=bars[:-1]),'SPY')
            s.put_broker_history(db,'SPY',dict(source='IBKR daily history',bars=bars))
        args=dict(strategy='smr',symbols='SPY',date=bars[-1]['date'],fetch=False)
        preferred=self.wait_job(c,self.call(c,'scan',args))
        self.assertEqual(preferred['state'],'error')
        self.assertEqual(preferred['checked'],0)
        report=self.wait_scan(c,self.call(c,'scan',dict(args,history_source='ibkr')))
        self.assertEqual((report['checked'],report['history_source'],report['data_sources']),(1,'ibkr',{'IBKR daily history':1}))
        self.assertEqual(self.call(c,'history?symbol=SPY&history_source=ibkr')['bars'],bars)
        self.assertEqual(self.call(c,'history?symbol=SPY')['bars'],bars[:-1])

    def test_invalid_bar_does_not_discard_valid_download_and_repairs_gap(self):
        bars=session_bars(); index=55
        class Feed:
            connected=True
            calls=[]
            def history(self,key,*,duration,end,timeout):
                self.calls.append((duration,end))
                if len(self.calls)==1: return bars[:index]+[dict(bars[index],volume=-1)]+bars[index+1:]
                return [bars[index]]
        feed=Feed()
        with patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000):
            result=self.run_direct_scan('invalidbar',feed,['INVALID'])['report']
        self.assertEqual((result['checked'],result['invalid_ibkr_bars'],result['history_requests']),(1,1,2))
        self.assertEqual(feed.calls[1],scanning.history_request((bars[index]['date'],),'2026-12-24'))
        with s.db() as db: self.assertEqual(s.cached_broker_history(db,'INVALID')['bars'],bars)

    def test_unresolved_scan_saves_no_signals_reports_or_watchlists(self):
        c=self.client(); self.call(c,'signup',{'name':'coverage','password':'coverage-test-password'})
        bars,_=cap_fixture()
        class Feed:
            connected=True
            calls=[]
            def history(self,key,**kwargs):
                self.calls.append(key)
                if key=='DENIED': raise broker.history_error(162,'No market data permissions')
                return bars if key=='PASS' else bars[-30:-1]
        feed=Feed()
        with patch.object(app,'BROKER',feed), patch.multiple(scanning,REQUESTS_PER_SECOND=1000,HISTORY_START_RATE=1000,RETRY_DELAY=.01,HISTORY_IDENTICAL_DELAY=.03):
            for output in ('entries','matched'):
                j=self.wait_job(c,self.call(c,'scan',dict(strategy='cap',symbols='PASS DENIED SHORTFALL',date=bars[-1]['date'],fetch=True,output=output)))
                self.assertEqual((j['state'],j['code'],j['checked'],j['total']),('error','coverage_incomplete',1,3))
                self.assertEqual({b['symbol'] for b in j['blockers']},{'SHORTFALL','DENIED'})
                self.assertNotIn('report',j)
                self.assertEqual(j['candidates'],[])
                self.assertEqual(j['match_count'],1)
                self.assertEqual([x['symbol'] for x in j['verified_matches']['cap']],['PASS'])
                self.assertEqual(j['strategy_checks']['cap'],dict(requested=3,checked=1,eligible=1,matches=1,unresolved=2))
                diagnostic=self.call(c,'scanner_workspace')['diagnostic']
                self.assertEqual((diagnostic['job_id'],diagnostic['verified_matches']),(j['id'],j['verified_matches']))
        self.assertEqual(feed.calls.count('DENIED'),2)
        # The first run made progress once; only consecutive no-progress attempts are capped.
        self.assertEqual(feed.calls.count('SHORTFALL'),1+2*scanning.MAX_STALLED_ATTEMPTS)
        for route in ('scan_runs','signals','scan_watchlists'): self.assertEqual(self.call(c,route),[])
        with s.db() as db:
            self.assertEqual(s.cached_broker_history(db,'SHORTFALL')['bars'],bars[-30:-1])
            s.put(db,'coverage','scan_runs',dict(eligible={},missing=['DENIED']),'legacy')
        self.assertIsNone(self.call(c,'scanner_workspace')['latest'])
        self.call(c,'scan_watchlists',dict(scan_id='legacy',name='Do not save',source='matched'),400)
        other=self.client(); self.call(other,'signup',{'name':'diagother','password':'coverage-test-password'})
        self.assertIsNone(self.call(other,'scanner_workspace')['diagnostic'])
        with s.db() as db:
            self.assertNotIn('scan_diagnostics',{row['kind'] for row in gh.snapshot(db)['records']})
        self.wait_scan(c,self.call(c,'scan',dict(strategy='cap',symbols='PASS',date=bars[-1]['date'])))
        self.assertIsNone(self.call(c,'scanner_workspace')['diagnostic'])
        self.assertEqual([x['symbol'] for x in self.call(c,'signals')],['PASS'])

    def test_no_data_and_stale_latest_session_retry_current_endpoint_not_another_date(self):
        target='2026-12-24'; bars=session_bars(target)
        class Feed:
            connected=True
            requests=[]
            def history(self,key,*,duration,end,timeout):
                self.requests.append((key,duration,end))
                if end is not None:
                    if key=='EMPTY': raise broker.history_error(162,'HMDS query returned no data')
                    return bars[-2:-1]
                return [bars[-1],dict(bars[-1],date='2026-12-28')]
        feed=Feed()
        with s.db() as db:
            for symbol in ('EMPTY','STALE'):
                s.put_broker_history(db,symbol,dict(source='IBKR daily history',bars=bars[:-1]))
        now=datetime(2026,12,24,21,tzinfo=timezone.utc)
        with patch.object(scanning,'exchange_now',return_value=now), patch.multiple(scanning,HISTORY_START_RATE=1000,REQUESTS_PER_SECOND=1000,RETRY_DELAY=.01):
            report=self.run_direct_scan('latestrepair',feed,['EMPTY','STALE'],strategy='smr',date=target)['report']
        self.assertEqual((report['session'],report['checked'],report['history_requests']),(target,2,4))
        self.assertEqual(set(feed.requests),{('EMPTY','2 D','20261224-18:15:00'),('EMPTY','2 D',None),
                                             ('STALE','2 D','20261224-18:15:00'),('STALE','4 D',None)})
        with s.db() as db: self.assertEqual(s.cached_broker_history(db,'EMPTY')['bars'],bars)

    def test_complete_strategy_can_match_even_when_another_needs_older_bars(self):
        bars,_=cap_fixture()
        class Offline: connected=False
        with s.db() as db:
            s.put_broker_history(db,'ONLYCAP',dict(source='IBKR daily history',bars=bars))
        job=self.run_direct_scan('separate',Offline(),['ONLYCAP'],strategy='',fetch=False)
        self.assertEqual((job['checked'],job['total'],job['state']),(0,1,'error'))
        self.assertEqual(job['strategy_checks']['base']['unresolved'],1)
        self.assertEqual(job['strategy_checks']['cap'],dict(requested=1,checked=1,eligible=1,matches=1,unresolved=0))
        self.assertEqual(job['verified_matches']['cap'][0]['symbol'],'ONLYCAP')
        self.assertNotIn('report',job)
        with s.db() as db: self.assertEqual(s.records(db,'separate','signals'),[])

    def test_private_gap_and_missing_benchmark_are_not_non_matches(self):
        bars,benchmark=cap_fixture()
        class Offline: connected=False
        with s.db() as db:
            for sym,data in [('PASS',bars),('PRIVATE',bars[:-2]+bars[-1:]),('SPY',benchmark[:-2]+benchmark[-1:])]:
                s.put(db,'context','history',dict(bars=data,source='Imported CSV'),sym)
            s.put_broker_history(db,'PRIVATE',dict(bars=bars,source='IBKR daily history'))
        blocked=self.run_direct_scan('context',Offline(),['PRIVATE'],strategy='cap')
        self.assertEqual(blocked['blockers'][0]['sample_sessions'],[bars[-2]['date']])
        self.assertIn('Private data',blocked['blockers'][0]['reason'])
        blocked=self.run_direct_scan('context',Offline(),['PASS'],strategy='cap',grade=3,fetch=False)
        self.assertEqual(blocked['state'],'error')
        self.assertIn('benchmark',blocked['blockers'][0]['reason'])
        passed=self.run_direct_scan('context',Offline(),['PASS'],strategy='cap',grade=2,fetch=False)
        self.assertEqual(passed['report']['matches'],1)

    def test_legacy_cache_migration_keeps_imports_private(self):
        with s.db() as db:
            s.put(db,'previous','history',dict(bars=[{'date':'2025-01-06'}],source='IBKR daily history'),'LEGACY')
            s.put(db,'previous','history',dict(bars=[{'date':'2025-01-06'}],source='Imported CSV'),'PRIVATE')
        s.init()
        with s.db() as db:
            self.assertIsNone(s.get(db,'previous','history','LEGACY'))
            self.assertIsNotNone(s.market_history(db,'second','LEGACY'))
            self.assertIsNone(s.market_history(db,'second','PRIVATE'))
            self.assertIsNotNone(s.market_history(db,'previous','PRIVATE'))

    def test_named_option_ticket_validates_structure_and_price_limit(self):
        c=self.client(); self.call(c,'signup',{'name':'namedoptions','password':'named-options-password'})
        portfolio=self.call(c,'portfolio',{'name':'Options','capital':30000})['id']
        chain=jade_fixture(time.time()); expiry=chain['expiry']; day=f'{expiry[:4]}-{expiry[4:6]}-{expiry[6:]}'
        req=dict(portfolio=portfolio,strategy='bull-call',symbol='SPY',expiry=day,qty=1,strikes=[101,103],fees=1)
        names={x['key'] for x in self.call(c,'option_templates')}
        self.assertTrue({'wheel-put','wheel-call','c2d','collar','earnings-call','earnings-put','synthetic-short'}<=names)
        with patch.object(app.BROKER,'chain',return_value=chain):
            self.call(c,'option_ticket',{**req,'strikes':[103,101]},400)
            self.assertFalse(self.call(c,'option_ticket',{**req,'qty':4})['available'])
            t=self.call(c,'option_ticket',req)
            self.assertEqual(t['payoff'],dict(best=79,worst=-121,breakevens=[102.21]))
            self.assertFalse(t['course_checks'][0]['passed'])
            self.call(c,'option',{**req,'min_cash':-121,'reviewed':True},400)
            chain['rows'][2].update(bid=1.60,ask=1.70)
            self.assertTrue(self.call(c,'option_ticket',req)['course_checks'][0]['passed'])
            self.call(c,'option',{**req,'min_cash':-60,'reviewed':True},400)
            book=self.call(c,'option',{**req,'min_cash':-61,'reviewed':True})
            self.call(c,'lifecycle',dict(portfolio=portfolio,id=book['id'],event='Close',leg=0,premium=2),400)
            mark=self.call(c,f'option_mark?id={book["id"]}&portfolio={portfolio}')
            self.assertEqual(mark['close_cash'],40)
            closed=self.call(c,'lifecycle',dict(portfolio=portfolio,id=book['id'],event='PackageClose',max_debit=-35))
            self.assertEqual(closed['status'],'Closed')

    def test_collar_equality_and_put_calendar_roll_direction(self):
        self.assertTrue(r.valid_option_strikes('collar',[105,95,100,105]))
        self.assertFalse(r.valid_option_strikes('collar',[104,95,100,105]))
        leg=dict(qty=-1,right='P',status='Open',strike=100,expiry='2027-02-01')
        hedge=dict(qty=1,right='P',status='Open',strike=100,expiry='2027-06-01')
        book=dict(strategy='calendar-put',legs=[leg,hedge])
        app.validate_option_roll(book,leg,dict(leg,strike=95,expiry='2027-03-01'))
        with self.assertRaises(ValueError): app.validate_option_roll(book,leg,dict(leg,strike=105,expiry='2027-03-01'))

    def test_multi_expiry_settlement_preserves_deferred_leg(self):
        near='2026-01-09'; far='2099-01-17'; legs=[dict(index=0,expiry=near,right='C',strike=100,qty=-1,status='Open'),dict(index=1,expiry=far,right='C',strike=95,qty=1,status='Open')]
        book=dict(id='settleexample',symbol='TST',strategy='diagonal',legs=legs,events=[],opening_cash=-400,status='Open')
        self.assertIsNone(r.option_payoff(legs,-400))
        with s.db() as db:
            result=app.option_event(db,'namedoptions',book,'Settle',dict(spot=105,note='Observed settlement'))
        self.assertEqual([l['status'] for l in result['legs']],['Assign','Open'])
        self.assertEqual(result['events'][0]['shares'],-100)
        self.assertEqual(result['events'][0]['effective'],near)

    def test_github_shared_history_and_course_round_trip_between_installations(self):
        import base64
        from cryptography.fernet import Fernet
        class Remote:
            files={}; blobs={}
            def __init__(self,token): pass
            def request(self,method,path,body=None,missing=False):
                path=path.split('?')[0]
                if method=='GET': return self.files.get(path)
                old=self.files.get(path,{}).get('sha')
                if old!=body.get('sha'): raise AssertionError('Revision mismatch')
                sha=str(len(self.blobs)+1)
                self.blobs[sha]=base64.b64decode(body['content']); self.files[path]={'sha':sha}
            def read(self,entry): return self.blobs[entry['sha']]
        config={'key':Fernet.generate_key().decode(),'token':'test'}
        bar=dict(date='2026-01-02',open=100,high=101,low=99,close=100,volume=15)
        with tempfile.TemporaryDirectory(dir=s.ROOT/'tests') as a, tempfile.TemporaryDirectory(dir=s.ROOT/'tests') as b, patch.object(gh,'config',return_value=config), patch.object(gh,'GitHub',Remote):
            with patch.object(s,'DATA',Path(a)):
                s.init()
                with s.db() as db:
                    s.put_broker_history(db,'SHARED',dict(updated='2026-01-03',bars=[bar],source='IBKR daily history'))
                    s.put(db,'owner','history',dict(bars=[bar],source='Imported CSV'),'PRIVATE')
                self.assertEqual(gh.sync_history(app.candles,True)['published'],1)
                gh.sync_course(gh.COURSE_FILES[0],'Course notes for this test only')
            self.assertTrue(all(b'Course notes' not in blob for blob in Remote.blobs.values()))
            with patch.object(s,'DATA',Path(b)):
                s.init()
                self.assertEqual(gh.sync_history(app.candles,False)['imported'],1)
                self.assertEqual(gh.sync_history(app.candles,True)['published'],0)
                self.assertEqual(gh.sync_course(gh.COURSE_FILES[0]),'Course notes for this test only')
                with s.db() as db:
                    self.assertEqual(s.market_history(db,'another','SHARED')['bars'],[bar])
                    self.assertIsNone(s.market_history(db,'another','PRIVATE'))

    def test_encrypted_github_setup_sync_and_restore(self):
        class FakeGitHub:
            blob=None
            revision=0
            def __init__(self,token): pass
            def entry(self): return {'sha':str(self.revision)} if self.blob else None
            def read(self,entry): return self.blob
            def write(self,data,sha=None):
                self.assert_revision(sha)
                FakeGitHub.blob=data; FakeGitHub.revision+=1
                return str(self.revision)
            def assert_revision(self,sha):
                if sha!=(str(self.revision) if self.blob else None): raise AssertionError('Wrong revision')
        with tempfile.TemporaryDirectory(dir=s.ROOT/'tests') as a, tempfile.TemporaryDirectory(dir=s.ROOT/'tests') as b, patch.object(gh,'GitHub',FakeGitHub), patch.dict('os.environ',{'TRADER_ADMIN_PASSWORD':'','TRADER_ADMIN_SECOND_PASSWORD':''}):
            with patch.object(s,'DATA',Path(a)):
                s.init()
                with s.db() as c:
                    result=gh.setup(c,'fake_token','','primary-long-test','secondary-long-test','create')
                key=result['key']; self.assertNotIn(b'primary-long-test',FakeGitHub.blob)
                with s.db() as c: s.put(c,'admin','portfolios',{'name':'Research','capital':5000},'default')
                with s.db() as c: self.assertIn('saved',gh.sync(c)['message'])
                FakeGitHub.revision+=1
                with s.db() as c, self.assertRaisesRegex(ValueError,'another installation'): gh.sync(c)
            with patch.object(s,'DATA',Path(b)):
                s.init()
                with s.db() as c: gh.setup(c,'fake_token',key,'','','restore')
                with s.db() as c:
                    self.assertTrue(s.verify(c.execute("SELECT password FROM accounts WHERE name='admin'").fetchone()[0],'primary-long-test'))
                    self.assertEqual(s.get(c,'admin','portfolios','default')['capital'],5000)
                    self.assertEqual(c.execute('SELECT COUNT(*) FROM sessions').fetchone()[0],0)


if __name__=='__main__': unittest.main()
