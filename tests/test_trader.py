import asyncio
import json
from datetime import date, timedelta
import random
from http.cookiejar import CookieJar
from pathlib import Path
import tempfile
import threading
import time
import unittest
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener
from unittest.mock import patch

import app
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

    def test_history_rejects_duplicate_or_invalid_range(self):
        bar=dict(date='2026-01-02',open=100,high=101,low=99,close=100,volume=5)
        with self.assertRaises(ValueError): app.candles([bar,bar])
        with self.assertRaises(ValueError): app.candles([{**bar,'low':100.5}])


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
        for _ in range(100):
            result=self.call(client,'scan_job?id='+job['id'])
            if result['state']=='done': return result['report']
            self.assertNotEqual(result['state'],'error',result.get('message'))
            time.sleep(.02)
        self.fail('Scan did not complete')

    def test_auth_first_and_scanner_uses_only_imported_data(self):
        c=self.client(); self.assertIsNone(self.call(c,'session')['name'])
        self.call(c,'dashboard',code=401)
        self.call(c,'signup',{'name':'scanner','password':'scanner-test-password','capital':25000})
        dash=self.call(c,'dashboard'); self.assertEqual((dash['pnl'],dash['closed'],dash['equity']),(0,0,0)); self.assertEqual(dash['signals'],[]); self.assertIsNone(dash['portfolio']); self.assertEqual(self.call(c,'portfolios'),[])
        self.assertEqual(self.call(c,'history?symbol=SPY')['bars'],[])
        self.assertEqual(self.call(c,'chain?symbol=SPY').get('rows',[]),[])
        candles='date,open,high,low,close,volume\n'+'\n'.join(f'{date(2026,1,1)+timedelta(days=i)},100,105,95,101,250000' for i in range(90))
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
        with patch.object(universes,'members',side_effect=lambda u:(['SPY'] if u=='sp500' else ['AMD','META'],u,False)) as source:
            default=self.wait_scan(c,self.call(c,'scan',{'strategy':'base'}))
            filtered=self.wait_scan(c,self.call(c,'scan',{'strategy':'smr'}))
            self.assertEqual((default['requested'],filtered['requested']),(1,2))
            self.assertEqual([x.args[0] for x in source.call_args_list],['sp500','us'])
        for strategy in self.call(c,'strategies'):
            self.assertGreaterEqual(len(self.call(c,'strategy_guide?key='+strategy['key'])['sections']),3)

    def run_direct_scan(self,owner,client,keys,budget=3):
        updates={}
        scanning.run(owner,dict(universe='custom',strategy='fs',date='2026-03-31',symbols=keys,fetch=True),
                     owner+'-run',updates.update,client,app.candles,app.make_signal,time.monotonic()+budget)
        return updates['report']

    def test_parallel_history_and_incremental_cache(self):
        start=date(2026,1,1)
        bars=[dict(date=(start+timedelta(days=i)).isoformat(),open=100,high=105,low=95,close=101,volume=250000) for i in range(89)]
        lock=threading.Lock()
        class History:
            connected=True
            calls=[]
            active=0
            peak=0
            def history(self,key,*,duration,timeout):
                with lock:
                    self.calls.append((key,duration)); self.active+=1; self.peak=max(self.peak,self.active)
                try:
                    time.sleep(.03)
                    return [dict(bars[-1],date='2026-03-31')] if duration!='2 Y' else [*bars,dict(bars[-1],date='2026-03-31')]
                finally:
                    with lock: self.active-=1
        history=History()
        with s.db() as c: s.put(c,'speed','history',dict(bars=bars,source='IBKR daily history'),'AAA')
        with patch.multiple(scanning,SAVE_RESERVE=.1,REQUESTS_PER_SECOND=1000,NEXT_REQUEST=0):
            first=self.run_direct_scan('speed',history,['AAA','BBB','CCC'])
            self.assertEqual(first['fetched'],3)
            self.assertEqual(first['incremental'],1)
            self.assertGreater(history.peak,1)
            self.assertEqual(dict(history.calls),{'AAA':'5 D','BBB':'2 Y','CCC':'2 Y'})
            second=self.run_direct_scan('speed',history,['AAA','BBB','CCC'])
            self.assertEqual(second['cached'],3)
            self.assertEqual(len(history.calls),3)
        with s.db() as c: self.assertEqual(len(s.get(c,'speed','history','AAA')['bars']),90)

    def test_scan_deadline_saves_completed_tickers(self):
        bars=[dict(date=(date(2026,1,1)+timedelta(days=i)).isoformat(),open=100,high=105,low=95,close=101,volume=250000) for i in range(90)]
        class SlowHistory:
            connected=True
            def history(self,key,*,duration,timeout):
                if key=='SLOW': time.sleep(.6)
                return bars
        start=time.monotonic()
        with patch.multiple(scanning,SAVE_RESERVE=.05,REQUESTS_PER_SECOND=1000,NEXT_REQUEST=0):
            report=self.run_direct_scan('deadline',SlowHistory(),['FAST','SLOW'],budget=.25)
        self.assertLess(time.monotonic()-start,.5)
        self.assertTrue(report['time_limit'])
        self.assertEqual(report['unfinished'],['SLOW'])
        self.assertEqual(report['checked'],1)
        with s.db() as c:
            self.assertIsNotNone(s.get(c,'deadline','history','FAST'))
            self.assertIsNotNone(s.get(c,'deadline','scan_runs',report['id']))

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
