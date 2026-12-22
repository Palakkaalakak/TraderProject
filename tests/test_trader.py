import json
from datetime import date, timedelta
from http.cookiejar import CookieJar
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import HTTPCookieProcessor, Request, build_opener
from unittest.mock import patch

import app
import research as r
import storage as s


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

    def test_scan_short_inputs_are_safe_and_demo_is_deterministic(self):
        bars=r.sample('SPY'); self.assertEqual(bars,r.sample('SPY'))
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

    def test_demo_scan_verify_and_experiment(self):
        c=self.client(); self.assertTrue(self.call(c,'session')['demo'])
        dash=self.call(c,'dashboard'); self.assertEqual(dash['pnl'],12840)
        out=self.call(c,'scan',{'symbols':'SPY AAPL NVDA'}); self.assertEqual(out['checked'],3)
        self.assertEqual(self.call(c,'scan_runs')[0]['id'],out['id'])
        m=self.call(c,'manual_signal',{'strategy':'trend','symbol':'SPY','side':'Long','date':'2026-08-03','price':90,'note':'Paper observation'})
        self.call(c,'signal',{'id':m['id'],'status':'Missed','note':''},400)
        self.call(c,'signal',{'id':m['id'],'status':'Missed','note':'Was asleep'})
        self.assertEqual(self.call(c,'review')['missed'][0]['metrics']['after']['bars'],5)
        ex=self.call(c,'experiment',{'delta':10,'hold':10,'cost_bps':5}); self.assertEqual(ex['results'][0]['n'],28)
        self.assertGreater(len(ex['windows']),0)
        for w in ex['windows']: self.assertGreater(w['train']['n'],2)
        self.assertIn(ex['id'],self.call(c,'export?kind=experiments'))

    def test_isolation_paper_fills_and_account_errors(self):
        a,b=self.client(),self.client()
        self.call(a,'signup',{'name':'paper1','password':'a-strong-test-password'},403,token=False)
        self.call(a,'signup',{'name':'paper1','password':'a-strong-test-password'})
        self.call(b,'signup',{'name':'paper2','password':'another-test-password'})
        self.assertEqual(self.call(a,'chain?symbol=SPY')['source'],'IBKR')
        d={'symbol':'AAPL','side':'Long','entry':100,'stop':95,'target':110,'bid':99.95,'ask':100.05,'liquidity':20,'fees':2}
        t=self.call(a,'trade',d); self.assertEqual(t['qty'],20); self.assertGreater(t['entry'],100.05)
        self.assertEqual(self.call(b,'trades'),[])
        self.call(b,'close',{'id':t['id'],'price':105},404)
        closed=self.call(a,'close',{'id':t['id'],'price':105,'fees':1}); self.assertEqual(closed['pnl'],round((105-t['entry'])*20-3,2))
        self.call(a,'admin',code=403)
        self.call(a,'strategy',{'key':'trend','version':'2.0','rule':'Variant'}); self.call(a,'strategy',{'key':'trend','version':'2.0','rule':'Overwrite'},400)
        self.assertFalse(any(v['version']=='2.0' for v in self.call(b,'strategies')))

    def test_options_lifecycle_and_admin_backfill(self):
        c=self.client(); self.call(c,'session'); chain=self.call(c,'chain?symbol=SPY'); self.assertEqual(chain['source'],'Synthetic demo'); self.assertEqual(len(chain['rows']),22)
        expiry=(date.today()+timedelta(days=30)).isoformat(); book=self.call(c,'option',{'symbol':'SPY','legs':[{'qty':-1,'right':'P','expiry':expiry,'premium':2,'strike':100}]})
        self.assertEqual(book['opening_cash'],200)
        self.call(c,'lifecycle',{'id':book['id'],'leg':0,'event':'Expire','spot':98},400)
        event=self.call(c,'lifecycle',{'id':book['id'],'leg':0,'event':'Assign','spot':98})['events'][0]
        self.assertEqual((event['cash'],event['shares']),(-10000,100))
        admin=self.client(); self.call(admin,'login',{'name':'admin','password':'test-primary-secret'},403)
        self.call(admin,'login',{'name':'admin','password':'test-primary-secret','second':'test-another-secret'})
        action=self.call(admin,'admin',{'action':'backfill','reason':'Missed entry while away','symbol':'SPY','side':'Long','date':'2026-01-02','exit_date':'2026-01-05','entry':100,'stop':95,'target':110,'qty':20,'exit':103})
        self.assertEqual(action['after']['pnl'],60)
        edit=self.call(admin,'admin',{'action':'correct','reason':'Correct exit','id':action['after']['id'],'exit':104})
        self.assertEqual(edit['before']['pnl'],60); self.assertEqual(edit['after']['pnl'],80)


if __name__=='__main__': unittest.main()
