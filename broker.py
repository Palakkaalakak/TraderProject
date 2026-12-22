"""VMI-inspired dedicated IB event loop, read-only gateway, bounded quote streams."""
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
import math
import os
import threading
import time


def clean(x):
    return float(x) if isinstance(x,(int,float)) and math.isfinite(x) and x != -1 else None


class MarketGateway:
    def __init__(self):
        self.enabled=os.getenv('TRADER_IB_ENABLED')=='1'
        self.status='Offline · configure IBKR locally'
        self.snapshots=OrderedDict()
        self.jobs=set()
        self.lock=threading.Lock()
        if self.enabled:
            self.status='Connecting'
            threading.Thread(target=self._run,daemon=True).start()

    def _run(self):
        try:
            from ib_async import IB
        except ImportError:
            self.status='Install ib_async to connect'; return
        self.loop=asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.ib=IB()
        self.contracts={}; self.metadata={}; self.chains={}; self.streams=OrderedDict()
        self.loop.create_task(self._watch())
        self.loop.run_forever()

    async def _watch(self):
        host=os.getenv('TRADER_IB_HOST','127.0.0.1')
        port=int(os.getenv('TRADER_IB_PORT','7497'))
        while True:
            if not self.ib.isConnected():
                self.status='Connecting'
                try:
                    await self.ib.connectAsync(host,port,clientId=int(os.getenv('TRADER_IB_CLIENT_ID','47')),timeout=4,readonly=True)
                    self.ib.reqMarketDataType(int(os.getenv('TRADER_IB_DATA_TYPE','1')))
                    self.streams.clear(); self.chains.clear(); self.metadata.clear(); self.contracts.clear()
                    self.status='Connected · read only'
                except Exception:
                    self.status='Disconnected · check TWS or Gateway'
            await asyncio.sleep(4)

    @property
    def connected(self):
        return hasattr(self,'ib') and self.ib.isConnected()

    async def _stock(self,symbol):
        from ib_async import Stock
        if symbol not in self.contracts:
            result=await self.ib.qualifyContractsAsync(Stock(symbol.replace('.',' '),'SMART','USD'))
            if not result: raise ValueError('No qualifying IBKR stock contract')
            self.contracts[symbol]=result[0]
        return self.contracts[symbol]

    def _stream(self,contract,generic=''):
        key=contract.conId
        if key not in self.streams:
            while len(self.streams)>=58:
                _, old=self.streams.popitem(last=False)
                self.ib.cancelMktData(old[0].contract)
            ticker=self.ib.reqMktData(contract,generic)
            entry=[ticker,None]
            def received(t):
                if any(tick.tickType in (0,1,2,3,66,67,69,70) for tick in t.ticks): entry[1]=time.time()
            ticker.updateEvent += received
            self.streams[key]=entry
        self.streams.move_to_end(key)
        return self.streams[key]

    def history(self,symbol):
        if not self.connected: raise ValueError('Connect to IBKR or import OHLCV data first')
        async def run():
            stock=await self._stock(symbol)
            bars=await self.ib.reqHistoricalDataAsync(stock,endDateTime='',durationStr='2 Y',barSizeSetting='1 day',whatToShow='TRADES',useRTH=True,timeout=16)
            return [dict(date=str(b.date)[:10],open=b.open,high=b.high,low=b.low,close=b.close,volume=float(b.volume)) for b in bars]
        future=asyncio.run_coroutine_threadsafe(run(),self.loop)
        try: return future.result(20)
        except Exception as e:
            future.cancel(); raise ValueError('IBKR history unavailable for '+symbol) from e

    def chain(self,symbol,expiry):
        key=(symbol,expiry)
        with self.lock:
            if self.connected and key not in self.jobs and len(self.jobs)<4:
                current=self.snapshots.get(key,{})
                if time.time()-current.get('at',0)>1.8:
                    self.jobs.add(key)
                    asyncio.run_coroutine_threadsafe(self._update(key),self.loop)
            snap=self.snapshots.get(key,{})
            rows=[dict(r,quality=('Stale' if not self.connected or (r.get('quote_at') and time.time()-r['quote_at']>25) else r['quality'])) for r in snap.get('rows',[])]
            return {**snap,'rows':rows,'loading':key in self.jobs,'source':'IBKR','status':self.status}

    async def _update(self,key):
        try: await asyncio.wait_for(self._load(key),12)
        except Exception:
            with self.lock:
                self.snapshots[key]={**self.snapshots.get(key,{}),'at':time.time(),'error':'IBKR chain unavailable or timed out. Check contract, permissions and market-data subscription.'}
        finally:
            with self.lock: self.jobs.discard(key)

    async def _load(self,key):
        from ib_async import Option
        symbol,requested=key
        stock=await self._stock(symbol)
        ut,_=self._stream(stock)
        if symbol not in self.metadata or time.time()-self.metadata[symbol][1]>21600:
            items=await self.ib.reqSecDefOptParamsAsync(stock.symbol,'',stock.secType,stock.conId)
            params=[p for p in items if p.multiplier=='100' and p.exchange=='SMART']
            if not params: raise ValueError('No standard SMART contracts')
            self.metadata[symbol]=(max(params,key=lambda p:len(p.expirations)),time.time())
        p=self.metadata[symbol][0]
        dates=sorted(d for d in p.expirations if d>=datetime.now(timezone.utc).strftime('%Y%m%d'))
        if not dates or (requested and requested not in dates): raise ValueError('No matching expiry')
        expiry=requested or dates[0]
        spot=clean(ut.marketPrice()) or clean(ut.close)
        for _ in range(8):
            if spot and spot>0: break
            await asyncio.sleep(.2); spot=clean(ut.marketPrice()) or clean(ut.close)
        result=dict(at=time.time(),expiry=expiry,expiries=dates,spot=spot,rows=[])
        if spot and spot>0:
            strikes=sorted(sorted(p.strikes,key=lambda k:abs(k-spot))[:12])
            ck=(symbol,expiry,tuple(strikes))
            if ck not in self.chains:
                contracts=[Option(stock.symbol,expiry,k,r,'SMART',multiplier='100',currency='USD',tradingClass=p.tradingClass) for k in strikes for r in ('C','P')]
                if len(self.chains)>=32: self.chains.pop(next(iter(self.chains)))
                self.chains[ck]=await self.ib.qualifyContractsAsync(*contracts)
            entries=[self._stream(c,'100,101,106') for c in self.chains[ck] if c and c.conId]
            if entries and all(x[1] is None for x in entries): await asyncio.sleep(.7)
            previous={(r['strike'],r['right']):r for r in self.snapshots.get(key,{}).get('rows',[]) if r.get('expiry')==expiry}
            for t,stamp in entries:
                c=t.contract; g=t.modelGreeks or t.lastGreeks; bid,ask=clean(t.bid),clean(t.ask)
                stamped=bool(stamp and bid is not None and ask is not None and 0<=bid<=ask and ask>0)
                row=dict(expiry=expiry,strike=c.strike,right=c.right,last=clean(t.last),bid=bid,ask=ask,bid_size=clean(t.bidSize),ask_size=clean(t.askSize),delta=clean(g.delta) if g else None,iv=clean(g.impliedVol) if g else None,quote_at=stamp,quality=({1:'Streaming',2:'Frozen',3:'Delayed',4:'Delayed frozen'}.get(t.marketDataType,'Unknown') if stamped else 'Waiting for quotes'))
                if not stamped and (old:=previous.get((c.strike,c.right))) and old.get('quote_at'): row={**old,'quality':'Stale'}
                result['rows'].append(row)
            if not result['rows']: result['error']='No contracts qualified in this strike window.'
        else: result['error']='Waiting for an underlying quote. Check IBKR entitlements.'
        with self.lock:
            self.snapshots[key]=result; self.snapshots.move_to_end(key)
            while len(self.snapshots)>80: self.snapshots.popitem(last=False)
