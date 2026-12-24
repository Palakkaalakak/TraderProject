"""VMI-inspired dedicated IB event loop, read-only gateway, bounded quote streams."""
import asyncio
from collections import OrderedDict
from datetime import datetime, timezone
import math
import os
import re
import threading
import time


def clean(x):
    return float(x) if isinstance(x,(int,float)) and math.isfinite(x) and x != -1 else None


# Standard ports, Gateway first; the last successful port takes priority after a restart.
DEFAULT_PORTS=(4002,4001,7497,7496)
RETRY_SECONDS=2
CONNECT_TIMEOUT=3
HISTORY_REPLY_TIMEOUT=150  # Per HMDS request, never a scan deadline.


def configured_ports(value):
    if not value or value.strip().lower() in ('0','auto'): return DEFAULT_PORTS
    port=int(value)
    if not 1<=port<=65535: raise ValueError('Invalid port')
    return (port,)


def connection_problem(error):
    if isinstance(error,ConnectionRefusedError): return 'No API listener or connection refused'
    if isinstance(error,TimeoutError): return 'API handshake timed out; check login, API settings and client ID'
    if isinstance(error,OSError): return 'Could not reach API socket'
    return f'API connection failed ({type(error).__name__})'


# IBKR Historical Bars → Max Duration Per Bar Size (1 day).
DAILY_DURATION_LIMITS = {'D': 365, 'W': 52, 'M': 12, 'Y': 68}


def daily_history_duration(days):
    if days <= 0:
        raise ValueError('History duration must be positive')
    # Express windows beyond one year in whole years, never as 13+ months.
    return f'{days} D' if days <= DAILY_DURATION_LIMITS['D'] else f'{(days+364)//365} Y'


class HistoryError(ValueError):
    def __init__(self, message, *, retryable=False, pacing=False, timed_out=False, no_data=False, code=None, detail=None):
        super().__init__(message)
        self.retryable, self.pacing, self.timed_out = retryable, pacing, timed_out
        self.code, self.detail, self.no_data = code, detail, no_data


def check_daily_duration(duration):
    match = re.fullmatch(r'([1-9][0-9]{0,2}) ([DWMY])', duration)
    if match and int(match[1]) <= DAILY_DURATION_LIMITS[match[2]]:
        return
    raise HistoryError(f'Invalid IBKR daily duration: {duration!r}. Use at most 365 D, 52 W, 12 M or 68 Y.')


def history_error(code, message):
    detail = ' '.join(message.split())[:400]
    details = detail.lower()  # Code 162 serves several unrelated error types.
    def result(reason, **kwargs):
        return HistoryError(reason, code=code, detail=detail, **kwargs)
    if 'pacing' in details or code in (100, 420):
        return result('IBKR throttled the historical request', retryable=True, pacing=True)
    if code == 10197 or 'competing session' in details:
        return result('IBKR is using market data in a competing session. Check your paper and live logins.')
    if code in (354, 10089, 10167, 10186) or any(w in details for w in ('permission', 'subscription', 'not subscribed')):
        return result('IBKR market-data permission or subscription is missing')
    if code == 200:
        return result('IBKR could not resolve the stock contract')
    if code == 366 or 'query cancelled' in details or 'query canceled' in details:
        return result('IBKR historical request was cancelled; retrying may recover it', retryable=True)
    if code == 166:
        return result('IBKR does not have history for this expired contract')
    if code == 165 or 'no data' in details:
        return result('IBKR has no bars for the requested interval', no_data=True)
    if code in (321, 336, 337, 343, 10314) or 'must be made in years' in details:
        return result(f'IBKR rejected the historical request (code {code})')
    return result(f'IBKR history request failed (code {code})', retryable=True)


def daily_bar_date(value):
    # ib_async normally returns a date object; IBKR daily wire dates are yyyyMMdd.
    stamp = str(value)
    return f'{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}' if len(stamp)==8 and stamp.isascii() and stamp.isdigit() else stamp[:10]


class MarketGateway:
    def __init__(self):
        self.enabled=os.getenv('TRADER_IB_ENABLED','0')=='1'
        self.status='Off · run TraderLab alongside IB Gateway or TWS'
        self.snapshots=OrderedDict()
        self.jobs=set()
        self.lock=threading.Lock()
        self.port=None
        self.preferred=None
        self.errors={}
        self.generation=0
        self.host=os.getenv('TRADER_IB_HOST','127.0.0.1')
        if self.enabled:
            try:
                self.ports=configured_ports(os.getenv('TRADER_IB_PORT'))
                self.client_id=int(os.getenv('TRADER_IB_CLIENT_ID','47'))
                self.data_type=int(os.getenv('TRADER_IB_DATA_TYPE','1'))
                if self.client_id<1 or self.data_type not in (1,2,3,4): raise ValueError('Invalid IBKR settings')
            except ValueError:
                self.status='Check TRADER_IB_PORT, TRADER_IB_CLIENT_ID and TRADER_IB_DATA_TYPE'; return
            self.status='Looking for IB Gateway or TWS…'
            threading.Thread(target=self._run,daemon=True,name='ibkr-watchdog').start()

    def _run(self):
        try:
            from ib_async import IB
        except ImportError:
            self.status='Install ib_async to connect'; return
        self.loop=asyncio.new_event_loop()
        asyncio.set_event_loop(self.loop)
        self.ib=IB()
        self.ib.RaiseRequestErrors=True
        self.wake=asyncio.Event()
        self.ib.disconnectedEvent += self._disconnected
        self.contracts={}; self.metadata={}; self.chains={}; self.streams=OrderedDict()
        self.loop.run_until_complete(self._watch())

    def _disconnected(self):
        if self.port is not None:
            self.port=None
            self.status='IBKR closed the connection · reconnecting…'
            self.wake.set()

    async def _connect_once(self):
        ports=tuple(dict.fromkeys((self.preferred,*self.ports))) if self.preferred in self.ports else self.ports
        self.errors={}
        for port in ports:
            try:
                # Bound the whole connect, not just the TCP open. A hung endpoint must not block the next port.
                await asyncio.wait_for(self.ib.connectAsync(self.host,port,clientId=self.client_id,timeout=CONNECT_TIMEOUT,readonly=True),CONNECT_TIMEOUT+1)
                self.ib.reqMarketDataType(self.data_type)
            except Exception as error:
                self.errors={**self.errors,port:connection_problem(error)}
                self.ib.disconnect()
                continue
            self.streams.clear(); self.chains.clear(); self.metadata.clear(); self.contracts.clear()
            self.generation+=1
            self.port=self.preferred=port
            self.status=f'Connected · read only · port {port}'
            return True
        return False

    async def _watch(self):
        while True:
            self.wake.clear()
            if not self.connected:
                self.port=None
                self.status='Looking for IB Gateway or TWS…'
                if not await self._connect_once():
                    self.status='Waiting for IB Gateway or TWS · retrying automatically'
            try:
                await asyncio.wait_for(self.wake.wait(),RETRY_SECONDS)
            except TimeoutError:
                pass

    @property
    def connected(self):
        return self.port is not None and self.ib.isConnected()

    def info(self):
        return dict(status=self.status,connected=self.connected,enabled=self.enabled,port=self.port,
                    ports=list(getattr(self,'ports',())),errors=self.errors.copy())

    async def _stock(self,symbol):
        from ib_async import Stock
        if symbol not in self.contracts:
            result=await self.ib.qualifyContractsAsync(Stock(symbol.replace('.',' '),'SMART','USD'))
            if not result or result[0] is None or result[0].conId <= 0:
                raise ValueError('No unique qualifying IBKR stock contract')
            self.contracts[symbol]=result[0]
        return self.contracts[symbol]

    def fundamentals_conid(self,symbol):
        if not self.connected: raise ValueError('Connect IB Gateway or TWS once to resolve this ticker before the browser sign-in.')
        cached=self.contracts.get(symbol)
        if cached and cached.conId>0: return cached.conId
        future=asyncio.run_coroutine_threadsafe(self._stock(symbol),self.loop)
        try:
            cid=future.result(10).conId
            if cid>0: return cid
        except Exception:
            future.cancel()
        raise ValueError('IBKR could not resolve a standard stock contract for '+symbol)

    def _stream(self,contract,generic=''):
        key=contract.conId
        if key not in self.streams:
            while len(self.streams)>=58:
                _, old=self.streams.popitem(last=False)
                self.ib.cancelMktData(old[0].contract)
            ticker=self.ib.reqMktData(contract,generic)
            entry=[ticker,None,{}]
            def received(t):
                stamp=time.time()
                for tick in t.ticks:
                    if tick.tickType in (1,66): entry[2]['bid']=stamp
                    if tick.tickType in (2,67): entry[2]['ask']=stamp
                    if tick.tickType in (0,1,2,3,66,67,69,70): entry[1]=stamp
            ticker.updateEvent += received
            self.streams[key]=entry
        self.streams.move_to_end(key)
        return self.streams[key]

    def history(self,symbol,*,duration='2 Y',timeout=HISTORY_REPLY_TIMEOUT,end=None):
        check_daily_duration(duration)
        if not self.connected: raise HistoryError('IBKR disconnected during the scan', retryable=True)
        async def run():
            from ib_async import RequestError, Stock
            stock=self.contracts.get(symbol) or Stock(symbol.replace('.',' '),'SMART','USD')
            async def request(contract):
                return await self.ib.reqHistoricalDataAsync(contract,endDateTime=end or '',durationStr=duration,
                    barSizeSetting='1 day',whatToShow='TRADES',useRTH=True,formatDate=1,keepUpToDate=False,timeout=timeout)
            started = self.loop.time()
            try:
                bars = await request(stock)
            except RequestError as error:
                if error.code != 200 or stock.conId:
                    raise history_error(error.code,error.message) from error
                # Don't qualify every ticker. Only resolve a rejected descriptor,
                # and never select an ambiguous contract.
                try:
                    stock = await asyncio.wait_for(self._stock(symbol),10)
                except TimeoutError as exc:
                    raise HistoryError('IBKR contract lookup timed out',retryable=True) from exc
                except (RequestError, ValueError) as exc:
                    raise history_error(error.code,error.message) from exc
                started = self.loop.time()
                try:
                    bars = await request(stock)
                except RequestError as exc:
                    raise history_error(exc.code,exc.message) from exc
            # ib_async clears and cancels timed-out reads; an immediate empty reply is different.
            if not bars and self.loop.time()-started >= timeout:
                raise HistoryError(f'IBKR did not complete the historical request within {timeout:g}s',
                                   retryable=True,timed_out=True)
            return [dict(date=daily_bar_date(b.date),open=b.open,high=b.high,low=b.low,close=b.close,volume=b.volume) for b in bars]
        future=asyncio.run_coroutine_threadsafe(run(),self.loop)
        # Let the IB event loop own the request lifetime and cleanup. No second
        # timer in this thread that can cancel a healthy, still-pending read.
        try: return future.result()
        except OSError as error:
            raise HistoryError('IBKR history disconnected', retryable=True) from error

    def chain(self,symbol,expiry,mode='near'):
        key=(symbol,expiry,mode)
        with self.lock:
            if self.connected and key not in self.jobs and len(self.jobs)<4:
                current=self.snapshots.get(key,{})
                if current.get('generation')!=self.generation or time.time()-current.get('at',0)>1.8:
                    self.jobs.add(key)
                    asyncio.run_coroutine_threadsafe(self._update(key),self.loop)
            snap=self.snapshots.get(key,{})
            rows=[dict(r,quality=('Stale' if not self.connected or snap.get('generation')!=self.generation or (r.get('quote_at') and time.time()-r['quote_at']>25) else r['quality'])) for r in snap.get('rows',[])]
            return {**snap,'rows':rows,'loading':key in self.jobs,'source':'IBKR','status':self.status}

    async def _update(self,key):
        generation=self.generation
        try: await asyncio.wait_for(self._load(key,generation),12)
        except Exception:
            with self.lock:
                if self.connected and generation==self.generation:
                    old=self.snapshots.get(key,{})
                    rows=[dict(r,quality='Stale') for r in old.get('rows',[])]
                    self.snapshots[key]={**old,'rows':rows,'generation':generation,'at':time.time(),'error':'IBKR chain unavailable or timed out. Check contract, permissions and market-data subscription.'}
        finally:
            with self.lock: self.jobs.discard(key)

    async def _load(self,key,generation):
        from ib_async import Option
        symbol,requested,mode=key
        stock=await self._stock(symbol)
        ut,_,stock_sides=self._stream(stock)
        if symbol not in self.metadata or time.time()-self.metadata[symbol][1]>21600:
            items=await self.ib.reqSecDefOptParamsAsync(stock.symbol,'',stock.secType,stock.conId)
            params=[p for p in items if p.multiplier=='100' and p.exchange=='SMART']
            if not params: raise ValueError('No standard SMART contracts')
            self.metadata[symbol]=(max(params,key=lambda p:len(p.expirations)),time.time())
        p=self.metadata[symbol][0]
        dates=sorted(d for d in p.expirations if d>=datetime.now(timezone.utc).strftime('%Y%m%d'))
        if not dates or (requested and requested not in dates): raise ValueError('No matching expiry')
        today=datetime.now(timezone.utc).date()
        optimal=[d for d in dates if 28<=(datetime.strptime(d,'%Y%m%d').date()-today).days<=45]
        expiry=requested or (optimal[0] if mode=='jade' and optimal else dates[0])
        spot=clean(ut.marketPrice()) or clean(ut.close)
        for _ in range(8):
            if spot and spot>0: break
            await asyncio.sleep(.2); spot=clean(ut.marketPrice()) or clean(ut.close)
        bid,ask=clean(ut.bid),clean(ut.ask)
        spot_at=min(stock_sides.get('bid',0),stock_sides.get('ask',0))
        spot_streaming=bool(ut.marketDataType==1 and bid and ask and 0<bid<=ask and spot_at)
        result=dict(generation=generation,at=time.time(),expiry=expiry,expiries=dates,spot=(bid+ask)/2 if spot_streaming else spot,spot_at=spot_at,spot_streaming=spot_streaming,rows=[])
        if spot and spot>0 or isinstance(mode,tuple):
            if isinstance(mode,tuple):
                pairs=list(mode)
            elif mode=='jade':
                lo=sorted((k for k in p.strikes if k<spot),reverse=True)[:20]
                hi=sorted(k for k in p.strikes if k>=spot)[:16]
                pairs=[(k,'P') for k in lo]+[(k,'C') for k in hi]
            else:
                strikes=sorted(sorted(p.strikes,key=lambda k:abs(k-spot))[:12])
                pairs=[(k,r) for k in strikes for r in ('C','P')]
            ck=(symbol,expiry,tuple(pairs))
            if ck not in self.chains:
                contracts=[Option(stock.symbol,expiry,k,r,'SMART',multiplier='100',currency='USD',tradingClass=p.tradingClass) for k,r in pairs]
                if len(self.chains)>=32: self.chains.pop(next(iter(self.chains)))
                self.chains[ck]=await self.ib.qualifyContractsAsync(*contracts)
            entries=[self._stream(c,'100,101,106') for c in self.chains[ck] if c and c.conId]
            if entries and all(x[1] is None for x in entries): await asyncio.sleep(.7)
            previous={(r['strike'],r['right']):r for r in self.snapshots.get(key,{}).get('rows',[]) if r.get('expiry')==expiry}
            for t,stamp,sides in entries:
                c=t.contract; g=t.modelGreeks or t.lastGreeks; bid,ask=clean(t.bid),clean(t.ask)
                stamped=bool(stamp and bid is not None and ask is not None and 0<=bid<=ask and ask>0)
                row=dict(expiry=expiry,strike=c.strike,right=c.right,last=clean(t.last),bid=bid,ask=ask,bid_size=clean(t.bidSize),ask_size=clean(t.askSize),delta=clean(g.delta) if g else None,iv=clean(g.impliedVol) if g else None,quote_at=stamp,bid_at=sides.get('bid'),ask_at=sides.get('ask'),quality=({1:'Streaming',2:'Frozen',3:'Delayed',4:'Delayed frozen'}.get(t.marketDataType,'Unknown') if stamped else 'Waiting for quotes'))
                if not stamped and (old:=previous.get((c.strike,c.right))) and old.get('quote_at'): row={**old,'quality':'Stale'}
                result['rows'].append(row)
            if not result['rows']: result['error']='No contracts qualified in this strike window.'
        else: result['error']='Waiting for an underlying quote. Check IBKR entitlements.'
        with self.lock:
            if not self.connected or generation!=self.generation: return
            self.snapshots[key]=result; self.snapshots.move_to_end(key)
            while len(self.snapshots)>80: self.snapshots.popitem(last=False)
