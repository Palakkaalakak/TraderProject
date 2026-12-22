"""Candidate filters and reproducible OHLC-based paper research. No broker order code."""
import math
from functools import lru_cache
from statistics import mean, pstdev, correlation

SECTORS = {'NVDA':'Technology','AAPL':'Technology','TSLA':'Consumer','AMD':'Technology','META':'Communication','SPY':'Index','JPM':'Financials','XOM':'Energy','MSFT':'Technology'}
# Labels and references describe candidate screens, never substitute for discretionary course rules.
CATALOG = [
 ('trend','Trend Retracement','Stock Trading · Part III','Moving-average retracement; confirm horizontal confluence and execution candle.'),
 ('smr','Slingshot Mean Reversion','Stock Trading · Part VI','Band excursion and Full Stochastic turn; verify nearby support or resistance.'),
 ('bmr','Bollinger Mean Reversion','Stock Trading · Part VII','Band excursion, fresh extreme and reversal candle; verify divergence.'),
 ('cap','Capitulation','Stock Trading · Part VIII','Oversold Williams %R and reversal; verify washout and structural filters.'),
 ('base','Breakout Within Base','Stock Trading · Part IV','Trend template only; verify the base, resistance and entry trigger.'),
 ('explosive','Explosive Breakout','Stock Trading · Part V','Momentum, contracting range and volume; verify trendline and price structure.'),
 ('impulse','Impulse Pullback','Attached 6×18 EMA / MACD scans','EMA stack, recent momentum cross and trigger-bar structure.'),
 ('fs','Force Strike','PAM · Part IV','Failed break of mother bar; verify context and execution levels.'),
 ('flush','DR / UR Reversal','PAM · Parts IV & VI','Recent extreme with a four-ATR flush; verify flow and reversal context.'),
 ('ibb','Inside Bar Break','PAM · Part VI','Inside bar with directional mother bar and four-bar SMA context.'),
 ('ucdc','UC / DC Continuation','PAM · Parts V & VI','Moving-average interaction and directional execution; verify divergence.'),
 ('mvr','Momentum Value Rotation','Stock Trading · Part VI','Manual: needs RS rank, growth valuation and OBV confirmation.'),
 ('consolidation','Breakout From Consolidation','Stock Trading · Part V','Manual: verify one of the base geometries and momentum quality.'),
 ('pam-advanced','PAM Advanced Setups','PAM · Parts V–VIII','Manual: UC2/DC2, UR2/DR2, Blind and DR1X require additional structure checks.'),
 ('covered','Covered Call','Options · Part I','Manual: qualifying shares, expiry, delta, events and exit plan.'),
 ('cash-secured','Cash-Secured Put','Options · Part I','Manual: willing to own shares; reserve cash at strike.'),
 ('wheel','Cashflow Wheel','Options · Part II','Manual: sequence cash-secured puts, assignment and covered calls.'),
 ('bull-call','Bull Call Spread','Options · Part II','Manual: bullish view, near 30 DTE, verify debit and reward/risk.'),
 ('bear-put','Bear Put Spread','Options · Part III','Manual: bearish view, defined-risk debit structure.'),
 ('credit','Vertical Credit Spreads','Options · Part IV','Manual: put/call spreads; verify credit, width and defined risk.'),
 ('jade','Jade Lizard','Options · Part V','Manual: verify that credit covers call spread width.'),
 ('crouching','Crouching Bull','Options · Part VI','Manual: three legs across expirations; rolling requires review.'),
 ('diagonal','Diagonal Spread / Bull Bang Collar','Options · Part VIII','Manual: check term structure, protection, and roll criteria.'),
 ('hammer','DS Hammer','Options · Part IX','Manual: two-expiry structure and adjustment checklist.'),
 ('c2d','Calendar to Diagonal','Options · Part X','Manual: verify expiration structure and conversion conditions.'),
 ('iron','Iron Condor','Options · Part XI','Manual: four-leg range structure; verify short strikes and risk.'),
 ('calendar','Calendar / Synthetic Positions','Options · Part XII','Manual: review time value and synthetic exposure.'),
 ('earnings','Bull Bang / Earnings Probability Spread','Options · Part XIII','Manual: event-specific risk and term structure review.'),
]

def ema(values,n):
    result=[values[0]]
    for value in values[1:]: result.append(result[-1]+2/(n+1)*(value-result[-1]))
    return result

def slope(values):
    mid=(len(values)-1)/2
    return sum((i-mid)*v for i,v in enumerate(values))/sum((i-mid)**2 for i in range(len(values)))

def regime(bars):
    if len(bars)<200: return 'Unknown'
    p=[b['close'] for b in bars]; slow=mean(p[-200:]); fast=mean(p[-50:]); last=p[-1]
    return 'Bullish' if last>fast>slow else 'Bearish' if last<fast<slow else 'Sideways'

def scans(bars):
    if len(bars)<50: return []
    c,h,l,o,v=([b[k] for b in bars] for k in ('close','high','low','open','volume'))
    p=c[-1]; a=lru_cache(None)(lambda n:mean(c[-n:])); e=lru_cache(None)(lambda n:ema(c,n)); n=len(c)
    e20,e40=e(20),e(40); tr=[max(hi-lo,abs(hi-prev),abs(lo-prev)) for hi,lo,prev in zip(h[1:],l[1:],c)]
    atr_values=ema(tr,20); atr=atr_values[-1]; width=h[-1]-l[-1]; location=(p-l[-1])/width if width>0 else .5
    st=[100*(c[i]-min(l[i-4:i+1]))/(max(h[i-4:i+1])-min(l[i-4:i+1])) if max(h[i-4:i+1])>min(l[i-4:i+1]) else 50 for i in range(4,n)]
    k=ema(st,3); slow=ema(k,3)
    found=[]
    def add(key,d,rule): found.append((key,d,rule))
    for d in (1,-1):
        long=d==1; direction='Long' if long else 'Short'; extremes=l if long else h
        if n>=203 and d*(e20[-1]-e40[-1])>0 and d*(a(50)-a(150))>0:
            for m in (50,100,150,200):
                avgs=[mean(c[n-i-m:n-i]) for i in range(4)]
                if any(d*(c[-1-i]-avg)>0 for i,avg in enumerate(avgs)) and any(d*(extremes[-1-i]-avg)<0 for i,avg in enumerate(avgs)):
                    add('trend',direction,f'{m} SMA retracement'); break
        if p>25 and n>=60 and mean(v[-60:])>150000 and d*(k[-1]-slow[-1])>0 and any(d*(x-(20 if long else 80))<0 for x in k[-3:]+slow[-3:]) and any(d*(extremes[-1-i]-e20[-1-i])<=-2*pstdev(c[n-i-20:n-i]) for i in range(3)):
            add('smr',direction,'Band touch + stochastic turn')
        good_close=width>0 and (location>=2/3 if long else location<=1/3)
        engulf=d*(c[-2]-o[-2])<0 and d*(o[-1]-c[-2])<=0 and d*(p-(h[-2] if long else l[-2]))>0
        if n>=60 and mean(v[-60:])>=150000 and (long or p>=9.5) and d*(extremes[-1]-a(20))<-2*pstdev(c[-20:]) and d*extremes[-1]<min(d*x for x in extremes[-51:-1]) and ((good_close and d*((o[-1]-l[-1])/width-.5)>=.1) or engulf):
            add('bmr',direction,'Bollinger extreme + reversal')
        if n>=200:
            stack=[e(j)[-1] for j in (18,50,100,200)]
            macd=[x-y for x,y in zip(e(12),e(26))]; hist=[x-y for x,y in zip(macd,ema(macd,9))]
            def cross(xs,w): return any(d*xs[-i]>0>=d*xs[-i-1] for i in range(1,w+1))
            diff=[x-y for x,y in zip(e(6),e(18))]
            if all(d*(x-y)>0 for x,y in zip(stack,stack[1:])) and (cross(hist,2) or (cross(diff,2) and cross(hist,15))) and (h[-1]<h[-2] if long else l[-1]>l[-2]):
                add('impulse',direction,'EMA stack + recent momentum cross')
        if p>2:
            opposite=h if long else l
            if good_close and any(d*opposite[-1-i]>=max(d*x for x in opposite[-i:]) and d*(extremes[-1-i]-extremes[-i])<=0 and min(d*x for x in extremes[-(i-1):])<d*extremes[-1-i]<=d*p for i in range(2,6)):
                add('fs',direction,'Failed break of mother-bar level')
            if good_close and any(d*extremes[-1-i]<min(d*x for x in extremes[-i-4:-i-1]+(extremes[-i:] if i else [])) and max(h[n-i-6:n-i])-min(l[n-i-6:n-i])>=4*atr and d*slope(c[n-i-7:n-i-1])<0 for i in range(6)):
                add('flush',direction,'Multi-bar extreme and ATR flush')
            old_width=h[-2]-l[-2]
            if n>=53 and old_width>0 and d*((c[-2]-l[-2])/old_width-.5)>=1/6 and h[-2]>h[-1] and l[-2]<l[-1] and sum(d*(o[-2]-o[-j])>0 for j in (3,4,5))>=2 and all(d*(x-mean(c[n-i-50:n-i]))>0 for i in range(4) for x in (o[-1-i],c[-1-i])):
                add('ibb',direction,'Directional mother bar + inside bar')
            if n>=55 and good_close and d*(a(20)-a(50))>0 and d*(opposite[-1]-a(50))>-.1*atr and min(abs(opposite[-1]-a(m)) for m in (20,50))<atr and any(l[-1-i]-.1*atr_values[-1-i]<mean(c[n-i-m:n-i])<h[-1-i]+.1*atr_values[-1-i] for i in range(6) for m in (20,50)):
                add('ucdc',direction,'20/50 SMA interaction + execution close')
    if n>=261:
        def wr(length,i):
            hi=max(h[n-i-length:n-i]); lo=min(l[n-i-length:n-i]); return -100*(hi-c[-1-i])/(hi-lo) if hi>lo else 0
        if any(wr(10,i)<-80 and wr(260,i)<-80 for i in (0,1)) and mean(v[-60:])>150000 and c[-2]<o[-2]<p and p>h[-2] and p>o[-1]>c[-2] and l[-1]>=l[-2] and l[-2]<=min(l[-22:-2]): add('cap','Long','Long and short lookback oversold + reversal')
    if n>=365 and p>a(50)>a(150)>a(200) and slope([mean(c[i-200:i]) for i in range(n-104,n+1)])>0 and p>=max(h[-365:])*.75 and p>=min(l[-365:])*1.3: add('base','Long','365-bar trend template')
    if n>=209 and p>5 and mean(v[-20:])>250000 and slope(ema(v,50)[-10:])<0 and p>a(50)>a(200) and slope([mean(c[i-200:i]) for i in range(n-9,n+1)])>0 and max(h[-40:])>1.9*min(l[-40:]) and p/c[-61]>1.5 and slope(ema(tr,14)[-10:])<0: add('explosive','Long','Momentum and volatility contraction')
    return found

def excursions(bars, entry, side, start, end, follow=5, exit_price=None):
    during=[b for b in bars if start<b['date']<=end]; after=[b for b in bars if b['date']>end][:follow]
    def calc(group, ref):
        if not group: return None
        signs=[side*(b[k]-ref) for b in group for k in ('high','low')]
        return {'mfe':round(max(0,max(signs)),4),'mae':round(max(0,-min(signs)),4),'bars':len(group)}
    return {'during':calc(during,entry),'after':calc(after,exit_price if exit_price is not None else entry),'follow':after}

def bracket(bars, side, entry, stop, target, cost=0, hold=10):
    """Return first-touch outcome and holding sessions; stop first on ambiguous bars."""
    window=bars[:hold]
    if not window: return None
    for elapsed,b in enumerate(window,1):
        s,t=(b['low']<=stop,b['high']>=target) if side==1 else (b['high']>=stop,b['low']<=target)
        if s:
            price=min(stop,b['open']) if side==1 else max(stop,b['open'])
            return {'pnl':side*(price-entry)-cost,'bars':elapsed,'exit':'Stop'}
        if t: return {'pnl':side*(target-entry)-cost,'bars':elapsed,'exit':'Target'}
    return {'pnl':side*(window[-1]['close']-entry)-cost,'bars':len(window),'exit':'Time'}


def simulate(bars, side, entry, stop, target, cost=0, hold=10):
    result=bracket(bars,side,entry,stop,target,cost,hold)
    return result['pnl'] if result else None


def margin_scenarios(samples, capital, risk_pct, apr, borrow_apr):
    """Independent fixed-capital what-ifs, not a portfolio or a broker margin schedule."""
    rows=[]
    for cap in (1,2,4):
        outcomes=[]; borrowed=[]; notionals=[]
        for x in samples:
            qty=min(math.floor(capital*risk_pct/100/x['risk']),math.floor(capital*cap/x['entry']))
            if qty<=0: continue
            notional=qty*x['entry']; debit=max(0,notional-capital) if x['side']==1 else 0
            fee=(debit*apr+(notional*borrow_apr if x['side']==-1 else 0))/100*x['bars']/252
            outcomes.append(qty*x['pnl']-fee); borrowed.append(debit); notionals.append(notional)
        rows.append(dict(cap=cap,n=len(outcomes),mean=round(mean(outcomes),2) if outcomes else None,win=round(100*sum(v>0 for v in outcomes)/len(outcomes),1) if outcomes else None,average_debit=round(mean(borrowed),2) if outcomes else None,max_notional=round(max(notionals),2) if outcomes else None))
    return rows


def portfolio_correlations(series):
    rows=[]; keys=list(series)
    for i,a in enumerate(keys):
        for b in keys[i+1:]:
            days=sorted(series[a].keys() & series[b].keys()); x=[series[a][d] for d in days]; y=[series[b][d] for d in days]
            if len(days)>2 and pstdev(x)>0 and pstdev(y)>0: rows.append({'pair':f'{a} / {b}','correlation':round(correlation(x,y),3),'observations':len(days)})
    return rows

# Watchlist gates from the supplied Thinkorswim/TC2000 scans. Long and short can differ.
# Each tuple is (volume lookback, minimum average shares, strict price floor).
SCREEN_FILTERS = {
    'trend': {'Long':(60,150000,2),'Short':(60,150000,10)},
    'smr': {'Long':(60,150000,25),'Short':(60,150000,25)},
    'bmr': {'Long':(60,150000,0),'Short':(60,150000,9.5)},
    'cap': {'Long':(60,150000,0)},
    'explosive': {'Long':(20,250000,5)},
    'impulse': {'Long':(60,150000,0),'Short':(60,150000,10)},
    **{key:{'Long':(50,100000,2),'Short':(50,100000,2)} for key in ('fs','flush','ibb','ucdc')},
}
MIN_BARS={'trend':203,'smr':60,'bmr':60,'cap':261,'base':365,'explosive':209,'impulse':200,'fs':50,'flush':50,'ibb':53,'ucdc':55}


def eligibility(key,bars):
    """Eligibility is measured as of the scan candle, never from today's screener quote."""
    if len(bars)<MIN_BARS[key]: return None
    rules=SCREEN_FILTERS.get(key)
    if not rules: return {'Long','Short'}
    out=set()
    for direction,(window,volume,floor) in rules.items():
        avg=mean(b['volume'] for b in bars[-window:]); price=bars[-1]['close']
        if (avg>=volume if key=='bmr' else avg>volume) and (price>=floor if key=='bmr' else price>floor): out.add(direction)
    return out
