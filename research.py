"""Candidate filters and reproducible OHLC-based paper research. No broker order code."""
import math
from functools import lru_cache
from datetime import date
from decimal import Decimal
from statistics import mean, median, pstdev, correlation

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
 ('jade','Jade Lizard','Options · Part V','Options desk: discover quote-backed packages, size and monitor a paper position.'),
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

def force_mothers(extreme,opposite,close,d):
    # TC2000's bearish branch constrains subsequent lows while the bullish
    # branch constrains subsequent highs. Directional coordinates unify them.
    return [i for i in range(2,6)
            if d*opposite[-1-i]>=max(d*z for z in opposite[-i:])
            and d*(extreme[-1-i]-extreme[-i])<=0
            and min(d*z for z in extreme[-(i-1):])<d*extreme[-1-i]<=d*close]


def sma_slope(values, period, count):
    # Slope of equal-length moving averages; one rolling sum rather than
    # rebuilding each 200-observation window for every watchlist ticker.
    start=len(values)-period-count+1
    total=math.fsum(values[start:start+period]); means=[total/period]
    for i in range(start+period,len(values)):
        total+=values[i]-values[i-period]
        means.append(total/period)
    return slope(means)


def scans(bars, profiles=None):
    if len(bars)<50: return []
    profiles=set(MIN_BARS if profiles is None else profiles)
    if not profiles: return []
    c,h,l,o,v=([b[k] for b in bars] for k in ('close','high','low','open','volume'))
    p=c[-1]; a=lru_cache(None)(lambda n:mean(c[-n:])); e=lru_cache(None)(lambda n:ema(c,n)); n=len(c)
    width=h[-1]-l[-1]; location=(p-l[-1])/width if width>0 else .5
    if profiles & {'flush','ucdc','explosive'}:
        tr=[max(hi-lo,abs(hi-prev),abs(lo-prev)) for hi,lo,prev in zip(h[1:],l[1:],c)]
        atr_values=ema(tr,20); atr=atr_values[-1]
    if 'smr' in profiles:
        st=[stochastic(bars,i) for i in range(4,n)]
        k=ema(st,3); slow=ema(k,3)
    found=[]
    def add(key,d,rule): found.append((key,d,rule))
    for d in (1,-1):
        long=d==1; direction='Long' if long else 'Short'; extremes=l if long else h
        if 'trend' in profiles and n>=203 and d*(e(20)[-1]-e(40)[-1])>0 and d*(a(50)-a(150))>0:
            for m in (50,100,150,200):
                avgs=[mean(c[n-i-m:n-i]) for i in range(4)]
                if d*(p-avgs[0])>0 and any(d*(extremes[-1-i]-avg)<0 for i,avg in enumerate(avgs)):
                    add('trend',direction,f'{m} SMA retracement'); break
        if 'smr' in profiles and p>25 and n>=60 and mean(v[-60:])>150000 and d*(k[-1]-slow[-1])>0 and any(d*(x-(20 if long else 80))<0 for x in k[-3:]+slow[-3:]) and any(d*(extremes[-1-i]-e(20)[-1-i])<=-2*pstdev(c[n-i-20:n-i]) for i in range(3)):
            add('smr',direction,'Band touch + stochastic turn')
        good_close=width>0 and (location>=2/3 if long else location<=1/3)
        engulf=d*(c[-2]-o[-2])<0 and d*(o[-1]-c[-2])<=0 and d*(p-(h[-2] if long else l[-2]))>0
        if 'bmr' in profiles and n>=60 and mean(v[-60:])>150000 and (long or p>10) and d*(extremes[-1]-a(20))<-2*pstdev(c[-20:]) and d*extremes[-1]<min(d*x for x in extremes[-51:-1]) and ((good_close and d*((o[-1]-l[-1])/width-.5)>=.1) or engulf):
            add('bmr',direction,'Bollinger extreme + reversal')
        if 'impulse' in profiles and n>=200:
            stack=[e(j)[-1] for j in (18,50,100,200)]
            macd=[x-y for x,y in zip(e(12),e(26))]; hist=[x-y for x,y in zip(macd,ema(macd,9))]
            def cross(xs,w): return any(d*xs[-i]>0>=d*xs[-i-1] for i in range(1,w+1))
            diff=[x-y for x,y in zip(e(6),e(18))]
            if all(d*(x-y)>0 for x,y in zip(stack,stack[1:])) and (cross(hist,2) or (cross(diff,2) and cross(hist,15))) and (h[-1]<h[-2] if long else l[-1]>l[-2]):
                add('impulse',direction,'EMA stack + recent momentum cross')
        if p>2:
            opposite=h if long else l
            if 'fs' in profiles and good_close and force_mothers(extremes,opposite,p,d):
                add('fs',direction,'Failed break of mother-bar level')
            if 'flush' in profiles and good_close and any(d*extremes[-1-i]<min(d*x for x in extremes[-i-4:-i-1]+(extremes[-i:] if i else [])) and max(h[n-i-6:n-i])-min(l[n-i-6:n-i])>=4*atr and d*slope(c[n-i-7:n-i-1])<0 for i in range(6)):
                add('flush',direction,'Multi-bar extreme and ATR flush')
            old_width=h[-2]-l[-2]
            if 'ibb' in profiles and n>=53 and old_width>0 and d*((c[-2]-l[-2])/old_width-.5)>=1/6 and h[-2]>h[-1] and l[-2]<l[-1] and sum(d*(o[-2]-o[-j])>0 for j in (3,4,5))>=2 and all(d*(x-mean(c[n-i-50:n-i]))>0 for i in range(4) for x in (o[-1-i],c[-1-i])):
                add('ibb',direction,'Directional mother bar + inside bar')
            if 'ucdc' in profiles and n>=55 and good_close and d*(a(20)-a(50))>0 and d*(opposite[-1]-a(50))>-.1*atr and min(abs(opposite[-1]-a(m)) for m in (20,50))<atr and any(lo<avg<hi or min(abs(lo-avg),abs(hi-avg))<.1*atr_values[-1-i] for i in range(6) for m in (20,50) for lo,hi,avg in [(l[-1-i],h[-1-i],mean(c[n-i-m:n-i]))]):
                add('ucdc',direction,'20/50 SMA interaction + execution close')
    if 'cap' in profiles and n>=261:
        # TOS upload: oscillator windows independent, and low compared to one bar,
        # not a rolling trough. TOS default Williams %R length is 10.
        if (all(any(williams(bars,n-1-i,length)<-80 for i in (0,1)) for length in (10,260))
                and c[-2]<o[-2] and p>h[-2] and p>o[-1]>c[-2] and l[-2]<l[-121]):
            add('cap','Long','Thinkorswim: two-bar oversold windows + reversal / 120-bar comparison')
    if 'base' in profiles and n>=365 and p>a(50)>a(150)>a(200) and sma_slope(c,200,105)>0 and p>=max(h[-365:])*.75 and p>=min(l[-365:])*1.3: add('base','Long','TC2000 365-bar trend template')
    if 'explosive' in profiles and n>=209 and p>5 and mean(v[-20:])>250000 and slope(ema(v,50)[-10:])<0 and p>a(50)>a(200) and sma_slope(c,200,10)>0 and max(h[-40:])>1.9*min(l[-40:]) and p/c[-61]>1.5 and slope(ema(tr,14)[-10:])<0: add('explosive','Long','TC2000 momentum and volatility contraction')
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
    'bmr': {'Long':(60,150000,0),'Short':(60,150000,10)},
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
    if not rules: return {'Long'}
    out=set()
    for direction,(window,volume,floor) in rules.items():
        avg=mean(b['volume'] for b in bars[-window:]); price=bars[-1]['close']
        if avg>volume and price>floor: out.add(direction)
    return out


# Observations used by the rules, independently of EMA initialization and research retention.
HISTORY_PROFILE = {
    'trend': (4, 203), 'smr': (3, 60), 'bmr': (131, 50), 'cap': (131, 261),
    'base': (365, 304), 'explosive': (61, 209), 'impulse': (16, 252),
    'fs': (6, 50), 'flush': (11, 60), 'ibb': (7, 53), 'ucdc': (6, 74),
}
RULESET = 'daily-grades-v2'
GRADE_RULES = {
    'cap': ('TOS baseline; optional TC2000 variant', 'Strict higher low on the second bar (One White Soldier candle relationships)', 'Bar 1 undercuts the previous 130 lows; both %R readings below −80 on bar 1; bullish benchmark; 1R/2R runway; a fresh washout (TraderLab proxy)', 'Course Filter B: five consecutive bearish bars with lower highs'),
    'trend': ('TC2000 combined, common gates applied to all SMA branches', 'Pin bar, engulfing, or soldier/crow confirmation', 'Confirmation tests and reclaims the qualifying SMA on the signal bar; verify horizontal support/resistance manually'),
    'smr': ('TC2000 EMA band excursion and stochastic turn', 'Stochastic %K recovers through 20/80 with a directional %K/%D crossover and confirmation candle', 'Band touch and oversold/overbought reading overlap; benchmark aligned (index preferred, SPY proxy)'),
    'bmr': ('TC2000 20 SMA Bollinger excursion and fresh 50-bar extreme', 'Strict pin and a new 130-session extreme', '1R room to EMA20 and 2R room to SMA50; benchmark with EMA20 and MACD aligned; verify oscillator divergence manually'),
    'base': ('TC2000 365-bar trend template; not a breakout trigger', 'Bullish close above preceding three highs (TraderLab proxy for a tight pullback break)', 'EMA20 above EMA40 at entry and breakout volume above 50-bar mean; verify the actual base and ratings'),
    'explosive': ('TC2000 trend, momentum and contraction', '7–25-bar pullback, no more than 25% below the flag peak; bullish close above last two highs (trendline proxy)', 'EMA20 above EMA40, SMA50 above SMA150, and breakout volume above flag average; verify the 90% pole and trendline manually'),
    'impulse': ('TOS MACD or 6/18 EMA branch, with EMA stack', 'Both uploaded TOS signal branches agree', 'Signal-bar close in the trend direction relative to prior close (TraderLab proxy, not a course requirement)'),
    'fs': ('TC2000 mother-bar false break, plus separate PAM volume gate', 'Mother/baby range containment and strict reclaim, plus opposing price action and 20/50 SMA reclaim (continuation branch)', 'Confirm prior directional SMA50 cross, no retrace to origin (anchor proxy), and no opposite-side false break'),
    'flush': ('TC2000 DR/UR, plus separate PAM volume gate', 'Execution close back through the nearest previously confirmed swing level after a sweep (pivot proxy)', 'Reclaim within five bars of the first sweep; chart verification still required'),
    'ibb': ('TC2000 inside/mother pair; paper watch setup, not a fill', 'First break above/below the mother bar within six bars; no prior opposite break', 'First break within five bars (course preference); the daily scanner does not substitute for weekly review'),
    'ucdc': ('TC2000 SMA/ATR interactions, plus separate PAM volume gate', 'Execution close aligned with the 50 SMA flow', 'Five consecutive closes on that side of SMA50; ABCD and conflicting swing levels are manual'),
}


def required_bars(key, grade=1, eligible_only=False):
    if eligible_only: return max((rule[0] for rule in SCREEN_FILTERS.get(key, {}).values()),default=1)
    if key=='bmr' and grade>=2: return 131
    if key=='fs' and grade>=3: return 76
    if key=='ibb' and grade>=2: return 59
    return MIN_BARS[key]


def history_bars(key, grade=1, eligible_only=False):
    if eligible_only: return required_bars(key,grade,True)
    return max(required_bars(key,grade),HISTORY_PROFILE[key][1])


def williams(bars, i, length):
    if i+1<length: return None
    group=bars[i+1-length:i+1]
    hi=max(x['high'] for x in group); lo=min(x['low'] for x in group)
    return -100*(hi-bars[i]['close'])/(hi-lo) if hi>lo else 0


def stochastic(bars,i):
    group=bars[i-4:i+1]; high=max(b['high'] for b in group); low=min(b['low'] for b in group)
    return 100*(bars[i]['close']-low)/(high-low) if high>low else 50


def liquidity(bars):
    window=bars[-20:]
    if len(window)<20: return None
    return {'median_shares': round(median(b['volume'] for b in window)),
            'median_dollars': round(median(b['volume']*b['close'] for b in window)),
            'nonzero_sessions': sum(b['volume']>0 for b in window)}


def execution_quality(metrics):
    return bool(metrics and metrics['median_shares']>=100000 and metrics['median_dollars']>=1000000 and metrics['nonzero_sessions']>=18)


def grade_checks(key, direction, bars, benchmark=()):
    """One list per added grade; None means that evidence is unavailable."""
    d=1 if direction=='Long' else -1
    c,h,l,o,v=([b[k] for b in bars] for k in ('close','high','low','open','volume'))
    n=len(c); p=c[-1]; width=h[-1]-l[-1]; x=l if d==1 else h; y=h if d==1 else l
    avg=lambda length, i=0:mean(c[n-i-length:n-i])
    pill=lambda label,value,passed:dict(rule=label,value=value,passed=passed)
    wick=(min(o[-1],p)-l[-1]) if d==1 else (h[-1]-max(o[-1],p))
    pin=width>0 and wick/width>=2/3
    engulf=d*(p-o[-1])>0 and d*(c[-2]-o[-2])<0 and d*(o[-1]-c[-2])<=0 and d*(p-o[-2])>=0
    soldier=d*(p-o[-1])>0 and d*(c[-2]-o[-2])<0 and d*(o[-1]-c[-2])>0 and d*(p-y[-2])>0 and d*(x[-1]-x[-2])>0
    full=width>0 and d*(p-o[-1])/width>=2/3
    chart_direction=pin or engulf or soldier
    benchmark=[b for b in benchmark if b['date']<=bars[-1]['date']]
    market=None; market_macd=None
    if len(benchmark)>=20 and benchmark[-1]['date']==bars[-1]['date']:
        bc=[b['close'] for b in benchmark]; market=d*(bc[-1]-ema(bc,20)[-1])>0
        if len(bc)>=34:
            mm=[a-b for a,b in zip(ema(bc,12),ema(bc,26))]
            market_macd=d*(mm[-1]-ema(mm,9)[-1])>0
    offset=.01 if p<5 else .02 if p<10 else .03 if p<50 else .05 if p<=100 else .10
    entry=y[-1]+d*offset; stop=x[-2 if key=='cap' else -1]-d*offset; risk=d*(entry-stop)
    runway=lambda: [pill('Room to EMA20 (R)',round(d*(ema(c,20)[-1]-entry)/risk,2),d*(ema(c,20)[-1]-entry)>=risk),
                    pill('Room to SMA50 (R)',round(d*(avg(50)-entry)/risk,2),d*(avg(50)-entry)>=2*risk)]
    if key=='cap':
        wr=[williams(bars,n-2,k) for k in (10,260)]
        prior=min(l[-132:-2]); tr=[max(hi-lo,abs(hi-prev),abs(lo-prev)) for hi,lo,prev in zip(h[1:],l[1:],c)]
        # The course does not give a numerical speed threshold. This disclosed proxy
        # uses the decline from five sessions before confirmation to the low bar.
        ref_atr=ema(tr[:-5],20)[-1]; selloff=(c[-6]-l[-2])/ref_atr if ref_atr else 0
        reds=all(c[i]<o[i] for i in range(-6,-1)) and all(h[i]<h[i-1] for i in range(-5,-1))
        return [[pill('One White Soldier · second low strictly higher',round(l[-1]-l[-2],4),soldier)],
                [pill('Swing-low bar undercuts previous 130 sessions', {'low':l[-2],'prior_floor':prior},l[-2]<prior),
                 *[pill(f'Williams %R({k}) on swing-low bar',round(z,2),z<-80) for k,z in zip((10,260),wr)],
                 pill('Same-date benchmark above EMA20','SPX if stored, else SPY proxy',market),
                 pill('Fresh decline ≥ 2 pre-decline ATR20 (TraderLab proxy)',round(selloff,2),selloff>=2),*runway()],
                [pill('Filter B · preceding five bars bearish, successively lower highs',reds,reds)]]
    if key=='trend':
        levels=[m for m in (50,100,150,200) if d*(x[-1]-avg(m))<=0<d*(p-avg(m))]
        return [[pill('Directional pin, engulfing, or soldier/crow',chart_direction,chart_direction)], [pill('Signal-bar SMA test and reclaim',levels,bool(levels))]]
    if key=='smr':
        st=[stochastic(bars,i) for i in range(4,n)]; k=ema(st,3); slow=ema(k,3); threshold=20 if d==1 else 80
        recover=d*(k[-1]-threshold)>0 and any(d*(z-threshold)<0 for z in k[-3:]); e20=ema(c,20)
        cross=any(d*(k[i]-slow[i])>0>=d*(k[i-1]-slow[i-1]) for i in (-3,-2,-1))
        overlap=any(d*(x[-1-i]-e20[-1-i])<=-2*pstdev(c[n-i-20:n-i]) and min(d*(k[-1-i]-threshold),d*(slow[-1-i]-threshold))<0 for i in range(3))
        return [[pill('Stochastic %K recovers past threshold',round(k[-1],2),recover),pill('Directional %K/%D cross within three bars',cross,cross),pill('Confirmation candle',chart_direction or full,chart_direction or full)], [pill('Band excursion and stochastic extreme overlap',overlap,overlap),pill('Benchmark aligned to EMA20',market,market)]]
    if key=='bmr':
        edge=min(d*z for z in x[-131:-1]); return [[pill('Strict pin wick ≥ ⅔',round(wick/width,3) if width else 0,pin),pill('Fresh 130-bar extreme',d*edge,len(bars)>=131 and d*x[-1]<edge)],[*runway(),pill('Benchmark aligned to EMA20',market,market),pill('Benchmark MACD vs. signal aligned',market_macd,market_macd)]]
    if key in ('base','explosive'):
        fast,slow=ema(c,20)[-1],ema(c,40)[-1]
        entry_trend=pill('Entry EMA20 above EMA40',round(fast-slow,4),fast>slow)
    if key=='base':
        ceiling=max(h[-4:-1]); return [[pill('Bullish close above prior three-bar ceiling (proxy)',ceiling,p>max(o[-1],ceiling))], [entry_trend,pill('Breakout volume exceeds 50-bar mean',round(v[-1]/max(1,mean(v[-50:])),2),v[-1]>mean(v[-50:]))]]
    if key=='explosive':
        peak=max(range(n-27,n-8),key=h.__getitem__); pullback=(h[peak]-min(l[peak+1:-1]))/h[peak]
        flag=all(z<=h[peak] for z in h[peak+1:-1]) and pullback<=.25 and p>max(o[-1],*h[-3:-1]); rel=v[-1]/max(1,mean(v[peak+1:-1]))
        return [[pill('7–25 bar flag and close above prior two highs (proxy)',round(pullback*100,2),flag)], [entry_trend,pill('SMA50 above SMA150',round(avg(50)-avg(150),4),avg(50)>avg(150)),pill('Breakout volume above flag mean',round(rel,2),rel>1)]]
    if key=='impulse':
        macd=[a-b for a,b in zip(ema(c,12),ema(c,26))]; hist=[a-b for a,b in zip(macd,ema(macd,9))]; diff=[a-b for a,b in zip(ema(c,6),ema(c,18))]
        both=all(any(d*z[-i]>0>=d*z[-i-1] for i in (1,2)) for z in (hist,diff))
        return [[pill('Both source branches fire',both,both)], [pill('Close advances in trend direction (proxy)',round(d*(p-c[-2]),4),d*(p-c[-2])>0)]]
    if key=='fs':
        opposing=any(d*(c[i]-o[i])<0 for i in range(-5,-1)); levels=[m for m in (20,50) if d*(x[-1]-avg(m))<=0<=d*(p-avg(m))]
        crosses=[i for i in range(2,min(26,n-50)) if d*(c[-1-i]-avg(50,i))>0>=d*(c[-2-i]-avg(50,i+1))]
        mothers=[i for i in force_mothers(x,y,p,d) if d*(y[-1-i]-y[-i])>=0 and d*(p-x[-1-i])>0]
        clear=[i for i in mothers if all(d*(z-y[-1-i])<=0 for z in y[-i+1:-1])]
        return [[pill('Baby range contained and close strictly reclaims mother level',mothers,bool(mothers)),pill('Prior opposing bar',opposing,opposing),pill('Execution reclaims SMA20/50',levels,bool(levels))],
                [pill('Retest holds latest directional 50 SMA cross (proxy)',crosses[0] if crosses else None, (min(d*z for z in x[-crosses[0]:])>d*c[-1-crosses[0]]) if crosses else None),
                 pill('No conflicting opposite-side excursion',clear,bool(clear))]]
    if key=='flush':
        pivots=[i for i in range(max(3,n-45),n-7) if d*x[i]<min(d*z for z in x[i-3:i]+x[i+1:i+4])]; pivot=x[pivots[-1]] if pivots else None
        sweep=next((i for i in range(n-6,n) if pivot is not None and d*x[i]<d*pivot),None); reclaim=sweep is not None and d*(p-pivot)>=0
        return [[pill('Sweep and reclaim previously confirmed pivot (proxy)',pivot,reclaim)], [pill('Bars since sweep, inclusive',n-sweep if sweep is not None else None,sweep is not None and n-sweep<=5)]]
    if key=='ucdc':
        flow=sum(d*(c[-1-i]-avg(50,i))>0 for i in range(min(5,n-49)))
        return [[pill('Close on direction side of SMA50',round(avg(50),4),d*(p-avg(50))>0)], [pill('Consecutive aligned closes over last five bars',flow,flow==5)]]
    return []



def grade_matches(bars, profiles, grade, benchmark, cap_variant):
    base=[(k,d,rule,[]) for k,d,rule in scans(bars,set(profiles)-({'cap'} if cap_variant=='tc2000' else set())-({'ibb'} if grade>1 else set()))]
    if 'cap' in profiles and cap_variant=='tc2000':
        a,b=bars[-2:]; n=len(bars)
        if (a['close']<a['open'] and b['close']>b['open']>a['close'] and b['close']>a['high']
                and b['low']>=a['low']<=min(z['low'] for z in bars[-22:-2])
                and any(all(williams(bars,i,length)<-80 for length in (10,260)) for i in (n-2,n-1))):
            base.append(('cap','Long','TC2000: synchronized Williams %R + prior 20-bar trough + reversal',[]))
    if 'ibb' in profiles and grade>1:
        for ago in range(1,7):
            setup=bars[:-ago]; mother=setup[-2]; follow=bars[-ago:]
            for _,d,rule in scans(setup,{'ibb'}):
                hi,lo=mother['high'],mother['low']
                def hit(b): return b['high']>hi if d=='Long' else b['low']<lo
                def invalid(b): return b['low']<lo if d=='Long' else b['high']>hi
                passed=hit(follow[-1]) and not any(hit(b) for b in follow[:-1]) and not any(invalid(b) for b in follow)
                evidence=[{'rule':'First unambiguous break after the inside bar','value':ago,'passed':passed}]
                if grade>=3: evidence.append({'rule':'Break within five bars','value':ago,'passed':ago<=5})
                if all(e['passed'] for e in evidence): yield 'ibb',d,rule+' → mother-bar break',evidence
    for key,d,rule,evidence in base:
        added=grade_checks(key,d,bars,benchmark)[:grade-1] if grade>1 else []
        evidence=[e for level in added for e in level]
        yield key,d,rule,evidence



def chart_indicators(key,bars):
    """Align each series to OHLCV. Each value uses data only through that bar."""
    if not bars: return []
    c=[b['close'] for b in bars]; out=[]
    def series(label,values,panel='price',levels=()): out.append(dict(label=label,values=values,panel=panel,levels=list(levels)))
    def rolling(n,fn): return [None]*(min(n-1,len(c)))+[fn(c[i-n+1:i+1]) for i in range(n-1,len(c))]
    smas={'cap':[50],'bmr':[50],'trend':[50,100,150,200],'base':[50,150,200],'explosive':[50,200], 'fs':[20,50,200], 'flush':[20,50], 'ibb':[50], 'ucdc':[20,50]}
    emas={'cap':[20],'bmr':[20],'trend':[20,40],'base':[20,40],'impulse':[6,18,50,100,200]}
    for n in smas.get(key,[]): series(f'SMA {n}',rolling(n,mean))
    for n in emas.get(key,[]): series(f'EMA {n}',[None if i+1<n else x for i,x in enumerate(ema(c,n))])
    if key in ('bmr','smr'):
        mid=rolling(20,mean) if key=='bmr' else ema(c,20); sd=rolling(20,pstdev)
        for t,label in ((1,'Upper band'),(-1,'Lower band')): series(label,[m+t*2*z if z is not None else None for m,z in zip(mid,sd)])
        raw=[stochastic(bars,i) for i in range(4,len(c))]
        if raw:
            k=ema(raw,3); series('Stochastic %K',[None]*4+k,'Stochastic',(20,80)); series('Stochastic %D',[None]*4+ema(k,3),'Stochastic',(20,80))
    if key in ('bmr','impulse','trend'):
        macd=[x-y for x,y in zip(ema(c,12),ema(c,26))]; sig=ema(macd,9)
        series('MACD histogram',[None if i<33 else x-y for i,(x,y) in enumerate(zip(macd,sig))],'MACD',(0,))
    if key=='cap':
        for n in (10,260): series(f'Williams %R ({n})',[williams(bars,i,n) for i in range(len(c))],'Williams %R',(-80,-20))
    if key in ('trend','base','explosive','fs','flush','ucdc') and len(c)>1:
        tr=[max(b['high']-b['low'],abs(b['high']-prev),abs(b['low']-prev)) for b,prev in zip(bars[1:],c)]
        length=14 if key=='explosive' else 20
        series(f'EMA true range {length}',[None]+ema(tr,length),'ATR')
    series('Volume',[b['volume'] for b in bars],'Volume',(0,))
    return out



def executable_quote(row, side, now):
    value=row.get(side); stamp=row.get(side+'_at'); size=row.get(side+'_size')
    if row.get('quality')!='Streaming' or row.get('bid') is None or row.get('ask') is None or not 0<=row['bid']<=row['ask'] or value is None or value<=0 or not stamp or not 0<=now-stamp<=25 or not size or size<1:
        return None
    return value


def jade_candidates(chain, day, now):
    """Search received standard contracts only. Never infer missing deltas or NBBO."""
    spot=chain.get('spot'); expiry=chain.get('expiry'); stamp=chain.get('spot_at')
    if not spot or not expiry or not chain.get('spot_streaming') or not stamp or not 0<=now-stamp<=25:
        return []
    expiry=f'{expiry[:4]}-{expiry[4:6]}-{expiry[6:]}'
    dte=(date.fromisoformat(expiry)-date.fromisoformat(day)).days
    if not 28<=dte<=45: return []
    rows=[r for r in chain['rows'] if r.get('expiry')==chain['expiry']]
    puts=[r for r in rows if r['right']=='P' and r['strike']<spot and r.get('delta') is not None and -.25<=r['delta']<0]
    calls=[r for r in rows if r['right']=='C' and r['strike']>=spot]
    out=[]
    for put in puts:
        for short in calls:
            if short.get('delta') is None or not .42<=short['delta']<=.47: continue
            for long in calls:
                if long['strike']<=short['strike']: continue
                legs=[]
                for row,qty in ((put,-1),(short,-1),(long,1)):
                    side='bid' if qty<0 else 'ask'; premium=executable_quote(row,side,now)
                    if premium is None: break
                    legs.append({**row,'expiry':expiry,'qty':qty,'premium':premium,'quote_quality':row['quality'],'quote_at':row[side+'_at']})
                if len(legs)!=3: continue
                dec=lambda value: Decimal(str(value))
                credit=sum(-dec(leg['premium'])*leg['qty'] for leg in legs)
                width=dec(long['strike'])-dec(short['strike']); downside=dec(put['strike'])-credit
                if credit<width or downside<=0: continue
                out.append(dict(legs=legs,max_qty=min(100,*[int(x['bid_size' if x['qty']<0 else 'ask_size']) for x in legs]),credit=float(credit),width=float(width),upside=float(credit-width),breakeven=float(downside),max_loss=float(downside*100),dte=dte,spot=spot))
    return sorted(out,key=lambda x:(abs(x['legs'][0]['delta']), abs(x['legs'][1]['delta']-.45),-x['upside']))[:50]


def package_close(chain,legs,now):
    rows={(r['right'],r['strike'],r['expiry']):r for r in chain.get('rows',[])}
    results=[]
    for leg in legs:
        row=rows.get((leg['right'],leg['strike'],leg['expiry'].replace('-','')),{})
        side='ask' if leg['qty']<0 else 'bid'; price=executable_quote(row,side,now)
        if price is None or row.get(side+'_size',0)<abs(leg['qty']): return None
        results.append((price,row[side+'_at']))
    return results


# Leg order is part of each named template: role, option right, signed ratio,
# expiry group (0 = near). This is structure validation, not course trade approval.
OPTION_TEMPLATES = {
    'long-call': ('Long call', 'bull-call', [('Buy call','C',1,0)]),
    'long-put': ('Long put', 'bear-put', [('Buy put','P',1,0)]),
    'protective-put': ('Protective put', 'bear-put', [('Buy protective put','P',1,0)]),
    'covered': ('Covered call', 'covered', [('Sell covered call','C',-1,0)]),
    'cash-secured': ('Cash-secured put', 'cash-secured', [('Sell cash-secured put','P',-1,0)]),
    'wheel-put': ('Wheel · short put stage', 'wheel', [('Sell cash-secured put','P',-1,0)]),
    'wheel-call': ('Wheel · covered call stage', 'wheel', [('Sell covered call','C',-1,0)]),
    'bull-call': ('Bull call spread', 'bull-call', [('Buy lower call','C',1,0),('Sell higher call','C',-1,0)]),
    'bear-put': ('Bear put spread', 'bear-put', [('Buy higher put','P',1,0),('Sell lower put','P',-1,0)]),
    'bull-put': ('Bull put credit spread', 'credit', [('Buy lower put','P',1,0),('Sell higher put','P',-1,0)]),
    'bear-call': ('Bear call credit spread', 'credit', [('Sell lower call','C',-1,0),('Buy higher call','C',1,0)]),
    'iron': ('Iron condor', 'iron', [('Buy lower put','P',1,0),('Sell upper put','P',-1,0),('Sell lower call','C',-1,0),('Buy upper call','C',1,0)]),
    'crouching': ('Crouching Bull', 'crouching', [('Sell near put','P',-1,0),('Buy deferred call','C',1,1),('Sell higher deferred call','C',-1,1)]),
    'diagonal': ('Call diagonal', 'diagonal', [('Sell near call','C',-1,0),('Buy lower deferred call','C',1,1)]),
    'hammer': ('DS Hammer', 'hammer', [('Sell near call','C',-1,0),('Buy lower deferred call','C',1,1)]),
    'c2d': ('C2D · starting calendar', 'c2d', [('Sell near call','C',-1,0),('Buy deferred call','C',1,1)]),
    'calendar-call': ('Call calendar', 'calendar', [('Sell near call','C',-1,0),('Buy deferred call','C',1,1)]),
    'calendar-put': ('Put calendar', 'calendar', [('Sell near put','P',-1,0),('Buy deferred put','P',1,1)]),
    'synthetic-long': ('Synthetic long', 'calendar', [('Buy call','C',1,0),('Sell put','P',-1,0)]),
    'synthetic-short': ('Synthetic short', 'calendar', [('Sell call','C',-1,0),('Buy put','P',1,0)]),
    'bull-bang': ('Bull Bang', 'earnings', [('Buy protective put','P',1,0),('Sell higher put','P',-1,0),('Buy call','C',1,0)]),
    'collar': ('Bull Bang Collar', 'diagonal', [('Sell near call','C',-1,0),('Buy deferred protective put','P',1,1),('Sell higher deferred put','P',-1,1),('Buy deferred call','C',1,1)]),
    'earnings-call': ('Earnings Probability · calls', 'earnings', [('Buy lowest call','C',1,0),('Sell middle calls','C',-3,0),('Buy highest calls','C',2,0)]),
    'earnings-put': ('Earnings Probability · puts', 'earnings', [('Buy highest put','P',1,0),('Sell middle puts','P',-3,0),('Buy lowest puts','P',2,0)]),
}
SHARE_TEMPLATES={'covered','wheel-call','protective-put'}


def valid_option_strikes(key, x):
    if key in ('bull-call','bull-put','bear-call','iron','bull-bang','earnings-call'): return all(a<b for a,b in zip(x,x[1:]))
    if key in ('bear-put','earnings-put','diagonal'): return all(a>b for a,b in zip(x,x[1:]))
    if key=='hammer': return x[0]>=x[1]
    if key in ('calendar-call','calendar-put','c2d','synthetic-long','synthetic-short'): return x[0]==x[1]
    if key=='crouching': return x[0]<x[1]<x[2]
    if key=='collar': return x[1]<x[2]<x[3]<=x[0] and x[2]-x[1]<=10
    return True


def option_payoff(legs,cash,shares=0,basis=None):
    if len({l['expiry'] for l in legs})!=1: return None
    def payoff(spot):
        return cash+shares*(spot-(basis or 0))+sum(l['qty']*100*max(0,(spot-l['strike'])*(1 if l['right']=='C' else -1)) for l in legs)
    points=sorted({0,*[l['strike'] for l in legs]})
    values=[payoff(x) for x in points]
    tail=shares+100*sum(l['qty'] for l in legs if l['right']=='C')
    roots=[]
    for a,b,pa,pb in zip(points,points[1:],values,values[1:]):
        if pa*pb<0: roots.append(a+(b-a)*(-pa)/(pb-pa))
    if tail and values[-1]*tail<0: roots.append(points[-1]-values[-1]/tail)
    return dict(best=round(max(values),2) if tail<=0 else None, worst=round(min(values),2) if tail>=0 else None,
                breakevens=sorted({round(x,4) for x in roots+[p for p,v in zip(points,values) if abs(v)<.000001]}))
