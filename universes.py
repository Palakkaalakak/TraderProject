"""Public membership lists; price and liquidity must come from actual daily bars."""
import csv
import io
import json
import re
import threading
import time
from urllib.request import Request, urlopen

import storage

SP_URL='https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv'
US_URL='https://www.nasdaqtrader.com/dynamic/SymDir/nasdaqtraded.txt'
VALID=re.compile(r'[A-Z][A-Z0-9.-]{0,11}')
LOCK=threading.Lock()


def _download(url):
    req=Request(url,headers={'User-Agent':'TraderLab universe research/1.0'})
    with urlopen(req,timeout=12) as response:
        return response.read(3_000_000).decode('utf-8-sig')


def _source(key):
    if key=='sp500':
        rows=csv.DictReader(io.StringIO(_download(SP_URL)))
        return {_symbol(row['Symbol']) for row in rows},'S&P 500 constituents · datasets mirror'
    rows=csv.DictReader(io.StringIO(_download(US_URL)),delimiter='|')
    def common(r):
        name=r.get('Security Name') or ''
        return r.get('Test Issue')=='N' and r.get('ETF')=='N' and r.get('Listing Exchange') in ('Q','N','A','P','Z','V') and not re.search(r'\b(warrants?|rights?|units?|preferred|notes?|funds?|ETNs?|ETFs?|acquisition corp)\b',name,re.I)
    return {_symbol(row.get('Symbol','')) for row in rows if common(row)},'US exchange listings · Nasdaq Trader (stock filter)'


def _symbol(sym): return sym.strip().upper().replace('-','.')


def members(key):
    if key not in ('sp500','us'): raise ValueError('Unsupported scan universe')
    path=storage.DATA/f'universe-{key}.json'
    with LOCK:
        old=None
        if path.is_file():
            try: old=json.loads(path.read_text())
            except (OSError,ValueError): pass
        if old and time.time()-old['at']<86400: return old['symbols'],old['source'],False
        try:
            values,source=_source(key)
            symbols=sorted(v for v in values if VALID.fullmatch(v))
            if len(symbols)<(490 if key=='sp500' else 1000): raise ValueError('Incomplete index constituent list')
            tmp=path.with_suffix('.tmp'); tmp.write_text(json.dumps(dict(at=time.time(),symbols=symbols,source=source))); tmp.replace(path)
            return symbols,source,False
        except (OSError,ValueError,KeyError):
            if old: return old['symbols'],old['source'],True
            raise ValueError('Could not load the selected market universe. Try again or choose Imported history or My watchlist.') from None
