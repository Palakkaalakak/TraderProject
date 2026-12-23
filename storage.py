"""Account-isolated SQLite event storage, modeled on VMI's local workspace boundary."""
from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3

ROOT=Path(__file__).resolve().parent
DATA=ROOT/'.workspace'
NAME=re.compile(r'[a-z0-9][a-z0-9_-]{2,31}')

def now(): return datetime.now(timezone.utc).isoformat(timespec='seconds')
def day(): return now()[:10]

def password_hash(password,salt=None):
    salt=salt or secrets.token_hex(16)
    digest=hashlib.scrypt(password.encode(),salt=bytes.fromhex(salt),n=2**14,r=8,p=1).hex()
    return f'{salt}:{digest}'

def verify(encoded,password): return hmac.compare_digest(encoded,password_hash(password,encoded.split(':')[0]))
DUMMY=password_hash(secrets.token_hex())

@contextmanager
def db():
    con=sqlite3.connect(DATA/'trader.sqlite3',timeout=10)
    con.row_factory=sqlite3.Row
    try:
        with con: yield con
    finally: con.close()

def init():
    DATA.mkdir(mode=0o700,exist_ok=True)
    with db() as c:
        c.executescript('''PRAGMA journal_mode=WAL;
        CREATE TABLE IF NOT EXISTS accounts(name TEXT PRIMARY KEY,password TEXT NOT NULL,admin INTEGER NOT NULL DEFAULT 0,second TEXT,disabled INTEGER NOT NULL DEFAULT 0);
        CREATE TABLE IF NOT EXISTS sessions(token TEXT PRIMARY KEY,owner TEXT NOT NULL,expires TEXT NOT NULL,demo INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS records(owner TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,body TEXT NOT NULL, PRIMARY KEY(owner,kind,id));
        CREATE TABLE IF NOT EXISTS broker_history(symbol TEXT PRIMARY KEY,body TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);''')
        if 'elevated' not in {row['name'] for row in c.execute('PRAGMA table_info(sessions)')}:
            c.execute('ALTER TABLE sessions ADD COLUMN elevated INTEGER NOT NULL DEFAULT 0')
        # Remove only obsolete anonymous demo records, never named workspaces.
        c.execute("DELETE FROM sessions WHERE demo=1")
        c.execute("DELETE FROM records WHERE owner LIKE 'demo:%'")
        # Promote only the app's broker-generated records. Imports and workspace
        # artifacts remain private. Merge windows from earlier installations once.
        legacy=c.execute("SELECT owner,id,body FROM records WHERE kind='history' AND json_extract(body,'$.source')='IBKR daily history'").fetchall()
        for owner,symbol,raw in legacy:
            old=json.loads(raw); shared=cached_broker_history(c,symbol) or {}
            primary,secondary=sorted((old,shared),key=lambda row:row.get('updated',''))
            by_day={b['date']:b for row in (primary,secondary) for b in row.get('bars',[])}
            attempts=primary.get('scan_attempts',{}).copy()
            for day,n in secondary.get('scan_attempts',{}).items(): attempts[day]=max(n,attempts.get(day,0))
            put_broker_history(c,symbol,{**primary,**secondary,'bars':[by_day[k] for k in sorted(by_day)],'scan_attempts':attempts})
            c.execute("DELETE FROM records WHERE owner=? AND kind='history' AND id=?",(owner,symbol))
        secret,second=os.getenv('TRADER_ADMIN_PASSWORD'),os.getenv('TRADER_ADMIN_SECOND_PASSWORD')
        if secret and second and len(secret)>=12 and len(second)>=12 and secret!=second and not c.execute("SELECT 1 FROM accounts WHERE name='admin'").fetchone():
            c.execute('INSERT INTO accounts(name,password,admin,second) VALUES(?,?,1,?)',('admin',password_hash(secret),password_hash(second)))

def token_digest(token): return hashlib.sha256(token.encode()).hexdigest()

def make_session(c,owner,elevated=False):
    token=secrets.token_urlsafe(32)
    expires=(datetime.now(timezone.utc)+timedelta(hours=12)).isoformat(timespec='seconds')
    c.execute('DELETE FROM sessions WHERE expires<?',(now(),))
    c.execute('INSERT INTO sessions(token,owner,expires,demo,elevated) VALUES(?,?,?,0,?)',(token_digest(token),owner,expires,int(elevated)))
    return token

def session(c,token):
    if not token: return None
    r=c.execute('SELECT s.owner,s.elevated FROM sessions s JOIN accounts a ON a.name=s.owner WHERE s.token=? AND s.expires>? AND s.demo=0 AND a.disabled=0',(token_digest(token),now())).fetchone()
    return (r['owner'],bool(r['elevated'])) if r else None

def ledger(c,owner,kind,portfolio):
    return [r for r in records(c,owner,kind) if r.get('portfolio','default')==portfolio]


def put(c,owner,kind,body,id=None):
    id=id or secrets.token_hex(8)
    body={**body,'id':id}
    c.execute('INSERT INTO records VALUES(?,?,?,?) ON CONFLICT(owner,kind,id) DO UPDATE SET body=excluded.body',(owner,kind,id,json.dumps(body,allow_nan=False)))
    return body

def get(c,owner,kind,id):
    row=c.execute('SELECT body FROM records WHERE owner=? AND kind=? AND id=?',(owner,kind,id)).fetchone()
    return json.loads(row[0]) if row else None

def records(c,owner,kind):
    return [json.loads(r[0]) for r in c.execute('SELECT body FROM records WHERE owner=? AND kind=? ORDER BY rowid DESC',(owner,kind))]


def market_history(c,owner,symbol):
    private=get(c,owner,'history',symbol)
    if private and private.get('source')!='IBKR daily history': return private
    shared=c.execute('SELECT body FROM broker_history WHERE symbol=?',(symbol,)).fetchone()
    return json.loads(shared[0]) if shared else private


def cached_broker_history(c,symbol):
    row=c.execute('SELECT body FROM broker_history WHERE symbol=?',(symbol,)).fetchone()
    return json.loads(row[0]) if row else None


def put_broker_history(c,symbol,body):
    c.execute('INSERT INTO broker_history VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET body=excluded.body',
              (symbol,json.dumps({**body,'id':symbol},allow_nan=False)))
