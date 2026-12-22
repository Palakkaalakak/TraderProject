"""TraderProject-only GitHub setup and explicit encrypted backup/restore."""
import base64
import json
import os
import re
import tempfile
import threading
from urllib.error import HTTPError, URLError
from urllib.request import Request, build_opener, HTTPRedirectHandler

import storage as s

REPO='Palakkaalakak/TraderProject'
PATH='backups/trader/v1/workspace.fernet'
MAX_BYTES=20*1024*1024
LOCK=threading.Lock()


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


class GitHub:
    def __init__(self,token):
        self.token=token.strip()
        if not re.fullmatch(r'[A-Za-z0-9_]{20,255}',self.token):
            raise ValueError('Enter a valid GitHub personal access token.')
        self.request('GET','')

    def request(self,method,path,body=None,missing=False):
        req=Request(f'https://api.github.com/repos/{REPO}{path}',data=json.dumps(body).encode() if body else None,method=method,headers={'Authorization':f'Bearer {self.token}','Accept':'application/vnd.github+json','Content-Type':'application/json','X-GitHub-Api-Version':'2022-11-28','User-Agent':'TraderLab-Workspace'})
        try:
            with build_opener(NoRedirect()).open(req,timeout=15) as result:
                return json.loads(result.read(32*1024*1024))
        except HTTPError as exc:
            if exc.code==404 and missing: return None
            if method=='PUT' and exc.code in (409,422): raise ValueError('Remote revision changed, or GitHub rejected the write. No remote data was overwritten.') from None
            raise ValueError(f'GitHub request failed ({exc.code}). Check access to {REPO}, Contents permissions, and branch rules.') from None
        except URLError:
            raise ValueError('GitHub is unreachable. Local records were retained.') from None

    def entry(self):
        return self.request('GET',f'/contents/{PATH}?ref=main',missing=True)

    def read(self,entry):
        sha=entry['sha']
        if not re.fullmatch(r'[a-f0-9]{40}',sha) or entry.get('size',0)>MAX_BYTES: raise ValueError('Invalid or oversized GitHub workspace backup.')
        blob=self.request('GET',f'/git/blobs/{sha}')
        return base64.b64decode(blob['content'])

    def write(self,blob,sha=None):
        if len(blob)>MAX_BYTES: raise ValueError('Backup exceeds 20 MB. Export or archive larger datasets locally.')
        body=dict(branch='main',message='Update encrypted TraderLab workspace backup',content=base64.b64encode(blob).decode())
        if sha: body['sha']=sha
        return self.request('PUT',f'/contents/{PATH}',body)['content']['sha']


def config_path(): return s.DATA/'github-workspace.json'


def config():
    p=config_path()
    return json.loads(p.read_text(encoding='utf-8')) if p.exists() else None


def save_config(data):
    path=config_path(); fd,tmp=tempfile.mkstemp(dir=path.parent,prefix='.github-')
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as file: json.dump(data,file)
        os.replace(tmp,path)
    finally:
        if os.path.exists(tmp): os.unlink(tmp)


def cipher(key):
    try:
        from cryptography.fernet import Fernet
    except ImportError:
        raise ValueError('Install the project requirements before connecting GitHub.') from None
    try: return Fernet(key.encode('ascii'))
    except (UnicodeError,ValueError): raise ValueError('Enter the recovery key from the original TraderLab installation.') from None


def snapshot(c):
    accounts=[dict(x) for x in c.execute('SELECT * FROM accounts ORDER BY name')]
    records=[dict(x) for x in c.execute("SELECT r.* FROM records r JOIN accounts a ON a.name=r.owner WHERE r.kind!='history' OR json_extract(r.body,'$.source')!='IBKR daily history' ORDER BY r.rowid")]
    return {'version':1,'accounts':accounts,'records':records,'settings':[dict(x) for x in c.execute('SELECT * FROM settings ORDER BY key')]}


def pack(data,key): return cipher(key).encrypt(json.dumps(data,separators=(',',':'),allow_nan=False).encode())


def unpack(blob,key):
    from cryptography.fernet import InvalidToken
    try: data=json.loads(cipher(key).decrypt(blob))
    except (InvalidToken,ValueError,UnicodeError): raise ValueError('The recovery key does not match this TraderLab backup.') from None
    if data.get('version')!=1 or not any(a['name']=='admin' and a['admin'] and a['second'] for a in data['accounts']):
        raise ValueError('Unsupported TraderLab workspace backup.')
    return data


def restore(c,data):
    if c.execute('SELECT 1 FROM accounts LIMIT 1').fetchone():
        raise ValueError('Restore requires a fresh installation. Existing local workspaces were not replaced.')
    c.executemany('INSERT INTO accounts(name,password,admin,second,disabled) VALUES(:name,:password,:admin,:second,:disabled)',data['accounts'])
    c.executemany('INSERT INTO records(owner,kind,id,body) VALUES(:owner,:kind,:id,:body)',data['records'])
    c.executemany('INSERT INTO settings(key,value) VALUES(:key,:value)',data['settings'])


def setup(c,token,key,first,second,mode):
    with LOCK:
        local=config(); gh=GitHub(token); remote=gh.entry()
        if mode=='check': return {'remote':bool(remote),'message':'TraderLab backup found' if remote else 'Repository reachable; no TraderLab backup exists.'}
        if mode=='reconnect':
            if not local or not remote: raise ValueError('There is no linked remote backup to reconnect.')
            unpack(gh.read(remote),local['key'])
            save_config({**local,'token':token})
            return {'message':'GitHub token updated locally.'}
        if local: raise ValueError('This installation is already linked. Use Reconnect token.')
        if mode=='restore':
            if not remote: raise ValueError('There is no TraderLab backup in this repository.')
            data=unpack(gh.read(remote),key); c.execute('BEGIN IMMEDIATE'); restore(c,data)
            save_config(dict(token=token,key=key,sha=remote['sha']))
            return {'message':'Workspace restored. Sign in with your original TraderLab credentials.'}
        if mode!='create': raise ValueError('Choose a GitHub setup action.')
        if remote: raise ValueError('A backup already exists. Restore it with its recovery key instead.')
        if not 12<=len(first)<=128 or not 12<=len(second)<=128 or first==second: raise ValueError('Set two different administrator passwords, each 12–128 characters.')
        from cryptography.fernet import Fernet
        c.execute('BEGIN IMMEDIATE')
        existing=c.execute("SELECT * FROM accounts WHERE name='admin'").fetchone()
        if existing:
            if not s.verify(existing['password'],first) or not s.verify(existing['second'],second): raise PermissionError('Use the existing administrator passwords to link this installation.')
        else: c.execute("INSERT INTO accounts(name,password,admin,second) VALUES('admin',?,1,?)",(s.password_hash(first),s.password_hash(second)))
        key=Fernet.generate_key().decode(); sha=gh.write(pack(snapshot(c),key))
        save_config(dict(token=token,key=key,sha=sha))
        return {'key':key,'message':'GitHub workspace created. Save the recovery key and sign in as admin.'}


def sync(c):
    with LOCK:
        local=config()
        if not local: raise ValueError('Set up GitHub on this installation first.')
        c.execute('BEGIN'); data=snapshot(c); c.commit()
        gh=GitHub(local['token']); latest=gh.entry()
        if not latest or latest['sha']!=local['sha']:
            raise ValueError('Backup changed on another installation. Local data is intact; do not alternate writers.')
        if unpack(gh.read(latest),local['key'])==data:
            return {'message':'GitHub backup is already up to date.'}
        sha=gh.write(pack(data,local['key']),local['sha']); save_config({**local,'sha':sha})
        return {'message':'Encrypted workspace backup saved to GitHub.'}
