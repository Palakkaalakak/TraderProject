"""First-run dependency setup and local browser launch."""
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import webbrowser

ROOT=Path(__file__).resolve().parent


def ensure_deps():
    if sys.version_info<(3,11):
        raise SystemExit('Install Python 3.11 or newer.')
    if Path(sys.prefix).resolve()!=(ROOT/'.venv').resolve():
        raise SystemExit('Run the project Start launcher to create and use its private .venv.')
    requirements=ROOT/'requirements.txt'
    digest=hashlib.sha256(requirements.read_bytes()).hexdigest()
    data=ROOT/'.workspace'; data.mkdir(mode=0o700,exist_ok=True)
    stamp=Path(sys.prefix)/'.trader-dependencies'
    if stamp.exists() and stamp.read_text()==digest: return
    with tempfile.TemporaryDirectory(dir=data) as temp:
        env={**os.environ,'TMPDIR':temp,'TEMP':temp,'TMP':temp,'PIP_NO_CACHE_DIR':'1','PIP_DISABLE_PIP_VERSION_CHECK':'1'}
        subprocess.run([sys.executable,'-m','pip','install','-r',str(requirements)],env=env,check=True)
    stamp.write_text(digest)


def main():
    ensure_deps()
    if '--dependencies-only' in sys.argv: return
    os.environ.setdefault('TRADER_IB_ENABLED','1')
    os.environ.setdefault('TRADER_GITHUB_REQUIRED','1')
    os.environ['TRADER_HOST']='127.0.0.1'
    import app
    app.serve(on_start=lambda url: threading.Timer(.2,webbrowser.open,args=(url,)).start())


if __name__=='__main__': main()
