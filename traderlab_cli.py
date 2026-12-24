"""Local, authenticated JSON client for TraderLab. No third-party dependencies."""
import argparse
from getpass import getpass
from http.cookies import SimpleCookie
import json
import os
from pathlib import Path
import sys
import tempfile
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener


READS = {
    'session': (), 'dashboard': ('portfolio',), 'broker_status': (),
    'strategies': (), 'strategy_guide': ('key',), 'history': ('symbol', 'strategy', 'history_source'),
    'scanner_workspace': (), 'scan_job': ('id',), 'scan_runs': (),
    'watchlist': (), 'scan_watchlists': (), 'portfolios': (), 'portfolio': ('portfolio',),
    'trades': ('portfolio',), 'review': ('portfolio', 'follow'), 'experiments': ('portfolio',),
    'health': (), 'fundamentals': ('symbol',), 'option': ('portfolio',), 'option_templates': (),
    'chain': ('symbol', 'expiry'), 'jade_scan': ('symbol', 'expiry'),
    'option_mark': ('portfolio', 'id'),
}
SESSION_DIR = Path(__file__).resolve().parent / '.workspace'


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


class Client:
    def __init__(self, port):
        self.base = f'http://127.0.0.1:{port}/api/'
        self.file = SESSION_DIR / f'cli-session-{port}'
        self.http = build_opener(ProxyHandler({}), NoRedirect())

    def request(self, route, params=None, data=None, authenticated=True):
        query = '?' + urlencode(params) if params else ''
        headers = {'Accept': 'application/json'}
        if authenticated and self.file.exists():
            headers['Cookie'] = 'trader=' + self.file.read_text(encoding='ascii').strip()
        body = None
        if data is not None:
            headers.update({'Content-Type': 'application/json', 'X-Trader-Request': '1'})
            body = json.dumps(data).encode()
        try:
            with self.http.open(Request(self.base + route + query, data=body, headers=headers), timeout=30) as res:
                return json.load(res), res.headers.get('Set-Cookie', '')
        except HTTPError as exc:
            try:
                message = json.load(exc).get('error', exc.reason)
            except (ValueError, AttributeError):
                message = exc.reason
            raise ValueError(f'HTTP {exc.code}: {message}') from None
        except URLError as exc:
            raise ValueError(f'Cannot reach TraderLab at {self.base}: {exc.reason}') from None

    def login(self, username):
        if not sys.stdin.isatty() or not sys.stderr.isatty():
            raise ValueError('Run login yourself in an interactive terminal; never paste credentials into an agent prompt.')
        user, header = self.request('login', data={'name': username, 'password': getpass('TraderLab password: ')}, authenticated=False)
        token = SimpleCookie(header).get('trader')
        if not user.get('name') or not token or not token.value:
            raise ValueError('Login did not return a usable session.')
        self.file.parent.mkdir(mode=0o700, exist_ok=True)
        fd, filename = tempfile.mkstemp(dir=self.file.parent, prefix='.cli-session-')
        try:
            with os.fdopen(fd, 'w', encoding='ascii') as stream:
                stream.write(token.value)
            os.replace(filename, self.file)
        finally:
            Path(filename).unlink(missing_ok=True)
        return user

    def logout(self):
        # Keep the credential available for a retry if server-side revocation fails.
        result, _ = self.request('logout', data={})
        self.file.unlink(missing_ok=True)
        return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8000)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('routes', help='List supported GET routes and query parameters')
    commands.add_parser('login', help='Open a regular workspace session').add_argument('username')
    commands.add_parser('logout', help='Revoke the CLI session')
    read = commands.add_parser('get', help='Read a route as JSON (' + ', '.join(READS) + ')')
    read.add_argument('route', choices=READS)
    read.add_argument('params', nargs='*', metavar='key=value')
    scan = commands.add_parser('scan', help='Start an explicit paper scan')
    scan.add_argument('--strategy', default='')
    scan.add_argument('--universe', default=None, help='auto, sp500, us, imported, watchlist, custom, or saved:<id>')
    scan.add_argument('--symbols', help='Comma-separated tickers; requires the custom universe (default when provided)')
    scan.add_argument('--date', help='Historical as-of date (YYYY-MM-DD)')
    scan.add_argument('--grade', type=int, choices=range(1, 5), default=1)
    scan.add_argument('--output', choices=('entries', 'matched', 'eligible'), default='entries')
    scan.add_argument('--history-source', choices=('preferred', 'ibkr'), help='Use IBKR history only, or prefer private imports')
    scan.add_argument('--fetch', action='store_true', help='Allow read-only IBKR history downloads')
    scan.add_argument('--quality', action='store_true', help='Apply the app’s execution-quality filter')
    fund = commands.add_parser('fundamentals', help='Refresh missing IBKR fundamentals in a local sign-in browser')
    fund.add_argument('symbol')
    fund.add_argument('--force', action='store_true')
    watch = commands.add_parser('wait', help='Poll an existing scan; timeout does not cancel the scan')
    watch.add_argument('id')
    watch.add_argument('--seconds', type=int, default=60)
    args = parser.parse_args(argv)
    if not 1 <= args.port <= 65535:
        parser.error('invalid port')
    client = Client(args.port)
    try:
        if args.command == 'routes': result = READS
        elif args.command == 'login': result = client.login(args.username)
        elif args.command == 'logout': result = client.logout()
        elif args.command == 'get':
            params = {}
            for entry in args.params:
                key, sep, value = entry.partition('=')
                if not sep or key not in READS[args.route] or key in params:
                    parser.error(f'Invalid parameter for {args.route}: {key}')
                params[key] = value
            result, _ = client.request(args.route, params)
        elif args.command == 'fundamentals':
            result, _ = client.request('fundamentals',data={'symbol':args.symbol,'force':args.force})
        elif args.command == 'scan':
            data = {key: getattr(args, key) for key in ('strategy', 'universe', 'symbols', 'date', 'grade', 'output', 'history_source', 'fetch', 'quality') if getattr(args, key) is not None}
            result, _ = client.request('scan', data=data)
        else:
            if args.seconds < 0: parser.error('wait seconds must not be negative')
            end = time.monotonic() + args.seconds
            while True:
                result, _ = client.request('scan_job', {'id': args.id})
                remaining = end - time.monotonic()
                if result['state'] in ('done', 'error') or remaining <= 0: break
                time.sleep(min(1, remaining))
        print(json.dumps(result, indent=2))
        return 1 if args.command == 'wait' and result['state'] == 'error' else 0
    except (ValueError, OSError) as exc:
        print(f'TraderLab: {exc}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
