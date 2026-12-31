#!/usr/bin/env python3
"""Fast watcher: a phone alert within seconds of a proven team wallet buying a token.

  * EVM (Robinhood, BSC, Base, Ethereum): follows each chain head (eth_blockNumber every ~1 s) and pulls only the
    new blocks with eth_getLogs, ERC-20 Transfer topic, topics[2] = our wallets, chunked to what each public
    endpoint accepts. Endpoints rotate on 429 / limit errors; every query overlaps the last few seconds of blocks
    so a lagging load-balanced backend can never make us skip a block.
  * Solana: one websocket logsSubscribe {mentions: [wallet]} per wallet, spread over several connections and free
    endpoints, then getTransaction (commitment confirmed) and the same swap parser as the slow scanner. Wallets
    that could not be subscribed, or whose connection is down, are polled (getSignaturesForAddress); every wallet
    is also swept every few minutes, and a reconnect triggers an immediate catch-up, so no buy is missed. Without
    the optional `websockets` package everything falls back to polling.
  * Every quality gate of the old loop stays (min $50, proven + unflagged teams, base coins, age, honeypot,
    holder / dump-ring checks, 3 h cooldown, 30 alerts / hour). Token info and safety results are cached and run
    in parallel; if they are not back ~3 s after the buy was seen, the alert goes out marked "checks pending"
    (a follow-up is sent if a pending check later finds a honeypot).
  * A wallet buying after 30+ days without any activity we saw is tagged "woke up after N days".
  * Latency per buy and per alert (block/slot time -> seen -> alert sent) with a median / p90 summary every 10 min.

The full scanner (scan.py) does everything else on a slower loop. This one keeps no history and commits nothing.
Standard library only, plus `websockets` when installed.
"""
import collections
import http.client
import json
import os
import queue
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, wait as fwait

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import scan as S  # noqa: E402

try:
    if os.environ.get('FAST_NO_WS', '') in ('1', 'true'):
        raise ImportError('websockets disabled by FAST_NO_WS')
    from websockets.sync.client import connect as ws_connect
except Exception:                                    # not installed (or too old): Solana falls back to polling
    ws_connect = None


def _env(name, default):
    return os.environ.get(name, '').strip() or default


S.RUN_BUDGET = 1e12                      # scan.left() is always large here; this loop has its own end time
START = time.time()
END = START + float(_env('FAST_SECONDS', str(5 * 3600 + 1500)))
TOPIC = os.environ.get('NTFY_TOPIC', '').strip()
DRY_RUN = os.environ.get('DRY_RUN', '').strip().lower() not in ('', '0', 'false', 'no')
MIN_USD = float(_env('FAST_MIN_USD', '50'))
CYCLE = float(_env('FAST_CYCLE', '15'))          # Solana: polling interval for wallets without a live subscription
SWEEP = float(_env('FAST_SWEEP', '300'))         # Solana: every wallet is also polled this often (dead-sub safety net)
CHECK_TIMEOUT = float(_env('FAST_CHECK_TIMEOUT', '3'))   # never wait longer than this for token / safety checks
AGG_WINDOW = float(_env('FAST_AGG_WINDOW', '0.8'))       # collect sibling-wallet buys of the same token this long
VALUE_TIMEOUT = float(_env('FAST_VALUE_TIMEOUT', '8'))   # the $ value is a hard gate: wait up to this long for it
STATS_EVERY = float(_env('FAST_STATS_EVERY', '600'))
RELOAD_EVERY = float(_env('FAST_RELOAD_EVERY', '1800'))
WOKE_DAYS = float(_env('FAST_WOKE_DAYS', str(getattr(S, 'WOKE_DAYS', 30))))
GIT_PULL = _env('FAST_GIT_PULL', '1') == '1'
FRESH_H = float(_env('FAST_FRESH_H', '6'))              # Dec 26 (user): a fresh launch is at most 6 hours old ...
FRESH_MC = float(_env('FAST_FRESH_MC', '1000000'))      # ... and bought at a market cap of at most $1M
MAX_AGE = float(_env('FAST_MAX_AGE_H', '168')) * 3600  # Dec 30: 7 days, but past 3 days only a SECOND RUN is pushed (see alert)
OLD_AGE = 72 * 3600                      # Dec 25 (user): no pushes for old tokens: only coins under 3 days old ...
RERUN_X = 0.5                            # ... unless it is a SECOND RUN: a coin under 7 days, back under half its high (XENO)
WATCH_PER_HOUR = 8                       # Dec 30 (user: "don't miss coins because only 1 wallet bought"): watch-only pushes
PER_HOUR = 30                            # never more than this many fast alerts an hour
CLEAN_RESERVE = 8                        # of those, kept for clean / winning-crew alerts (warnings get the rest)
RECHECK_S = 600                          # an unchecked alert is re-checked this long for a real scam
COOLDOWN = 7 * 86400                     # Dec 25 (user): first buy only: one alert per token per week, even across restarts
LATE_WAIT = float(_env('FAST_LATE_WAIT', '120'))   # checks not back in CHECK_TIMEOUT: keep checking this long, then drop


def blockers(why, chain=''):
    """Problems that stop a phone alert. In 2 days of alerts (13-15 Dec) tokens with liquidity under $10K reached 2x
    9% of the time (Robinhood 8%, 186 alerts) against 50% for clean ones, so those are no longer pushed. Only a
    moderate holder concentration is still sent, with a warning. Everything else (dump ring active, insiders
    dumping, copycat name, honeypot / mint / freeze, fake market cap) blocks."""
    # Dec 25 (user: "why would we miss small cap coins, most start off really small and go on to millions"): only a
    # real scam stops the push (honeypot, mint / freeze authority, fake market cap). Low or unknown liquidity, tiny
    # market cap, few or concentrated holders, copycat names, dump-ring or flagged wallets go out WITH the alert as
    # warnings (lower priority), so early small caps are never dropped. The 13-15 Dec data (liquidity under $10K
    # doubled 9% of the time against 50% for clean coins) is why they are marked risky instead of sent as clean.
    hard = []
    for w in why:
        if S.real_scam(w) or (w == 'market cap far above liquidity' and chain not in S.LIQ_ZERO_UNKNOWN):
            hard.append(w)
    return hard
MAX_LATE = 900                           # a buy found more than 15 min late is not worth a "fast" alert
EVM_FAST = ('Robinhood', 'BSC', 'Base', 'Ethereum') + tuple(S.NEW_CHAINS)   # Ink, X Layer (28 Dec)
SOL = 'So11111111111111111111111111111111111111112'

# EVM head following
EVM_POLL = {'Robinhood': 1.0, 'BSC': 1.0, 'Base': 1.0, 'Ethereum': 2.0}
EVM_POLL.update({c: max(1.0, S.EVM[c]['block_s']) for c in S.NEW_CHAINS})
for _kv in _env('FAST_EVM_POLL', '').split(','):        # e.g. FAST_EVM_POLL="BSC=1.5,Base=0.8"
    if '=' in _kv:
        EVM_POLL[_kv.split('=')[0].strip()] = float(_kv.split('=')[1])
OVERLAP_S = float(_env('FAST_OVERLAP_S', '5'))   # every getLogs re-covers the last few seconds of blocks
MAX_BEHIND = 900                                 # fell further behind than this: jump to the head
MAX_WINDOWS = 10                                 # getLogs block windows per tick (catching up after an outage)
# public endpoints that may also take wallet-only log filters; each is tested at start and used only if it passes
EXTRA_EVM = {
    'BSC': ['https://bsc-dataseed.bnbchain.org', 'https://bsc-dataseed1.defibit.io', 'https://bsc.meowrpc.com',
            'https://bsc-mainnet.public.blastapi.io', 'https://binance.llamarpc.com', 'https://bsc-rpc.publicnode.com'],
    'Base': ['https://gateway.tenderly.co/public/base', 'https://mainnet.base.org', 'https://base.meowrpc.com',
             'https://base.llamarpc.com', 'https://base-rpc.publicnode.com'],
    # publicnode is not tried for Ethereum logs: it answers every filter without a contract address with "Please
    # specify an address in your request or ... order a dedicated full node" (Dec 24). drpc takes 50-block wallet
    # filters, 1rpc 5-block ones (its block cap is learned in the probe).
    'Ethereum': ['https://eth.drpc.org', 'https://1rpc.io/eth'],
    'Robinhood': [],
}
EXTRA_EVM.update({c: [] for c in S.NEW_CHAINS})
PROBE_EXTRA = _env('FAST_PROBE_EXTRA', '1') == '1'
QUOTA_REST = float(_env('FAST_QUOTA_REST', '1800'))   # an endpoint whose daily allowance is spent rests this long
TOPIC_TRY = int(_env('FAST_TOPICS', '200'))           # wallets per log filter to try first; learned per endpoint
MAX_SUBCALLS = 4                                      # an endpoint needing more pieces than this is a last resort
# coins that are money, not picks (also learned at runtime from the token cache by symbol)
BASE_TOKENS = {
    'BSC': {'0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c', '0x55d398326f99059ff775485246999027b3197955',
            '0x8ac76a51cc950d9822d68b83fe1ad97b32cd580d', '0xe9e7cea3dedca5984780bafc599bd69add087d56',
            '0x7130d2a12b9bcbfae4f2634d864a1ee1ce3ead9c', '0x2170ed0880ac9a755fd29b2688956bd959f933f8'},
    'Base': {'0x4200000000000000000000000000000000000006', '0x833589fcd6edb6e08f4c7c32d4f71b54bda02913',
             '0xcbb7c0000ab88b473b1f5afd9ef808440eed33bf', '0xd9aaec86b65d86f6a7b5b1b0c42ffa531710b6ca'},
    'Ethereum': {'0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2', '0xdac17f958d2ee523a2206206994597c13d831ec7',
                 '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48', '0x2260fac5e5542a773aa44fbcfedf7c193bc2c599',
                 '0x6b175474e89094c44da98b954eedeac495271d0f'},
    'Robinhood': {'0x0bd7d308f8e1639fab988df18a8011f41eacad73', '0xce4fad1aad37b07ae8d7707de5642e185d9d9019'},
}
BASE_TOKENS.update({c: {a.lower() for a in v['base']} for c, v in S.NEW_CHAINS.items()})

# Solana
# "url@N" = at most N connections to that endpoint (publicnode held 10 x 25 subscriptions in a live test on 13 Dec;
# mainnet-beta often refuses the handshake from shared cloud IPs)
SOL_WSS, WS_CONNS = [], {}
for _kv in _env('SOL_WSS', 'wss://solana-rpc.publicnode.com@20,wss://api.mainnet-beta.solana.com@4').split(','):
    _u, _, _n = _kv.strip().partition('@')
    if _u:
        SOL_WSS.append(_u)
        if _n:
            WS_CONNS[_u] = int(_n) if _n.isdigit() else SOL_WS_CONNS
SOL_WS_SUBS = int(_env('SOL_WS_SUBS', '25'))     # subscriptions per websocket connection
SOL_WS_CONNS = int(_env('SOL_WS_CONNS', '4'))    # connections per websocket endpoint
SOL_WS_SUB_RATE = float(_env('SOL_WS_SUB_RATE', '4'))   # subscribe requests / second per endpoint
SOL_HTTP = []                                     # (url, requests per second) - mainnet-beta allows ~40 / 10 s per method
for _kv in _env('SOL_HTTP_RPCS', 'https://api.mainnet-beta.solana.com@3.5,https://solana-rpc.publicnode.com@7').split(','):
    _u, _, _r = _kv.strip().partition('@')
    if _u:
        SOL_HTTP.append((_u, float(_r or 3)))
TOKEN_PROGS = ('TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA', 'TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb')

STOP = threading.Event()


def log(*a):
    print(time.strftime('%H:%M:%S'), *a, flush=True)


class Quiet:
    """Log a repeated error once per minute per key, count the rest (they are summarised every 10 minutes)."""
    def __init__(self):
        self.lock = threading.Lock()
        self.last = {}
        self.count = collections.Counter()

    def __call__(self, key, *a):
        with self.lock:
            self.count[key] += 1
            if time.time() - self.last.get(key, 0) < 60:
                return
            self.last[key] = time.time()
        log(*a)


QUIET = Quiet()


class LRU:
    def __init__(self, n):
        self.n, self.d, self.lock = n, collections.OrderedDict(), threading.Lock()

    def add(self, k):
        """True if k was new."""
        with self.lock:
            if k in self.d:
                return False
            self.d[k] = 1
            if len(self.d) > self.n:
                self.d.popitem(last=False)
            return True

    def __contains__(self, k):
        with self.lock:
            return k in self.d

    def discard(self, k):
        with self.lock:
            self.d.pop(k, None)


class Bucket:
    """Token bucket: `rate` calls per second with bursts of `burst`. take(reserve=n) leaves n tokens for others."""
    def __init__(self, rate, burst):
        self.rate, self.burst, self.tokens, self.t, self.lock = rate, burst, float(burst), time.time(), threading.Lock()

    def take(self, timeout=10.0, reserve=0.0):
        end = time.time() + timeout
        while True:
            with self.lock:
                now = time.time()
                self.tokens = min(self.burst, self.tokens + (now - self.t) * self.rate)
                self.t = now
                if self.tokens >= 1 + reserve:
                    self.tokens -= 1
                    return True
                wait = (1 + reserve - self.tokens) / self.rate
            if time.time() + min(wait, 0.05) > end or STOP.is_set():
                return False
            time.sleep(min(max(wait, 0.01), 0.25, max(0.0, end - time.time())))

    def pause(self, secs):
        with self.lock:
            self.tokens = min(self.tokens, -secs * self.rate)


# ---------------------------------------------------------------- JSON-RPC over keep-alive connections
class RateLimited(Exception):
    pass


class QuotaErr(RateLimited):
    """The endpoint's daily / plan allowance is spent (or it wants a key): rest it for a long time."""
    pass


QUOTA = ('usage limit', 'reached the usage', 'current plan', 'daily', 'upgrade', 'api key', 'apikey',
         'unauthorized', 'authenticate', 'unusual', 'request limit reached', 'credits')


class NoLogsErr(QuotaErr):
    """The endpoint does not serve log filters without a contract address at all (publicnode: "specify an address
    ... order a dedicated full node"): a permanent limit, so it rests for hours in the pool that asked."""
    pass


NO_LOGS = ('specify an address', 'dedicated full node')
NO_LOGS_REST = 6 * 3600


class LimitErr(Exception):
    pass


class RpcErr(Exception):
    pass


_tls = threading.local()
_UA_HDR = {'Content-Type': 'application/json', 'Accept': 'application/json', 'User-Agent': S.UA,
           'Connection': 'keep-alive'}


def post_json(url, body, timeout):
    """POST JSON on a per-thread keep-alive connection (a fresh TLS handshake per call costs ~100-200 ms)."""
    if os.environ.get('HTTPS_PROXY') or os.environ.get('https_proxy'):
        try:                                             # behind a proxy: plain urllib honours it
            return S.http(url, body, timeout=timeout)
        except urllib.error.HTTPError as e:
            if e.code == 429:
                raise RateLimited('429')
            raise RpcErr(f'HTTP {e.code}')
        except Exception as e:
            raise RpcErr(f'{type(e).__name__}')
    u = urllib.parse.urlsplit(url)
    key = (u.scheme, u.netloc)
    conns = getattr(_tls, 'c', None)
    if conns is None:
        conns = _tls.c = {}
    data = json.dumps(body).encode()
    path = (u.path or '/') + ('?' + u.query if u.query else '')
    for attempt in (0, 1):
        c = conns.get(key)
        fresh = c is None
        if fresh:
            cls = http.client.HTTPSConnection if u.scheme == 'https' else http.client.HTTPConnection
            c = conns[key] = cls(u.netloc, timeout=timeout)
        try:
            c.timeout = timeout
            if c.sock is not None:
                c.sock.settimeout(timeout)
            c.request('POST', path, data, _UA_HDR)
            r = c.getresponse()
            raw = r.read()
            if r.getheader('connection', '').lower() == 'close':
                c.close()
                conns.pop(key, None)
            if r.status == 429:
                raise RateLimited('HTTP 429')
            if r.status >= 400:
                raise RpcErr(f'HTTP {r.status}')
            return json.loads(raw.decode('utf-8'))
        except (RateLimited, RpcErr):
            raise
        except (http.client.RemoteDisconnected, http.client.CannotSendRequest, http.client.BadStatusLine,
                BrokenPipeError, ConnectionResetError, ConnectionAbortedError) as e:
            c.close()
            conns.pop(key, None)
            if fresh or attempt:                         # a reused connection the server closed: retry once
                raise RpcErr(type(e).__name__)
        except Exception as e:
            c.close()
            conns.pop(key, None)
            raise RpcErr(f'{type(e).__name__} {str(e)[:60]}')
    raise RpcErr('unreachable')


TRANSIENT = ('beyond', 'current head', 'future', 'after last', 'not found', 'unknown block', 'header not found',
             'not yet', 'missing trie', 'timeout', 'timed out', 'unavailable', 'internal')


def rpc_post(url, method, params, timeout=4.0):
    r = post_json(url, {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}, timeout)
    if not isinstance(r, dict):
        raise RpcErr('bad response')
    if r.get('error'):
        msg = str(r['error'])[:300]
        m = msg.lower()
        if method == 'eth_getLogs' and any(s in m for s in NO_LOGS):
            raise NoLogsErr(msg)
        if any(s in m for s in QUOTA) or 'quota' in m:
            raise QuotaErr(msg)
        if any(s in m for s in ('rate', 'traffic', 'capacity', 'too many requests', '429', 'throttl')) or \
                ('limit exceeded' in m and not any(s in m for s in ('range', 'block', 'result', 'topic', 'address'))):
            raise RateLimited(msg)
        if any(s in m for s in TRANSIENT):
            raise RpcErr(msg)
        if any(s in m for s in ('range', 'limit', 'too many', 'exceed', 'large', 'results', 'topics', 'allowed',
                                'max ')):
            raise LimitErr(msg)
        raise RpcErr(msg)
    return r.get('result')


class Pool:
    """A set of public endpoints for one chain: round-robin, per-endpoint rate bucket, cool-down on 429."""
    def __init__(self, name, urls, rate=None):
        self.name = name
        self.lock = threading.Lock()
        self.eps = []
        self.i = 0
        self.errs = collections.Counter()
        for u in urls:
            self.add(u, rate)

    def add(self, url, rate=None):
        with self.lock:
            if any(e['url'] == url for e in self.eps):
                return
            self.eps.append(dict(url=url, until=0.0, pen=0, ok=0, bad=0, tcap=None, rcap=None,
                                 bucket=Bucket(rate, max(2.0, rate * 2)) if rate else None))

    def urls(self):
        return [e['url'] for e in self.eps]

    def pick(self, tried, prefer=None):
        with self.lock:
            n = len(self.eps)
            now = time.time()
            start = self.i if prefer is None else prefer % n
            for k in range(n):
                e = self.eps[(start + k) % n]
                if e['url'] not in tried and e['until'] <= now:
                    if prefer is None:
                        self.i = (start + k + 1) % n
                    return e
            left = [e for e in self.eps if e['url'] not in tried] or self.eps
            return min(left, key=lambda e: e['until'])

    def call(self, method, params, timeout=4.0, tries=None, deadline=None, low=False, fatal=(), prefer=None):
        """prefer: index of the endpoint to try first (the head follower spreads each block range over different
        endpoints from tick to tick, so the overlapping re-scan is answered by another backend)."""
        tries = tries or len(self.eps) + 1
        tried, last = set(), None
        for k in range(tries):
            if STOP.is_set() or (deadline and time.time() > deadline):
                break
            e = self.pick(tried, prefer if k == 0 else None)
            tried.add(e['url'])
            if len(tried) >= len(self.eps):
                tried = set()
            wait = e['until'] - time.time()
            if wait > 0:
                if deadline and time.time() + wait > deadline:
                    break
                time.sleep(min(wait, 5))
            if e['bucket'] and not e['bucket'].take(timeout=max(0.2, (deadline or time.time() + 8) - time.time()),
                                                    reserve=1.0 if low else 0.0):
                last = RateLimited('local rate budget')
                continue
            try:
                return self.call_on(e, method, params, timeout, deadline)
            except RateLimited as ex:
                last = ex
            except LimitErr:
                raise
            except RpcErr as ex:
                last = ex
                if any(f in str(ex) for f in fatal):
                    raise
        raise last or RpcErr(f'{self.name} {method}: no endpoint')

    def call_on(self, e, method, params, timeout=4.0, deadline=None):
        """One request to one endpoint, with its bookkeeping: back-off on rate limits, a long rest when its
        daily / plan allowance is spent, a short rest on other errors."""
        to = timeout if not deadline else max(0.5, min(timeout, deadline - time.time()))
        try:
            res = rpc_post(e['url'], method, params, to)
            e['pen'] = 0
            e['ok'] += 1
            return res
        except NoLogsErr:
            e['bad'] += 1
            e['until'] = time.time() + NO_LOGS_REST           # this pool only: other pools keep the endpoint
            self.errs['nologs'] += 1
            QUIET(f'nologs{e["url"]}', f'{self.name}: {urllib.parse.urlsplit(e["url"]).netloc} serves no wallet-only '
                                       f'log filters, not used for logs for {NO_LOGS_REST / 3600:.0f} h')
            raise
        except QuotaErr:
            e['bad'] += 1
            e['until'] = time.time() + QUOTA_REST
            self.errs['quota'] += 1
            QUIET(f'quota{e["url"]}', f'{self.name}: {urllib.parse.urlsplit(e["url"]).netloc} allowance spent, '
                                      f'resting it {QUOTA_REST / 60:.0f} min')
            raise
        except RateLimited:
            e['pen'] += 1
            e['bad'] += 1
            e['until'] = time.time() + min(60, 1.5 * 2 ** (e['pen'] - 1))
            if e['bucket']:
                e['bucket'].pause(1.0)
            self.errs['rate'] += 1
            raise
        except LimitErr:
            self.errs['limit'] += 1
            raise
        except RpcErr:
            e['bad'] += 1
            self.errs['err'] += 1
            e['until'] = time.time() + 0.5
            raise


# ---------------------------------------------------------------- GeckoTerminal: same 30 calls/min, but bursts
GT_BUCKET = Bucket(rate=1 / 2.05, burst=3)


def gt_get(path, max_wait=None):
    """Replacement for scan.GT.get: a token bucket instead of a fixed 2.2 s gap (so token info and safety can go
    out together), short timeouts, and no long sleeps on 429 (the caller has a 3 s budget)."""
    for k in range(2):
        if not GT_BUCKET.take(timeout=6):
            return None
        S.GT.calls += 1
        try:
            return S.http(S.GT.base + path, timeout=6)
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code == 429:
                GT_BUCKET.pause(6)
                QUIET('gt429', 'geckoterminal 429: pausing GT calls')
                continue
            return None
        except Exception as e:
            QUIET('gterr', 'geckoterminal', type(e).__name__)
            time.sleep(0.5)
    return None


S.GT.get = staticmethod(gt_get)


# ---------------------------------------------------------------- latency
def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, max(0, int(round(p * (len(v) - 1)))))] if v else None


class Stats:
    """block / slot time -> seen by us -> alert sent. Summary every STATS_EVERY seconds, per chain."""
    def __init__(self):
        self.lock = threading.Lock()
        self.det = collections.defaultdict(list)     # chain -> [(seen - block, src)]
        self.al = collections.defaultdict(list)      # chain -> [(seen - block, sent - block, sent - seen)]
        self.all_det = collections.defaultdict(list)
        self.all_al = collections.defaultdict(list)

    def detect(self, chain, block_ts, seen, src):
        if not block_ts or not seen:
            return
        with self.lock:
            x = (seen - block_ts, src or '?')
            self.det[chain].append(x)
            self.all_det[chain].append(x)

    def alert(self, chain, block_ts, seen, sent):
        with self.lock:
            x = (seen - block_ts, sent - block_ts, sent - seen)
            self.al[chain].append(x)
            self.all_al[chain].append(x)

    @staticmethod
    def _fmt(v):
        if not v:
            return '-'
        return f'median {pct(v, 0.5):.1f}s p90 {pct(v, 0.9):.1f}s'

    def summary(self, final=False):
        with self.lock:
            det, al = (self.all_det, self.all_al) if final else (self.det, self.al)
            lines = []
            for c in sorted(set(det) | set(al)):
                d = det.get(c, [])
                srcs = collections.Counter(s for _, s in d)
                a = al.get(c, [])
                lines.append(f'  {c:9s} buys seen {len(d):3d} ({", ".join(f"{k} {n}" for k, n in srcs.items()) or "-"}):'
                             f' block->seen {self._fmt([x for x, _ in d])} | alerts {len(a)}:'
                             f' block->seen {self._fmt([x[0] for x in a])}, block->sent {self._fmt([x[1] for x in a])},'
                             f' seen->sent {self._fmt([x[2] for x in a])}')
            if not final:
                self.det, self.al = collections.defaultdict(list), collections.defaultdict(list)
        log(('LATENCY whole run' if final else f'LATENCY last {STATS_EVERY / 60:g} min') +
            (':\n' + '\n'.join(lines) if lines else ': no team buys seen'))


STATS = Stats()


# ---------------------------------------------------------------- targets + wallet activity
def load_targets():
    """Proven, unflagged team wallets per chain, plus each team's live Follow score from the dashboard data."""
    groups, watch = S.load_seed()
    S.load_flags(groups, watch)
    try:                                                # teams the slow loop found by itself
        groups = S.add_auto_teams(groups, watch, S.load(os.path.join(S.DATA, 'mine.json'), {}))
    except Exception:
        pass
    good = {g['id'] for g in groups if g.get('kind') not in ('kol', 'ring') and not g.get('flag')
            and (g['grade'] in ('Elite', 'Strong', 'Tested') or g.get('legit'))}
    gmap = {g['id']: g for g in groups}
    try:                                                # Dec 24: winning-crew / money-maker badges for the push
        stars = S.load_stars()
        for g in groups:
            g['star'], g['star_why'] = S.star_of(g, stars)   # money badge re-checked below with the live record
    except Exception as e:
        log('stars', type(e).__name__)
    try:                                                # flags.txt 'team' lines also stop auto-found teams
        with open(os.path.join(S.DATA, 'flags.txt'), encoding='utf-8') as f:
            for line in f:
                q = line.split('|')
                if q[0] == 'team' and len(q) >= 3:
                    good.discard(q[1].strip())
    except Exception:
        pass
    try:
        live = {g['id']: g for g in S.load(os.path.join(S.OUT, 'groups.json'), {}).get('rows', [])}
    except Exception:
        live = {}
    for gid, g in gmap.items():
        if gid in live:
            g['follow'] = live[gid].get('follow')
            g['copy'] = live[gid].get('copy')
            g['peak'] = live[gid].get('peak')
            if live[gid].get('flag'):                   # flagged live (dumps tokens it never bought)
                good.discard(gid)
    for gid, g in gmap.items():                         # Dec 24: no 💰 badge when its live buys rarely double
        if g.get('star') == 'money' and S.live_poor(live.get(gid)):
            g['star'], g['star_why'] = None, None
    try:                                                # Dec 24 audit: auto-found crews push only with a copy
        good &= S.alert_teams(groups, good, live)       # record that is not losing (one farm made the worst alerts)
    except Exception as e:
        log('alert teams', type(e).__name__)
    tgt = {}
    for chain, ws in watch.items():
        m = {w: [x for x in gids if x in good] for w, gids in ws.items()}
        tgt[chain] = {w: v for w, v in m.items() if v}
    for mc in S.NEW_CHAINS:                             # 28 Dec: proven EVM team wallets also watched on Ink / X Layer
        mt = tgt.setdefault(mc, {})
        for c0, ws in list(tgt.items()):
            if c0 == 'Solana' or c0 in S.NEW_CHAINS:
                continue
            for w, gids in ws.items():
                cur = mt.setdefault(w.lower(), [])
                cur.extend(g for g in gids if g not in cur)
    for gid in good:
        if gid in gmap:
            gmap[gid]['_good'] = True
    # Dec 30 (user: "we don't want to miss coins because only 1 person bought"): watch-only wallets are watched too.
    # Their buys push only for a FRESH launch or a SECOND RUN, quieter, capped at WATCH_PER_HOUR an hour.
    flagged = {g['id'] for g in groups if g.get('flag')}
    sol_room = max(0, sum(WS_CONNS.get(u, SOL_WS_CONNS) for u in SOL_WSS) * SOL_WS_SUBS - 60 - len(tgt.get('Solana') or {}))
    for chain, ws in watch.items():
        t = tgt.setdefault(chain, {})
        cand = []
        for w, gids in ws.items():
            wk = w if chain == 'Solana' else w.lower()
            if t.get(wk):
                continue
            wo = [x for x in gids if x in gmap and x not in flagged and (gmap[x].get('kind') not in ('kol', 'ring'))]
            if wo:
                cand.append((-max((gmap[x].get('profit') or 0) for x in wo), wk, wo))
        # Solana websocket subscriptions are limited: proven teams keep theirs and watch-only fill what is left; on EVM
        # chains at most 300 watch-only wallets (more topics = more getLogs calls), most profitable first
        cand = sorted(cand)[:sol_room if chain == 'Solana' else 300]
        for _, wk, wo in cand:
            t[wk] = wo
    return gmap, tgt


def wkey(chain, w):
    return w if chain == 'Solana' else w.lower()


class Targets:
    """Who we watch (reloaded from the repo every 30 min), the warm caches, and per-wallet last activity."""
    def __init__(self):
        self.lock = threading.Lock()
        self.gmap, self.tgt = {}, {}
        self.lists = {}
        self.last_seen = {}
        self.tokens = {}           # scan.token_info cache
        self.safe = {}             # holder / honeypot checks, cached 6 h like the slow loop
        self.highs = {}            # coin -> real high since our first buy (state cpk), for SECOND RUN pushes
        self.bots = set()
        self.loaded = 0.0

    def reload(self, pull=GIT_PULL):
        if pull:
            try:
                subprocess.run(['git', 'pull', '-q', '--ff-only'], timeout=60, capture_output=True,
                               cwd=S.ROOT)
            except Exception:
                pass
        gmap, tgt = load_targets()
        st = S.load(os.path.join(S.DATA, 'state.json'), {})
        moves = S.load(os.path.join(S.OUT, 'moves.json'), {}).get('rows', [])
        for k, v in (st.get('tokens') or {}).items():          # warm caches from the slow loop
            if k not in self.tokens:
                self.tokens[k] = v
            sym = (v.get('sym') or '').upper()
            if k.split('|')[0] in BASE_TOKENS and (sym in S.BASE_SYMBOLS or 'USD' in sym):
                BASE_TOKENS[k.split('|')[0]].add(k.split('|', 1)[1])
        for k, v in (st.get('safe') or {}).items():
            if k not in self.safe or (self.safe[k].get('at') or 0) < (v.get('at') or 0):
                self.safe[k] = v
        self.bots = set((st.get('botw') or {}).keys())          # Dec 31: bot wallets found by the slow scan
        self.highs = {k: max([m for _, m in (v.get('stair') or [])] or [0])       # real highs (candles), for SECOND RUN
                      for k, v in (st.get('cpk') or {}).items()}
        try:                                                   # dump-ring / insider-dump flags per token
            S.risk_tokens(moves, gmap, self.tokens)
        except Exception as e:
            log('risk flags', type(e).__name__)
        try:                                                   # names seen lately, for the copycat check
            S.sym_book(self.tokens.copy(), S.load(os.path.join(S.OUT, 'discovery.json'), {}).get('rows', []))
        except Exception as e:
            log('copycat book', type(e).__name__)
        ls = st.get('last_seen')
        if not isinstance(ls, dict) or not ls:
            kmoves = S.load(os.path.join(S.OUT, 'kol_moves.json'), {}).get('rows', [])
            mine = S.load(os.path.join(S.DATA, 'mine.json'), {})
            try:
                ls = S.last_seen_boot(moves, kmoves, mine)
            except Exception:
                ls = {}
                for m in moves + kmoves:
                    ls[m['wallet']] = max(ls.get(m['wallet'], 0), m['ts'])
        with self.lock:
            self.gmap, self.tgt = gmap, tgt
            self.lists = {c: sorted(v) for c, v in tgt.items()}
            for w, t in ls.items():
                if t > self.last_seen.get(w, 0):
                    self.last_seen[w] = t
        self.loaded = time.time()
        log('targets:', {c: len(v) for c, v in tgt.items()}, '| wallets with known last activity:',
            len(self.last_seen))

    def is_good(self, chain, w):
        """A proven-team wallet (not only a watch-only one)."""
        return any((self.gmap.get(g) or {}).get('_good') for g in (self.tgt.get(chain) or {}).get(w) or ())

    def wallets(self, chain):
        return self.lists.get(chain, [])

    def gids(self, chain, w):
        return self.tgt.get(chain, {}).get(wkey(chain, w))

    def touch(self, chain, w, ts):
        """Record activity; return the previous last-seen time (None if we never knew this wallet)."""
        w = wkey(chain, w)
        with self.lock:
            prev = self.last_seen.get(w)
            if ts and ts > (prev or 0):
                self.last_seen[w] = ts
            return prev


# ---------------------------------------------------------------- EVM: follow the chain head
def _topic_wallet(t):
    return '0x' + t[-40:].lower()


class EvmFollower(threading.Thread):
    def __init__(self, chain, targets, pipe):
        super().__init__(daemon=True, name=f'evm-{chain}')
        self.chain, self.targets, self.pipe = chain, targets, pipe
        self.cfg = cfg = S.EVM[chain]
        urls = list(cfg.get('wide') or cfg['rpcs'])
        self.pool = Pool(chain + ' logs', urls)
        self.txpool = Pool(chain + ' tx', list(dict.fromkeys(urls + list(cfg['rpcs']))))
        self.def_topics = TOPIC_TRY                       # tried first; each endpoint's own cap is learned
        self.def_range = cfg.get('wide_range', 50) if cfg.get('wide') else min(cfg['max_range'], 2000)
        self.reset_caps()
        self.base_iv = EVM_POLL.get(chain, 1.0)
        self.iv = self.base_iv
        self.cur = None
        self.head = None
        self.seen_logs = LRU(100_000)
        self.btime = collections.OrderedDict()
        self.ex = ThreadPoolExecutor(max_workers=8, thread_name_prefix=f'logs-{chain}')
        self.probed = False
        self.ticks = self.calls = self.skipped = 0
        self.nscan = 0

    def reset_caps(self):
        self.topic_cap, self.range_cap = self.def_topics, self.def_range
        for e in self.pool.eps:                           # relearn every reload: one bad minute must not last 5 h
            e['tcap'] = e['rcap'] = None

    def ep_caps(self, e):
        return e['tcap'] or self.def_topics, e['rcap'] or self.def_range

    def plan_caps(self):
        """Chunk each tick for the most capable endpoint that is not resting; smaller ones split the work."""
        now = time.time()
        ok = [e for e in self.pool.eps if e['until'] <= now + 60] or self.pool.eps   # ignore short 429 back-offs
        self.topic_cap = max(self.ep_caps(e)[0] for e in ok)
        self.range_cap = max(self.ep_caps(e)[1] for e in ok)

    # ---- endpoint discovery
    def probe(self):
        tops = [S.topic(w) for w in self.targets.wallets(self.chain)][:10]   # small: caps are learned later
        try:
            best = int(self.pool.call('eth_blockNumber', [], timeout=4), 16)
        except Exception:
            return
        for url in EXTRA_EVM.get(self.chain, []):
            if url in self.pool.urls() or STOP.is_set():
                continue
            try:
                h = int(rpc_post(url, 'eth_blockNumber', [], 5), 16)
                if h < best - max(3, int(10 / self.cfg['block_s'])):
                    raise RpcErr(f'{best - h} blocks behind')
                b = h - 3
                one = rpc_post(url, 'eth_getLogs', [{'fromBlock': hex(b), 'toBlock': hex(b), 'topics': [S.TRANSFER]}], 10)
                if not isinstance(one, list) or not one:
                    raise RpcErr('no Transfer logs for a whole block (filters without a contract not served)')
                small = None
                for rc in dict.fromkeys((self.range_cap, 5)):   # some (1rpc on Ethereum) take only ~5 blocks
                    lo = max(0, h - 5 - rc + 1)
                    try:
                        got = rpc_post(url, 'eth_getLogs', [{'fromBlock': hex(lo), 'toBlock': hex(h - 5),
                                                             'topics': [S.TRANSFER, None,
                                                                        tops or [S.topic('0x' + '0' * 40)]]}], 10)
                    except LimitErr:
                        if rc == 5:
                            raise
                        continue
                    small = rc if rc != self.range_cap else None
                    break
                if not isinstance(got, list):
                    raise RpcErr('bad wallet-filter answer')
                self.pool.add(url)
                self.txpool.add(url)
                if small:
                    for e in self.pool.eps:
                        if e['url'] == url:
                            e['rcap'] = small
                log(f'{self.chain}: extra endpoint {url} passed the probe; now {len(self.pool.eps)} log endpoints')
            except Exception as e:
                log(f'{self.chain}: endpoint {url} not used ({type(e).__name__}: {str(e)[:70]})')

    # ---- main loop
    def run(self):
        while not STOP.is_set():
            t0 = time.time()
            try:
                self.tick()
            except Exception as e:
                QUIET(f'{self.chain}tick', f'{self.chain}: {type(e).__name__} {str(e)[:100]}')
                self.iv = min(8.0, self.iv * 1.5)
            STOP.wait(max(0.05, self.iv - (time.time() - t0)))

    def tick(self):
        ws = self.targets.wallets(self.chain)
        if not ws:
            self.cur = None
            return
        if not self.probed and PROBE_EXTRA:
            self.probed = True
            threading.Thread(target=self.probe, daemon=True).start()
        head = int(self.pool.call('eth_blockNumber', [], timeout=3, tries=3), 16)
        self.head = max(self.head or 0, head)
        if self.cur is None:
            self.cur = head                               # first look: start from now
            log(f'{self.chain}: following from block {head}, {len(ws)} wallets, '
                f'{len(self.pool.eps)} log endpoints, every {self.iv:.1f}s')
            return
        if head <= self.cur:
            return
        bs = self.cfg['block_s']
        if (head - self.cur) * bs > MAX_BEHIND:
            log(f'{self.chain}: {head - self.cur} blocks behind, jumping to the head')
            self.skipped += head - self.cur
            self.cur = head - 1
        self.ticks += 1
        self.nscan += 1
        self.plan_caps()
        ov = max(1, min(int(OVERLAP_S / bs) + 1, self.range_cap // 2))
        lo, hi = max(1, self.cur + 1 - ov), head
        wins = []
        b = lo
        while b <= hi and len(wins) < MAX_WINDOWS:
            wins.append((b, min(hi, b + self.range_cap - 1)))
            b = wins[-1][1] + 1
        tops = [S.topic(w) for w in ws]
        tc = self.topic_cap
        jobs = [(wi, chunk) for wi in range(len(wins)) for chunk in
                [tops[i:i + tc] for i in range(0, len(tops), tc)]]
        deadline = time.time() + 8
        futs = {self.ex.submit(self.getlogs, wins[wi][0], wins[wi][1], chunk, deadline, self.nscan + j): wi
                for j, (wi, chunk) in enumerate(jobs)}
        fwait(futs, timeout=10)
        logs, bad, rate = [], set(), False
        for f, wi in futs.items():
            try:
                logs += f.result(timeout=0) or []
            except RateLimited:
                bad.add(wi)
                rate = True
            except Exception:
                bad.add(wi)
        seen_at = time.time()
        done_to = wins[min(bad)][0] - 1 if bad else wins[-1][1]
        self.cur = max(self.cur, done_to)
        if rate:
            self.iv = min(8.0, self.iv * 1.5)             # endpoints are pushing back: ask less often
        elif not bad:
            self.iv = max(self.base_iv, self.iv * 0.75)
        if logs:
            self.emit(logs, set(w.lower() for w in ws), seen_at)

    def getlogs(self, b, e, chunk, deadline, prefer=None):
        """One block window x one wallet chunk. Endpoints that take the whole piece in one call go first; one with
        smaller limits splits it itself. A limit an endpoint names is remembered for that endpoint only, so one
        strict endpoint can never shrink the calls sent to the others."""
        pool = self.pool
        n = len(pool.eps)
        tried, last = set(), None
        for k in range(2 * n + 1):
            if STOP.is_set() or time.time() > deadline:
                break
            now = time.time()
            ready = [x for x in pool.eps if x['url'] not in tried and x['until'] <= now]
            if not ready:
                ready = sorted((x for x in pool.eps if x['url'] not in tried), key=lambda x: x['until'])[:1]
                if not ready:
                    tried = set()
                    continue
                wait = ready[0]['until'] - now
                if now + wait > deadline:
                    break
                time.sleep(min(wait, 3))

            def pieces(x):
                tc, rc = self.ep_caps(x)
                return -(-len(chunk) // tc) * -(-(e - b + 1) // rc)
            fit = [x for x in ready if pieces(x) <= MAX_SUBCALLS] or ready
            start = (prefer or 0) + k
            ep = sorted(fit, key=pieces)[0] if k else fit[start % len(fit)]
            tried.add(ep['url'])
            tc, rc = self.ep_caps(ep)
            out = []
            try:
                for bb in range(b, e + 1, rc):
                    ee = min(e, bb + rc - 1)
                    for i in range(0, len(chunk), tc):
                        if time.time() > deadline:
                            raise RpcErr('deadline passed mid-piece')
                        q = [{'fromBlock': hex(bb), 'toBlock': hex(ee), 'topics': [S.TRANSFER, None, chunk[i:i + tc]]}]
                        self.calls += 1
                        if ep['bucket'] and not ep['bucket'].take(timeout=max(0.2, deadline - time.time())):
                            raise RateLimited('local rate budget')
                        out += pool.call_on(ep, 'eth_getLogs', q, timeout=5, deadline=deadline) or []
                return out
            except LimitErr as ex:
                m = str(ex).lower()
                said = [int(x) for x in re.findall(r'(?:max(?:imum)?|limit(?: is)?|up to|only)\D{0,12}(\d+)', m)]
                if 'topic' in m or 'address' in m or 'or-filter' in m or 'search position' in m:
                    cap = min([x for x in said if 0 < x < tc] or [max(1, tc // 2)])
                    ep['tcap'] = max(1, cap)
                else:
                    cap = min([x for x in said if 1 < x < rc] or [max(2, rc // 2)])
                    ep['rcap'] = max(2, cap)
                QUIET(f'{self.chain}limit{ep["url"]}', f'{self.chain}: {urllib.parse.urlsplit(ep["url"]).netloc} '
                      f'limit "{str(ex)[:70]}" -> {ep["tcap"] or tc} wallets x {ep["rcap"] or rc} blocks there')
                tried.discard(ep['url'])                      # it may still take the piece in smaller calls
                last = ex
            except (RateLimited, RpcErr) as ex:
                last = ex
        raise last or RpcErr(f'{self.chain} getLogs: no endpoint')

    def block_time(self, bn):
        t = self.btime.get(bn)
        if t:
            return t
        try:
            t = int(self.txpool.call('eth_getBlockByNumber', [hex(bn), False], timeout=3, tries=3)['timestamp'], 16)
        except Exception:
            return int(time.time() - max(0, (self.head or bn) - bn) * self.cfg['block_s'])
        self.btime[bn] = t
        while len(self.btime) > 5000:
            self.btime.popitem(last=False)
        return t

    def emit(self, logs, wset, seen_at):
        agg = {}
        for l in logs:
            t = l.get('topics') or []
            if len(t) != 3 or (t[0] or '').lower() != S.TRANSFER or l.get('removed'):
                continue                                  # ERC-721 (4 topics), malformed, or reorged out
            if not self.seen_logs.add((l.get('transactionHash'), l.get('logIndex'), l.get('blockHash'))):
                continue                                  # already handled (the windows overlap on purpose)
            frm, to = _topic_wallet(t[1]), _topic_wallet(t[2])
            if to not in wset:
                continue
            side = 'internal' if frm in wset else 'buy'
            try:
                raw = int(l.get('data') or '0x0', 16)
            except Exception:
                raw = 0
            tok = l['address'].lower()
            k = (l['transactionHash'], to, tok, side)     # split routes / tax tokens: add the legs together
            if k in agg:
                agg[k]['raw'] = str(int(agg[k]['raw']) + raw)
            else:
                agg[k] = dict(chain=self.chain, wallet=to, side=side, ca=tok, raw=str(raw), tx=l['transactionHash'],
                              cp=frm, block=int(l['blockNumber'], 16), seen=seen_at, src='evm')
        if not agg:
            return
        for m in agg.values():
            m['ts'] = self.block_time(m['block'])
        self.pipe.submit(list(agg.values()))

    def status(self):
        behind = f"{int((self.head - self.cur) * self.cfg['block_s'])}s" if self.head and self.cur else '?'
        eps = ', '.join(f"{urllib.parse.urlsplit(e['url']).netloc} {e['ok']}/{e['bad']}"
                        f"{' (resting)' if e['until'] > time.time() + 60 else ''}"
                        f"{' caps %sx%s' % (e['tcap'] or '-', e['rcap'] or '-') if (e['tcap'] or e['rcap']) else ''}"
                        for e in self.pool.eps)
        s = (f'{self.chain}: {len(self.targets.wallets(self.chain))} wallets, behind {behind}, every {self.iv:.1f}s, '
             f'{self.ticks} ticks, {self.calls} getLogs, up to {self.topic_cap} wallets x {self.range_cap} blocks per call, '
             f'errors {dict(self.pool.errs)}, endpoints ok/bad: {eps}')
        self.ticks = self.calls = 0
        self.pool.errs.clear()
        return s


# ---------------------------------------------------------------- Solana
def maybe_token_tx(logs):
    """Cheap pre-filter on a logsNotification: a swap always runs a token program. Truncated logs pass."""
    if not logs:
        return True
    txt = '\n'.join(logs)
    return 'truncated' in txt.lower() or any(p in txt for p in TOKEN_PROGS)


class SolFetcher:
    """getTransaction for every new signature of a watched wallet (from websockets or polling), then parse."""
    def __init__(self, targets, pipe, http_pool, workers=6):
        self.targets, self.pipe, self.http = targets, pipe, http_pool
        self.q = queue.PriorityQueue()
        self.seen = LRU(100_000)
        self.seq = 0
        self.lock = threading.Lock()
        self.recent = collections.defaultdict(collections.deque)     # wallet -> enqueue times (busy-wallet guard)
        self.n = collections.Counter()
        self.threads = [threading.Thread(target=self.worker, daemon=True, name=f'soltx{i}') for i in range(workers)]

    def start(self):
        for t in self.threads:
            t.start()

    def mark(self, sig):
        self.seen.add(sig)

    def add(self, wallet, sig, seen_at, src, prio=0, block_time=None):
        if not self.seen.add(sig):
            return False
        with self.lock:
            dq = self.recent[wallet]
            now = time.time()
            while dq and now - dq[0] > 60:
                dq.popleft()
            dq.append(now)
            if len(dq) > 20:
                prio = max(prio, 2)                       # a bot-busy wallet must not starve the others
            self.seq += 1
            self.q.put((prio, self.seq, dict(wallet=wallet, sig=sig, seen=seen_at, src=src, bt=block_time)))
        self.n[src] += 1
        return True

    def worker(self):
        while not STOP.is_set():
            try:
                _, _, job = self.q.get(timeout=0.5)
            except queue.Empty:
                continue
            try:
                if time.time() - job['seen'] > MAX_LATE:
                    self.n['dropped_late'] += 1
                    continue
                self.fetch(job)
            except Exception as e:
                QUIET('soltx', 'solana tx', type(e).__name__, str(e)[:100])

    def fetch(self, job):
        tx = None
        for d in (0, 0.4, 0.7, 1.0, 1.5, 2.5, 4.0):     # a fresh 'confirmed' tx can take a moment to be served
            if d:
                time.sleep(d)
            try:
                tx = self.http.call('getTransaction', [job['sig'], {'encoding': 'jsonParsed', 'commitment': 'confirmed',
                                                                    'maxSupportedTransactionVersion': 0}],
                                    timeout=4, tries=2, fatal=('-32015',))
            except RpcErr as e:
                if '-32015' in str(e):
                    return                                # a transaction format we cannot read
                tx = None
            except RateLimited:
                tx = None
            if tx and tx.get('meta'):
                break
        else:
            self.n['tx_missing'] += 1
            self.seen.discard(job['sig'])                 # let the next poll / sweep pick it up again
            QUIET('solmiss', f"solana: transaction {job['sig'][:12]}.. not served after retries")
            return
        self.n['tx'] += 1
        if tx['meta'].get('err'):
            return
        self.parse(job, tx)

    def parse(self, job, tx):
        wset = set(self.targets.wallets('Solana'))
        wset.add(job['wallet'])
        try:
            keys = {k['pubkey'] if isinstance(k, dict) else k for k in tx['transaction']['message']['accountKeys']}
        except Exception:
            keys = set()
        owners = {b.get('owner') for b in (tx['meta'].get('postTokenBalances') or []) +
                  (tx['meta'].get('preTokenBalances') or [])}
        who = ((keys | owners) & wset) or {job['wallet']}
        out = []
        s = {'signature': job['sig'], 'blockTime': tx.get('blockTime') or job.get('bt')}
        for w in sorted(who):
            S._sol_parse(w, s, tx, wset, out)
        for m in out:
            m.update(seen=job['seen'], src=job['src'], slot=tx.get('slot'))
        if out:
            self.pipe.submit(out)


class SolPoller(threading.Thread):
    """Fallback + safety net: polls wallets without a live subscription every CYCLE seconds, every wallet every
    SWEEP seconds, and on demand right after a websocket (re)connects (catch-up)."""
    def __init__(self, targets, fetcher, http_pool, ws=None):
        super().__init__(daemon=True, name='solpoll')
        self.targets, self.fetcher, self.http, self.ws = targets, fetcher, http_pool, ws
        self.urgent = queue.Queue()
        self.ex = ThreadPoolExecutor(max_workers=4, thread_name_prefix='solpoll')
        self.last_fb = START                             # first fallback poll after CYCLE s (only new sigs count)
        self.last_sweep = time.time()                    # websockets cover the first minutes; first sweep later
        self.n = collections.Counter()
        self.inflight = []                               # the last poll / sweep batch (never stack a second one)

    def catchup(self, wallets):
        for w in wallets:
            self.urgent.put(w)

    def run(self):
        while not STOP.is_set():
            try:
                self.step()
            except Exception as e:
                QUIET('solpoll', 'solana poll', type(e).__name__, str(e)[:100])
            STOP.wait(0.5)

    def step(self):
        now = time.time()
        due = []
        while True:
            try:
                due.append((self.urgent.get_nowait(), 'catchup'))
            except queue.Empty:
                break
        allw = self.targets.wallets('Solana')
        self.inflight = [f for f in self.inflight if not f.done()]
        if self.inflight:                                # endpoints are slow: finish the last batch first
            allw = []
        if not self.ws:
            fb = list(allw)
        else:
            live = self.ws.live_wallets()
            fb = [w for w in allw if w not in live]
        if fb and now - self.last_fb >= CYCLE:
            self.last_fb = now
            self.k = getattr(self, 'k', 0) + 1           # Dec 30: watch-only wallets every 3rd cycle, so proven teams
            due += [(w, 'poll') for w in fb if self.k % 3 == 0 or self.targets.is_good('Solana', w)]   # stay fast
        if self.ws and now - self.last_sweep >= SWEEP:
            self.last_sweep = now
            due += [(w, 'sweep') for w in allw]
        if not due:
            return
        seen, jobs = set(), []
        for w, src in due:
            if w not in seen:
                seen.add(w)
                jobs.append((w, src))
        futs = [self.ex.submit(self.poll, w, src) for w, src in jobs]
        self.inflight += futs
        fwait(futs, timeout=max(30, CYCLE * 3))

    def poll(self, w, src):
        try:
            sigs = self.http.call('getSignaturesForAddress', [w, {'limit': 10, 'commitment': 'confirmed'}],
                                  timeout=4, tries=3, low=src != 'catchup') or []
        except Exception:
            self.n['fail'] += 1
            return
        self.n[src] += 1
        now = time.time()
        floor = max(START, now - MAX_LATE)               # never alert on history from before this run
        for s in sigs:
            sig = s.get('signature')
            if not sig:
                continue
            if s.get('err'):
                self.fetcher.mark(sig)
                continue
            bt = s.get('blockTime') or now
            if bt < floor:
                continue
            self.fetcher.add(w, sig, now, src, prio=1, block_time=bt)


class SolConn(threading.Thread):
    """One websocket connection carrying up to SOL_WS_SUBS logsSubscribe subscriptions."""
    def __init__(self, mgr, url, idx):
        super().__init__(daemon=True, name=f'solws{idx}')
        self.mgr, self.url, self.idx = mgr, url, idx
        self.want = set()
        self.sub = {}          # wallet -> subscription id
        self.byid = {}         # subscription id -> wallet
        self.pending = {}      # request id -> (wallet, kind, sent at)
        self.failed = set()
        self.rid = 0
        self.up = False
        self.msgs = 0
        self.reconnects = 0

    def run(self):
        backoff = 1.0
        down_since = START
        while not STOP.is_set():
            t_open = None
            try:
                with ws_connect(self.url, open_timeout=10, close_timeout=2, max_size=2 ** 23,
                                user_agent_header=S.UA) as ws:
                    t_open = time.time()
                    self.session(ws, down_since)
                backoff = 1.0
            except Exception as e:
                if t_open and time.time() - t_open > 120:
                    backoff = 1.0                          # it was up for a while: reconnect quickly
                QUIET(f'ws{self.idx}', f'solana ws {self.host()} #{self.idx}: {type(e).__name__} {str(e)[:80]}')
            finally:
                if self.up:
                    self.reconnects += 1
                self.up = False
                with self.mgr.lock:
                    for w in self.sub:
                        if self.mgr.live.get(w) is self:
                            self.mgr.live.pop(w)
                self.sub.clear()
                self.byid.clear()
                down_since = time.time()
            if STOP.wait(backoff):
                break
            backoff = min(30.0, backoff * 2)

    def host(self):
        return urllib.parse.urlsplit(self.url).netloc

    def session(self, ws, down_since):
        self.up = True
        self.pending.clear()
        self.failed.clear()
        catch = True
        last_ping, ping_ev, ping_at = time.time(), None, 0.0
        last_rx, retry_at = time.time(), time.time() + 60
        while not STOP.is_set():
            if self.failed and time.time() > retry_at:     # refused subscriptions: ask again every minute
                self.failed.clear()
                retry_at = time.time() + 60
            self.sync(ws)
            want = self.want
            if catch and not any(p[1] == 'sub' for p in self.pending.values()) and \
                    all(w in self.sub or w in self.failed for w in want):
                catch = False                             # every wallet subscribed: look at what we may have missed
                self.mgr.on_ready(self, down_since)
            try:
                raw = ws.recv(timeout=0.5)
            except TimeoutError:
                raw = None
            if raw is not None:
                self.msgs += 1
                last_rx = time.time()
                try:
                    self.handle(json.loads(raw))
                except Exception as e:
                    QUIET('wsmsg', 'solana ws message', type(e).__name__, str(e)[:80])
            now = time.time()
            if ping_ev is not None and ping_ev.is_set():
                ping_ev = None
            if ping_ev is not None and now - ping_at > 15:
                if now - last_rx > 90:                    # no pong and nothing else heard for 90 s: dead
                    raise ConnectionError('no pong in 15 s and no message in 90 s')
                ping_ev = None                            # some endpoints (publicnode) skip pongs under load
                last_ping = now
            if ping_ev is None and now - last_ping > 20:
                last_ping, ping_at = now, now
                ping_ev = ws.ping()

    def sync(self, ws):
        now = time.time()
        want = self.want
        for rid, (w, kind, t) in list(self.pending.items()):
            if now - t > 15:                              # no answer: treat as failed (polled instead)
                self.pending.pop(rid)
                if kind == 'sub':
                    self.failed.add(w)
        for w in [w for w in self.sub if w not in want]:
            sid = self.sub.pop(w)
            self.byid.pop(sid, None)
            with self.mgr.lock:
                if self.mgr.live.get(w) is self:
                    self.mgr.live.pop(w)
            self.rid += 1
            self.pending[self.rid] = (w, 'unsub', now)
            ws.send(json.dumps({'jsonrpc': '2.0', 'id': self.rid, 'method': 'logsUnsubscribe', 'params': [sid]}))
        waiting = {p[0] for p in self.pending.values() if p[1] == 'sub'}
        for w in sorted(want):
            if w in self.sub or w in self.failed or w in waiting:
                continue
            if not self.mgr.bucket(self.url).take(timeout=0):
                break
            self.rid += 1
            self.pending[self.rid] = (w, 'sub', now)
            ws.send(json.dumps({'jsonrpc': '2.0', 'id': self.rid, 'method': 'logsSubscribe',
                                'params': [{'mentions': [w]}, {'commitment': 'confirmed'}]}))

    def handle(self, msg):
        if msg.get('method') == 'logsNotification':
            p = msg.get('params') or {}
            w = self.byid.get(p.get('subscription'))
            v = ((p.get('result') or {}).get('value')) or {}
            sig = v.get('signature')
            if not w or not sig:
                return
            if v.get('err') is not None or not maybe_token_tx(v.get('logs')):
                self.mgr.fetcher.mark(sig)                # failed, or no token moved: nothing to look at
                return
            self.mgr.fetcher.add(w, sig, time.time(), 'ws', prio=0)
            return
        rid = msg.get('id')
        if rid in self.pending:
            w, kind, _ = self.pending.pop(rid)
            if kind != 'sub':
                return
            if 'error' in msg or not isinstance(msg.get('result'), int):
                self.failed.add(w)
                self.mgr.sub_errors += 1
                QUIET(f'wssub{self.idx}', f'solana ws {self.host()}: subscribe refused '
                                          f'({str(msg.get("error"))[:80]}); wallet polled instead')
                return
            if w not in self.want:
                return
            self.sub[w] = msg['result']
            self.byid[msg['result']] = w
            with self.mgr.lock:
                self.mgr.live[w] = self


class SolWS:
    """Spreads one subscription per wallet over connections (SOL_WS_SUBS each, SOL_WS_CONNS per endpoint)."""
    def __init__(self, fetcher, urls=None):
        self.fetcher = fetcher
        self.urls = list(urls or SOL_WSS)
        self.conns = []
        self.live = {}
        self.lock = threading.Lock()
        self.buckets = {u: Bucket(SOL_WS_SUB_RATE, SOL_WS_SUB_RATE) for u in self.urls}
        self.overflow = set()
        self.poller = None
        self.sub_errors = 0

    def bucket(self, url):
        return self.buckets[url]

    def live_wallets(self):
        with self.lock:
            return set(self.live)

    def set_wallets(self, wallets):
        wallets = set(wallets)
        for c in self.conns:
            c.want = c.want & wallets                     # swap the reference: the connection thread reads it
        have = set().union(*[c.want for c in self.conns]) if self.conns else set()
        self.overflow = set()
        new = []
        for w in sorted(wallets - have):
            c = next((c for c in self.conns if len(c.want) < SOL_WS_SUBS), None)
            if c is None:
                per = collections.Counter(x.url for x in self.conns)
                room = [u for u in self.urls if per[u] < WS_CONNS.get(u, SOL_WS_CONNS)]
                if not room:
                    self.overflow.add(w)                  # no room: this wallet is polled every CYCLE seconds
                    continue
                url = room[0]                             # fill endpoints in the order listed (publicnode first)
                c = SolConn(self, url, len(self.conns))
                self.conns.append(c)
                new.append(c)
            c.want = c.want | {w}
        for c in new:
            c.start()
        log(f'solana ws: {len(wallets) - len(self.overflow)} wallets on {len(self.conns)} connections '
            f'({", ".join(f"{urllib.parse.urlsplit(u).netloc} x{sum(c.url == u for c in self.conns)}" for u in self.urls)})'
            + (f', {len(self.overflow)} over capacity (polled)' if self.overflow else ''))

    def on_ready(self, conn, down_since):
        """A connection has (re)subscribed: poll its wallets once so anything during the gap is caught."""
        if self.poller:
            self.poller.catchup(sorted(conn.want))

    def status(self):
        up = sum(c.up for c in self.conns)
        return (f'solana ws: {up}/{len(self.conns)} connections up, {len(self.live)} live subscriptions, '
                f'{sum(len(c.failed) for c in self.conns)} refused, {len(self.overflow)} over capacity, '
                f'{sum(c.reconnects for c in self.conns)} reconnects, {sum(c.msgs for c in self.conns)} messages')


# ---------------------------------------------------------------- valuing, checks and alerting
class Agg:
    def __init__(self, key, first):
        self.key = key
        self.moves = []
        self.values = {}
        self.t0 = first.get('seen') or time.time()
        self.closed = False


def sent_from_ntfy(hours=12):
    """(chain, ca) -> time for every alert already on the ntfy topic (ntfy keeps 12 h), so a restarted watcher never
    pushes the same coin twice: the user wants the FIRST buy only."""
    out = {}
    if not TOPIC or DRY_RUN:
        return out
    inv = {v: k for k, v in S.GMGN_NET.items()}
    try:
        req = urllib.request.Request(f'https://ntfy.sh/{TOPIC}/json?poll=1&since={int(hours)}h', headers={'User-Agent': S.UA})
        with urllib.request.urlopen(req, timeout=10) as r:
            for line in r.read().decode('utf-8', 'replace').splitlines():
                try:
                    m = json.loads(line)
                    parts = str(m.get('click') or '').split('/')
                    if m.get('event') != 'message' or len(parts) < 6 or parts[4] != 'token':
                        continue
                    chain = inv.get(parts[3], parts[3])
                    ca = parts[5] if chain == 'Solana' else parts[5].lower()
                    out[(chain, ca)] = max(out.get((chain, ca), 0), float(m.get('time') or 0))
                except Exception:
                    continue
    except Exception as e:
        log('ntfy history not loaded', type(e).__name__)
    log(f'first-buy-only: {len(out)} coins already alerted in the last {hours}h will not be pushed again')
    return out


class Pipeline:
    def gold_of(self, gids):
        return {g for g in gids or () if (self.targets.gmap.get(g) or {}).get('star') in ('win', 'win-watch', 'pick')}

    def new_gold(self, k, gids):
        """Dec 25 (user): one push per coin (its first team buy), except that a gold crew or copy pick buying a coin for
        the first time is always pushed, even if a lesser team was alerted on that coin earlier."""
        sg = getattr(self, 'sent_gold', {})
        if k not in sg:
            return False                     # alerted before this run started (ntfy history): never again
        return bool(self.gold_of(gids) - sg[k])

    def __init__(self, targets):
        self.targets = targets
        self.io = ThreadPoolExecutor(max_workers=24, thread_name_prefix='io')
        self.agg_ex = ThreadPoolExecutor(max_workers=8, thread_name_prefix='agg')
        self.lock = threading.Lock()
        self.aggs = {}
        self.recent = {}               # (chain, ca) -> [(time, move, usd)] valued buys under the minimum
        self.done = LRU(50_000)
        self.sent = {}                 # (chain, ca) -> time of last alert
        self.sent.update(sent_from_ntfy())   # alerts already pushed before this run started (restarts)
        self.sent_gold = {}            # (chain, ca) -> gold crews / picks already named in an alert for it
        self.sent_times = []
        self.alock = threading.Lock()
        self.klocks = collections.defaultdict(threading.Lock)
        self.followers = {}            # chain -> EvmFollower (for its endpoint pools)
        self.alerts = []               # what went out (tests read this)
        self.held = set()              # (chain, ca) with a late check running
        self.late_ex = ThreadPoolExecutor(max_workers=6, thread_name_prefix='late')
        self.sol_px = None
        self.sol_px_at = 0.0

    # ---- entry point (any thread)
    def submit(self, moves):
        for m in sorted(moves, key=lambda m: m.get('ts') or 0):
            try:
                self._one(m)
            except Exception as e:
                QUIET('submit', 'submit', type(e).__name__, str(e)[:100])

    def _one(self, m):
        chain = m['chain']
        w = wkey(chain, m['wallet'])
        if not self.done.add((chain, m['tx'], w, m['ca'], m['side'])):
            return
        prev = self.targets.touch(chain, w, m.get('ts'))
        if m['side'] != 'buy' or m['ca'] in S.SOL_BASE_MINTS or m['ca'] in BASE_TOKENS.get(chain, ()):
            return
        gids = self.targets.gids(chain, w)
        if not gids:
            return
        if prev and m.get('ts') and m['ts'] - prev >= WOKE_DAYS * 86400:
            m['woke'] = int((m['ts'] - prev) // 86400)
            m['woke_since'] = prev
        STATS.detect(chain, m.get('ts'), m.get('seen'), m.get('src'))
        late = (m.get('seen') or time.time()) - (m.get('ts') or time.time())
        log(f"buy seen: {chain} {w[:10]}.. {m['ca'][:10]}.. {late:.1f}s after the block via {m.get('src')}"
            + (f" (woke up after {m['woke']} days)" if m.get('woke') else ''))
        if late > MAX_LATE:
            return
        if w in getattr(self.targets, 'bots', ()) or m['wallet'] in getattr(self.targets, 'bots', ()):
            return                                       # Dec 31: MEV / sandwich / dust bot (scan.drop_bots), never a team buy
        k = (chain, m['ca'])
        if time.time() - self.sent.get(k, 0) < min(COOLDOWN, 86400) and not self.new_gold(k, gids):
            return                                       # first buy only (a gold crew's own first buy still goes out);
            # Dec 30: after a day a coin may come back as a SECOND RUN: alert() decides (cooldown kept otherwise)
        m['gids'] = gids
        with self.lock:
            a = self.aggs.get(k)
            if a is not None and a.closed:
                a = None                                 # that one is being decided: start the next (run_agg
                                                         # serialises them per token, so no double alert)
            fresh = a is None
            if fresh:
                a = self.aggs[k] = Agg(k, m)
            a.moves.append(m)
            a.values[id(m)] = self.io.submit(self.value, m)
        if fresh:
            self.agg_ex.submit(self.run_agg, a)

    # ---- cached lookups
    def token_info(self, chain, ca, max_age=120):
        key = f'{chain}|{ca}'
        row = self.targets.tokens.get(key)
        if row and time.time() - row.get('_t', 0) < max_age:
            return row
        with self.klocks['ti' + key]:
            row = self.targets.tokens.get(key)
            if row and time.time() - row.get('_t', 0) < max_age:
                return row
            S.token_info(chain, [ca], self.targets.tokens)
            row = self.targets.tokens.get(key)
            if row and row.get('at') == S.NOW:
                row['_t'] = time.time()
            return row

    def safety(self, chain, ca):
        with self.klocks['sf' + chain + ca]:
            return S.safety(chain, ca, {'safe': self.targets.safe}, budget=10 ** 9)

    def evm_symbol(self, chain, ca):
        f = self.followers.get(chain)
        if not f:
            return None
        r = f.txpool.call('eth_call', [{'to': ca, 'data': '0x95d89b41'}, 'latest'], timeout=3, tries=2)
        return decode_symbol(r)

    def sol_price(self):
        if time.time() - self.sol_px_at > 600 or not self.sol_px:
            row = self.token_info('Solana', SOL, max_age=600)
            self.sol_px = (row or {}).get('price') or self.sol_px
            self.sol_px_at = time.time()
        return self.sol_px

    def native_price(self, chain):
        rc, ra = S.NATIVE_REF[chain]
        return (self.token_info(rc, ra, max_age=600) or {}).get('price')

    def value(self, m):
        """Dollars paid. Solana: SOL / stablecoin change in the swap. EVM: native coin sent with the transaction,
        or other tokens the wallet sent out in it (same rules as scan.usd_paid). None = not a paid buy."""
        if m['chain'] == 'Solana':
            if m.get('stable'):
                return abs(m['stable'])
            px = self.sol_price()
            sol = abs(m.get('sol') or 0)
            return sol * px if px and sol > 0.01 else None
        f = self.followers.get(m['chain'])
        if not f:
            return S.usd_paid(m['chain'], m['tx'], m['wallet'], m['ca'], self.targets.tokens)
        t = None
        for d in (0, 0.3, 0.6, 1.0, 1.5):
            if d:
                time.sleep(d)
            try:
                t = f.txpool.call('eth_getTransactionByHash', [m['tx']], timeout=3, tries=2)
            except Exception:
                t = None
            if t:
                break
        if not t:
            raise RpcErr('transaction not found')
        native = int(t.get('value') or '0x0', 16) / 1e18
        own = (t.get('from') or '').lower() == m['wallet'].lower()
        if native > 0 and own:
            px = self.native_price(m['chain'])
            return native * px if px else None
        # someone else sent it: a smart-account (ERC-4337 bundler) buy, or a funder buying for several wallets.
        # Its native value is not this wallet's alone (counting it per wallet multiplied it), so value the tokens
        # received at their price instead. A zero-value transfer from a stranger stays an airdrop (no value).
        paid_by_other = not own and (native > 0 or (t.get('to') or '').lower() in ENTRYPOINTS)
        rcpt = None
        for d in (0, 0.3, 0.6, 1.0):
            if d:
                time.sleep(d)
            try:
                rcpt = f.txpool.call('eth_getTransactionReceipt', [m['tx']], timeout=3, tries=2)
            except Exception:
                rcpt = None
            if rcpt:
                break
        if not rcpt:
            raise RpcErr('receipt not found')
        me = S.topic(m['wallet'])
        outs = {}
        for l in rcpt.get('logs') or []:
            tp = [x.lower() for x in (l.get('topics') or [])]
            if len(tp) == 3 and tp[0] == S.TRANSFER and tp[1] == me and l['address'].lower() != m['ca']:
                outs[l['address'].lower()] = outs.get(l['address'].lower(), 0) + int(l.get('data') or '0x0', 16)
        if not outs:
            if paid_by_other:
                i = self.token_info(m['chain'], m['ca'], max_age=600) or {}
                if i.get('price') and i.get('dec') is not None:
                    return int(m.get('raw') or 0) / 10 ** int(i['dec']) * i['price'] or None
            return None
        usd = 0.0
        for a, raw in list(outs.items())[:3]:
            i = self.token_info(m['chain'], a, max_age=600) or {}
            if i.get('price') and i.get('dec') is not None:
                usd += raw / 10 ** int(i['dec']) * i['price']
        return usd or None

    # ---- one token: gates, checks, alert
    def run_agg(self, a):
        try:
            with self.klocks[('agg',) + a.key]:          # one decision per token at a time
                self._run_agg(a)
        except Exception as e:
            QUIET('agg', 'alert pipeline', type(e).__name__, str(e)[:120])
        finally:
            with self.lock:
                a.closed = True
                if self.aggs.get(a.key) is a:
                    self.aggs.pop(a.key)

    def _run_agg(self, a):
        chain, ca = a.key
        k = f'{chain}|{ca}'
        f_info = self.io.submit(self.token_info, chain, ca)
        f_safe = self.io.submit(self.safety, chain, ca)
        f_sym = self.io.submit(self.evm_symbol, chain, ca) if chain != 'Solana' else None
        time.sleep(max(0.0, a.t0 + AGG_WINDOW - time.time()))
        # hard gate: what was paid (wait for every buy collected so far)
        while True:
            with self.lock:
                futs = list(a.values.values())
            fwait(futs, timeout=max(0.0, a.t0 + VALUE_TIMEOUT - time.time()))
            with self.lock:
                if len(a.values) == len(futs) or time.time() > a.t0 + VALUE_TIMEOUT:
                    a.closed = True                      # stays in self.aggs until finished: no second alert
                    moves = list(a.moves)
                    vals = dict(a.values)
                    break
        valued = []
        for m in moves:
            f = vals.get(id(m))
            v = None
            if f and f.done():
                try:
                    v = f.result()
                except Exception as e:
                    QUIET('value', f'{chain}: could not value a buy ({type(e).__name__} {str(e)[:60]})')
            if v:
                valued.append((m, v))
        now = time.time()
        with self.lock:
            prior = [(m, v) for t, m, v in self.recent.get(a.key, []) if now - t < 120]
        total = sum(v for _, v in valued) + sum(v for _, v in prior)
        if total < MIN_USD:
            with self.lock:
                self.recent[a.key] = [(t, m, v) for t, m, v in self.recent.get(a.key, []) if now - t < 120] + \
                                     [(now, m, v) for m, v in valued]
            log(f'{chain} {ca[:10]}..: ${total:,.0f} paid (minimum ${MIN_USD:,.0f}), no alert')
            return
        allm = [m for m, _ in prior] + [m for m, _ in valued] + [m for m in moves if not any(m is x for x, _ in valued)]
        # soft checks: wait until CHECK_TIMEOUT after the buy was seen, never longer
        soft = [f for f in (f_info, f_safe, f_sym) if f]
        fwait(soft, timeout=max(0.0, a.t0 + CHECK_TIMEOUT - time.time()))
        res = lambda f: (f.result() if f and f.done() and not f.exception() else None)  # noqa: E731
        info = res(f_info) or self.targets.tokens.get(k)   # a cached row (even a stale one) beats nothing
        sf = res(f_safe) or self.targets.safe.get(k) or None
        pending = []
        if not f_info.done() and not info:
            pending.append('token info')
        if not sf:                                       # still running, or no answer: never a pass
            pending.append('holder / honeypot check' + ('' if not f_safe.done() else ' (no result)'))
        sym = (info or {}).get('sym') or res(f_sym) or '?'
        if sym.upper() in S.BASE_SYMBOLS or 'USD' in sym.upper() or is_lp(sym):
            return                                       # money moving or a liquidity receipt, not a pick
        created = (info or {}).get('created')
        if created and time.time() - created > MAX_AGE:
            return
        if sf and sf.get('honeypot') is True:
            return                                       # cannot sell: never alert
        if f_sym and not f_sym.done() and not info and 'token info' not in pending:
            pending.append('token info')
        if f_info.done() and not info:
            pending.append('token info (not on GeckoTerminal yet)')
        ok, why = S.tradable(info or {}, sf, key=k) if info else (False, [])
        teams = []
        for m in allm:
            teams += [g for g in m.get('gids', []) if g not in teams]
        if pending:                                      # never push an unchecked token: finish the checks first
            with self.lock:
                if a.key in self.held:
                    log(f'{chain} {sym} ({ca[:10]}..): checks already being retried, buy ${total:,.0f} not re-queued')
                    return
                self.held.add(a.key)
            self.late_ex.submit(self.late_check, chain, ca, sym, f_info, f_safe, total, allm, teams, a.t0)
            log(f'{chain} {sym} ({ca[:10]}..): ${total:,.0f} team buy, checks pending ({", ".join(pending)}); '
                f'holding the alert up to {LATE_WAIT:.0f}s')
            return
        hard = blockers(why, chain)
        if hard:
            log(f'{chain} {sym} ({ca[:10]}..): ${total:,.0f} team buy NOT alerted: {"; ".join(hard)}')
            return
        self.alert(chain, ca, info or {}, sym, total, allm, teams, not why, why, [], created)   # warnings: priority 3

    def late_check(self, *a):
        try:
            self._late_check(*a)
        except Exception as e:
            QUIET('latecheck', 'late check', type(e).__name__, str(e)[:80])
        finally:
            with self.lock:
                self.held.discard((a[0], a[1]))

    def _late_check(self, chain, ca, sym, f_info, f_safe, total, allm, teams, t0):
        """Checks that were not back in CHECK_TIMEOUT: keep trying (new tokens take a minute or two to be indexed);
        alert only if every check comes back clean, otherwise drop it quietly."""
        k = f'{chain}|{ca}'
        deadline = t0 + LATE_WAIT
        fwait([f for f in (f_info, f_safe) if f], timeout=max(0.0, min(30.0, deadline - time.time())))
        info = (f_info.result() if f_info.done() and not f_info.exception() else None)
        sf = (f_safe.result() if f_safe.done() and not f_safe.exception() else None)
        while (not info or not sf) and time.time() < deadline and not STOP.is_set():
            STOP.wait(30)
            try:
                if not info:
                    info = self.token_info(chain, ca, max_age=0)
                if info and not sf:                      # GeckoTerminal has no holder data before it lists the token
                    sf = self.safety(chain, ca)
            except Exception as e:
                QUIET('latecheck', 'late check', type(e).__name__, str(e)[:80])
        if not info or not sf:
            # Dec 25: a brand-new small cap is often not indexed for minutes, and these were dropped. A proven team
            # bought it, so it goes out now, marked unchecked (priority 3); the honeypot check keeps running after.
            miss = [x for x, v in (('token info', info), ('holder / honeypot check', sf)) if not v]
            log(f'{chain} {sym} ({ca[:10]}..): checks not back in {LATE_WAIT:.0f}s ({", ".join(miss)}), alerting unchecked')
            if sf and sf.get('honeypot') is True:
                return
            if info and ((info.get('created') and time.time() - info['created'] > MAX_AGE)
                         or str(info.get('sym') or '').upper() in S.BASE_SYMBOLS):
                return                                   # audit 26: token info came back late: same age / base checks
            why = (S.tradable(info, sf, key=k)[1] if info else [])
            hard = blockers(why, chain)
            if hard:
                log(f'{chain} {sym} ({ca[:10]}..): ${total:,.0f} team buy NOT alerted: {"; ".join(hard)}')
                return
            if self.alert(chain, ca, info or {}, sym, total, allm, teams, False, why, miss,
                          (info or {}).get('created'), note=' Brand-new token: data not indexed yet.'):
                # audit 26: the comment promised "the honeypot check keeps running after", but nothing did
                threading.Thread(target=self.recheck, args=(chain, ca, sym), daemon=True, name='recheck').start()
            return
        info = self.token_info(chain, ca, max_age=30) or info   # decide on fresh liquidity, not the first look
        sym = info.get('sym') or sym
        if sf.get('honeypot') is True or (info.get('created') and time.time() - info['created'] > MAX_AGE) \
                or sym.upper() in S.BASE_SYMBOLS or 'USD' in sym.upper() or is_lp(sym):
            log(f'{chain} {sym}: late checks failed (honeypot / old / base coin), not alerted')
            return
        ok, why = S.tradable(info, sf, key=k)
        hard = blockers(why, chain)
        if hard:
            log(f'{chain} {sym} ({ca[:10]}..): ${total:,.0f} team buy NOT alerted after checks: {"; ".join(hard)}')
            return
        self.alert(chain, ca, info, sym, total, allm, teams, not why, why, [], info.get('created'),
                   note=f' Held {time.time() - t0:.0f}s until the safety checks passed.')

    def recheck(self, chain, ca, sym, every=30.0, until=RECHECK_S):
        """An alert sent unchecked: keep checking the token for RECHECK_S and push one CHECK FAILED warning if it
        turns out to be a real scam (honeypot, mint / freeze authority, fake market cap)."""
        k, end = f'{chain}|{ca}', time.time() + until
        while time.time() < end and not STOP.is_set():
            STOP.wait(every)
            try:
                info = self.token_info(chain, ca, max_age=0)
                sf = self.safety(chain, ca) if info else None
            except Exception as e:
                QUIET('recheck', 'recheck', type(e).__name__, str(e)[:80])
                continue
            if not info or not sf:
                continue
            bad = blockers(S.tradable(info, sf, key=k)[1], chain)
            if bad:
                self.send(f"⚠ CHECK FAILED {sym} ({chain})",
                          f"The team-buy alert for {sym} went out before the token could be checked. Result: "
                          f"{'; '.join(bad[:3])}. Do not buy.", ca, chain, priority=4, tags=['warning'])
            log(f'recheck {sym} ({chain}): ' + ('; '.join(bad) if bad else 'no real scam found'))
            return

    def followup(self, chain, ca, sym, f_info, f_safe):
        """A check that was still pending when the alert went out: warn if it turns out to be a honeypot."""
        fwait([f_info, f_safe], timeout=90)
        k = f'{chain}|{ca}'
        info = (f_info.result() if f_info.done() and not f_info.exception() else None) or {}
        sf = (f_safe.result() if f_safe.done() and not f_safe.exception() else None) or {}
        bad = []
        if sf.get('honeypot') is True:
            bad.append("honeypot: can't sell")
        if info.get('created') and time.time() - info['created'] > MAX_AGE:
            bad.append('token is older than 7 days')
        if (info.get('sym') or '').upper() in S.BASE_SYMBOLS:
            bad.append('it is a base coin, not a launch')
        ok, why = S.tradable(info, sf or None, key=k) if info else (None, [])
        log(f'checks finished for {sym} ({chain}): ' + ('; '.join(bad + why) or 'no problems found'))
        if bad:
            self.send(f"⚠ CHECK FAILED {sym} ({chain})",
                      f"The team-buy alert for {sym} went out with checks pending. Result: {'; '.join(bad)}. Do not buy.",
                      ca, chain, priority=4, tags=['warning'])

    def rerun(self, chain, ca, info, created, now):
        """SECOND RUN: coin 6 h - 7 days old, MC under $1M and at most half of its high (it bled and is being bought
        again). XENO (Dec 30): launched 27 Dec, high $186K, bled to $23-60K, then ran to $2M on 30 Dec."""
        if not created or not info:
            return False
        age = now - created
        mc = info.get('mc') or 0
        hi = max(info.get('peak') or 0, self.targets.highs.get(f'{chain}|{ca}') or 0)
        return FRESH_H * 3600 < age <= 7 * 86400 and 0 < mc <= FRESH_MC and hi > 0 and mc <= RERUN_X * hi

    def alert(self, chain, ca, info, sym, total, moves, teams, ok, why, pending, created, note=''):
        now = time.time()
        rerun = self.rerun(chain, ca, info, created, now)
        watch_only = not any((self.targets.gmap.get(g) or {}).get('_good') for g in teams)
        age_s = (now - created) if created else None
        fresh0 = age_s is not None and age_s <= FRESH_H * 3600 and (not info.get('mc') or info['mc'] <= FRESH_MC)
        if age_s is not None and age_s > OLD_AGE and not rerun:
            return False                                 # older than 3 days and not a second run: no push (as before)
        if watch_only and not (fresh0 or rerun):
            return False                                 # watch-only wallets: fresh launches and second runs only
        with self.alock:
            last = self.sent.get((chain, ca), 0)
            if now - last < COOLDOWN and not self.new_gold((chain, ca), teams) \
                    and not (rerun and now - last > 86400 and not getattr(self, 'rerun_sent', {}).get((chain, ca))):
                return False                             # alerted meanwhile (cooldown re-checked under the lock)
            if watch_only:
                self.wo_times = [t for t in getattr(self, 'wo_times', []) if now - t < 3600]
                if len(self.wo_times) >= WATCH_PER_HOUR:
                    log('watch-only hourly cap reached, skipping', sym)
                    return False
                self.wo_times.append(now)
            if rerun:
                if not hasattr(self, 'rerun_sent'):
                    self.rerun_sent = {}
                self.rerun_sent[(chain, ca)] = now
            self.sent_times = [t for t in self.sent_times if now - t < 3600]
            # audit 26: warnings and unchecked alerts now go out too; they may use PER_HOUR - CLEAN_RESERVE slots,
            # so a burst of risky small caps can never use up the hour before a clean or winning-crew buy
            cap = PER_HOUR if (ok and not pending) else PER_HOUR - CLEAN_RESERVE
            if len(self.sent_times) >= cap:
                log('hourly cap reached, skipping', sym)
                return False
            self.sent_times.append(now)                  # reserve the slot; given back if the post fails
            prev_sent = self.sent.get((chain, ca))
            self.sent[(chain, ca)] = now                 # reserve the token too
        names = []
        for g in teams[:3]:
            gg = self.targets.gmap.get(g, {})
            f = gg.get('peak') or {}
            fs = ''                                   # Dec 26 (user): the track-record stats in the push were confusing
            badge = {'win': '🏆 WINNING CREW ', 'win-watch': '🏆 ', 'pick': '🎯 COPY PICK ', 'money': '💰 PROFITABLE TEAM '}.get(gg.get('star'), '')
            names.append(f"{badge}{gg.get('nick') or gg.get('name') or g}{' *' if gg.get('legit') else ''}{fs}")
        wallets = {m['wallet'] for m in moves}
        mc, liq = info.get('mc') or 0, info.get('liq') or 0
        age = (now - created) / 3600 if created else None
        age_txt = '' if age is None else (f'{int(age * 60)}m old' if age < 1 else f'{age:.0f}h old')
        first_ts = min((m.get('ts') or now) for m in moves)
        first_seen = min((m.get('seen') or now) for m in moves)
        late = max(0, int(now - first_ts))
        woke = max((m.get('woke') or 0) for m in moves)
        woke_txt = ''
        if woke:
            since = min(m['woke_since'] for m in moves if m.get('woke') == woke)
            woke_txt = f" Wallet woke up after {woke} days (no activity seen since {time.strftime('%Y-%m-%d', time.gmtime(since))})."
        pend_txt = (f" CHECKS PENDING ({', '.join(pending)} not back within {CHECK_TIMEOUT:.0f}s) - verify before buying."
                    if pending else '')
        mc_txt = (f"MC ${mc:,.0f}, liq ${liq:,.0f}" if info.get('liq') is not None else f"MC ${mc:,.0f}, liq unknown") \
            if info else 'MC unknown (not indexed yet)'
        soft = [w for w in (S.WARN_TOK.get(f'{chain}|{ca}') or []) if w not in why]
        if mc and mc < S.TINY_MC:
            soft.append(f'tiny market cap (under ${S.TINY_MC // 1000}K): very early, high risk')
        why = list(why) + soft
        risk = (' ⚠ ' + '; '.join(why[:3])) if why else ''
        body = (f"{', '.join(names)} bought ${total:,.0f} ({len(wallets)} wallet{'s' if len(wallets) > 1 else ''}) "
                f"of {sym} on {chain}. {mc_txt}{', ' + age_txt if age_txt else ''}. "
                f"Seen {late}s after the buy.{note}{woke_txt}{pend_txt}{risk}")
        stars = {(self.targets.gmap.get(g) or {}).get('star') for g in teams}
        star = 'win' if stars & {'win', 'win-watch'} else 'pick' if 'pick' in stars else 'money' if 'money' in stars else None
        title = ({'win': f"🏆 WINNING CREW BUY {sym} ({chain})", 'pick': f"🎯 COPY PICK BUY {sym} ({chain})",
                  'money': f"💰 PROFITABLE TEAM BUY {sym} ({chain})"}.get(star)
                 or f"⚡ TEAM BUY {sym} ({chain})") + (' ⏰ WOKE UP' if woke else '')
        # Dec 26 (user) RULES: we want fresh launches the crews buy, not late buys.
        #   FRESH = coin at most FRESH_H hours old and market cap at most FRESH_MC  -> 🆕 in the title, top priority
        #           for gold crews / copy picks even with soft warnings (every brand-new coin has 'liquidity unknown')
        #   LATE  = coin older than FRESH_H hours or market cap over FRESH_MC        -> 🟥 LATE, priority 2 (silent)
        #   age unknown and market cap fine: the old rules, never above 4
        gold = star in ('win', 'pick')
        fresh = age is not None and age <= FRESH_H and (not mc or mc <= FRESH_MC)
        late_buy = ((age is not None and age > FRESH_H) or (mc and mc > FRESH_MC)) and not rerun
        if watch_only:
            title = '👀 WATCH-ONLY ' + title.replace('⚡ TEAM BUY', 'WALLET BUY')
            body = ("Watch-only wallet (not a proven team yet): a lead, check the chart. ") + body
        if rerun and not fresh:
            hi = max(info.get('peak') or 0, self.targets.highs.get(f'{chain}|{ca}') or 0)
            title = '🔁 SECOND RUN ' + title
            body = (f"SECOND RUN: coin {age_txt}, MC ${mc:,.0f} = {mc / hi:.0%} of its high ${hi:,.0f}: "
                    f"bled and being bought again. ") + body
            prio = 3 if watch_only else (5 if gold else (4 if ok and not pending else 3))
        elif late_buy:
            title = '🟥 LATE ' + title
            body = (f"LATE: {'coin ' + age_txt if age_txt else 'coin age unknown'}, MC ${mc:,.0f}. Not an early entry, "
                    f"don't chase. ") + body
            prio = 2
        elif fresh:
            title = '🆕 FRESH LAUNCH ' + title
            body = f"FRESH LAUNCH: coin {age_txt}, MC ${mc:,.0f}. " + body
            prio = 3 if watch_only else (5 if gold else (4 if ok and not pending else 3))
        else:
            prio = min(4, (5 if gold else 4) if ok and not pending else (4 if gold else 3))
        if not self.send(title, body, ca, chain, priority=prio,
                         tags=(['trophy'] if star == 'win' else ['dart'] if star == 'pick' else ['moneybag'] if star == 'money' else ['zap'])
                         + (['alarm_clock'] if woke else [])):
            with self.alock:
                if now in self.sent_times:
                    self.sent_times.remove(now)
                if self.sent.get((chain, ca)) == now:
                    if prev_sent is None:
                        self.sent.pop((chain, ca), None)
                    else:
                        self.sent[(chain, ca)] = prev_sent
            return False
        sent_at = time.time()
        self.sent[(chain, ca)] = sent_at
        if not hasattr(self, 'sent_gold'):
            self.sent_gold = {}
        self.sent_gold.setdefault((chain, ca), set()).update(self.gold_of(teams))
        STATS.alert(chain, first_ts, first_seen, sent_at)
        log(f'LATENCY alert {sym} ({chain}): block {time.strftime("%H:%M:%S", time.gmtime(first_ts))} UTC -> '
            f'seen +{first_seen - first_ts:.1f}s -> sent +{sent_at - first_ts:.1f}s '
            f'(checks/value/send {sent_at - first_seen:.1f}s, via {moves[0].get("src")})')
        self.alerts.append(dict(title=title, body=body, chain=chain, ca=ca, usd=total, pending=pending, woke=woke,
                                ok=ok, block_ts=first_ts, seen=first_seen, sent=sent_at))
        return True

    def send(self, title, body, ca, chain, priority=4, tags=('zap',)):
        log('ALERT', title, body)
        payload = dict(topic=TOPIC, title=title, message=body, tags=list(tags), priority=priority,
                       click=f"https://gmgn.ai/{S.GMGN_NET.get(chain, chain)}/token/{ca}")
        if DRY_RUN or not TOPIC:
            log('DRY_RUN: not posted' if DRY_RUN else 'no NTFY_TOPIC: not posted', json.dumps(payload, ensure_ascii=False))
            return True
        for k in range(2):
            try:
                req = urllib.request.Request('https://ntfy.sh/', data=json.dumps(payload).encode('utf-8'),
                                             headers={'Content-Type': 'application/json', 'User-Agent': S.UA})
                urllib.request.urlopen(req, timeout=6).read()
                return True
            except Exception as e:
                log('ntfy failed', type(e).__name__)
                time.sleep(0.5)
        return False


ENTRYPOINTS = {'0x5ff137d4b0fdcd49dca30c7cf57e578a026d2789',      # ERC-4337 EntryPoint v0.6
               '0x0000000071727de22e5e9d8baf0edac6f37da032',      # v0.7
               '0x4337084d9e255ff0702461cf8895ce9e3b5ff108'}      # v0.8


def is_lp(sym):
    s = (sym or '').upper()
    return s in ('UNI-V2', 'UNI-V3-POS', 'SLP', 'CAKE-LP', 'BLP', 'AERO-LP') or s.endswith('-LP')


def decode_symbol(r):
    """ERC-20 symbol() result: an ABI string, or a bytes32 on old tokens."""
    if not r or not isinstance(r, str) or len(r) < 66:
        return None
    try:
        b = bytes.fromhex(r[2:])
        if len(b) >= 96 and int.from_bytes(b[:32], 'big') == 32:
            n = int.from_bytes(b[32:64], 'big')
            return b[64:64 + n].decode('utf-8', 'replace')[:24] or None
        return b[:32].rstrip(b'\0').decode('utf-8', 'replace')[:24] or None
    except Exception:
        return None


# ---------------------------------------------------------------- main
def build(targets):
    pipe = Pipeline(targets)
    followers = {}
    for chain in EVM_FAST:
        f = EvmFollower(chain, targets, pipe)
        followers[chain] = f
        pipe.followers[chain] = f
    sol_http = Pool('Solana', [u for u, _ in SOL_HTTP])
    for e in sol_http.eps:
        r = dict(SOL_HTTP)[e['url']]
        e['bucket'] = Bucket(r, max(2.0, r * 2))
    fetcher = SolFetcher(targets, pipe, sol_http)
    ws = SolWS(fetcher) if ws_connect and SOL_WSS else None
    poller = SolPoller(targets, fetcher, sol_http, ws)
    if ws:
        ws.poller = poller
    return pipe, followers, fetcher, poller, ws


def main():
    log(f'fast watcher: alerts {"DRY RUN" if DRY_RUN else ("to ntfy" if TOPIC else "printed only (no NTFY_TOPIC)")}, '
        f'min ${MIN_USD:,.0f}, checks wait {CHECK_TIMEOUT:.0f}s max, solana '
        f'{"websockets " + ", ".join(SOL_WSS) if ws_connect and SOL_WSS else "polling only (websockets not installed)"}')
    targets = Targets()
    targets.reload()
    pipe, followers, fetcher, poller, ws = build(targets)
    for chain in ('Ethereum', 'BSC', 'Robinhood') + tuple(S.NEW_CHAINS):   # warm the prices every valuation needs
        pipe.io.submit(pipe.native_price, chain)
    pipe.io.submit(pipe.sol_price)
    for f in followers.values():
        f.start()
    fetcher.start()
    poller.start()
    if ws:
        ws.set_wallets(targets.wallets('Solana'))
    last_stats = last_reload = time.time()
    try:
        while time.time() < END and not STOP.is_set():
            STOP.wait(1.0)
            S.NOW = int(time.time())
            S.ERRORS.clear()
            if time.time() - last_stats >= STATS_EVERY:
                last_stats = time.time()
                STATS.summary()
                for f in followers.values():
                    if targets.wallets(f.chain):
                        log(f.status())
                log(f"solana: fetched {dict(fetcher.n)}, polled {dict(poller.n)}, queue {fetcher.q.qsize()}, "
                    f"http errors {dict(fetcher.http.errs)}" + (f' | {ws.status()}' if ws else ''))
                fetcher.n.clear()
                poller.n.clear()
                fetcher.http.errs.clear()
                if QUIET.count:
                    log('repeated errors:', dict(QUIET.count))
                    QUIET.count.clear()
            if time.time() - last_reload >= RELOAD_EVERY:
                last_reload = time.time()
                try:
                    targets.reload()                          # new teams / flags / follow scores from the slow loop
                    if ws:
                        ws.set_wallets(targets.wallets('Solana'))
                    for f in followers.values():
                        f.reset_caps()
                except Exception as e:
                    log('reload', type(e).__name__, str(e)[:120])
    except KeyboardInterrupt:
        pass
    finally:
        STOP.set()
        STATS.summary(final=True)


if __name__ == '__main__':
    main()
