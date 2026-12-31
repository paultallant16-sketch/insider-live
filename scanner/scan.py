#!/usr/bin/env python3
"""Insider Live scanner - one pass over all watched team wallets on five chains.

Runs on a timer (GitHub Actions). Standard library only.
  * EVM chains (BSC, Base, Ethereum, Robinhood): ERC-20 Transfer logs to/from watched wallets via public RPC.
  * Solana: new signatures per watched wallet, token balance changes per transaction via public RPC.
  * GeckoTerminal (free, no key): token names, prices, market caps, new/trending pools for discovery.
Writes the dashboard data to docs/data/*.json and its own cursor to data/state.json.
Everything here is read-only public chain data. Nothing trades.
"""
import bisect, collections, json, os, re, sys, time, html, zlib, threading, urllib.request, urllib.error, datetime as dt

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, 'data')
OUT = os.path.join(ROOT, 'docs', 'data')
UA = 'insider-live-scanner/1.0 (+github actions)'
T0 = time.time()
RUN_BUDGET = float(os.environ.get('RUN_BUDGET', '540'))   # seconds for the whole pass
NOW = int(time.time())
KEEP_DAYS = 7
ERRORS = []

TRANSFER = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
EVM = {
    'BSC':       dict(gt='bsc', block_s=0.45, max_range=2000, back=2400,
                      rpcs=['https://bsc-rpc.publicnode.com', 'https://bsc.drpc.org', 'https://binance.llamarpc.com'],
                      wide=['https://rpc-bsc.48.club', 'https://1rpc.io/bnb', 'https://bsc.drpc.org'], wide_range=50),
    'Base':      dict(gt='base', block_s=0.2, max_range=2000, back=900, max_lag_s=3600,   # see scan_evm
                      rpcs=['https://base-rpc.publicnode.com', 'https://mainnet.base.org', 'https://base.drpc.org'],
                      wide=['https://base.gateway.tenderly.co', 'https://gateway.tenderly.co/public/base',
                            'https://base.drpc.org', 'https://1rpc.io/base'], wide_range=50),
    'Ethereum':  dict(gt='eth', block_s=12.0, max_range=500, back=150,
                      rpcs=['https://ethereum-rpc.publicnode.com', 'https://eth.drpc.org', 'https://eth.llamarpc.com'],
                      wide=['https://rpc.flashbots.net'], wide_range=50),
    'Robinhood': dict(gt='robinhood', block_s=0.106, max_range=10000, back=12000,
                      rpcs=['https://rpc.mainnet.chain.robinhood.com', 'https://rpc.nodeflare.app/robinhood/public']),
}
SOL_RPCS = ['https://api.mainnet-beta.solana.com', 'https://solana-rpc.publicnode.com']
SOL_RPCS_GAP = [('https://solana-rpc.publicnode.com', 0.1), ('https://solana-rpc.publicnode.com', 0.1),
                ('https://api.mainnet-beta.solana.com', 0.4)]   # publicnode took 20 calls/s in a live test (13 Dec)
GT_NET = {'Solana': 'solana', 'BSC': 'bsc', 'Base': 'base', 'Ethereum': 'eth', 'Robinhood': 'robinhood'}
# Quieter EVM chains with real runners and few eyes on them (28 Dec: SIPHON on Ink and OK生活 on X Layer were missed
# because these chains were not watched at all). Adding a chain = one entry here: every table below (RPC scans, prices,
# discovery lists, GMGN / DexScreener links, phone alerts, the fast watcher) takes its values from it.
#   gt = GeckoTerminal network, ds = DexScreener chain id (None: not indexed, prices come from GeckoTerminal),
#   gmgn = GMGN slug, native = (chain, token) whose price values the native coin, base = quote tokens (money, not picks)
WETH_MAIN = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'
NEW_CHAINS = {
    'Ink': dict(gt='ink', ds='ink', gmgn='ink', short='INK', disc=2, native=('Ethereum', WETH_MAIN),
                # HKT = hookit.fun's platform token: every hookit coin is bought ETH -> HKT -> coin (SIPHON's pool is
                # SIPHON/HKT), so HKT moving is money moving, not a pick
                base=['0x4200000000000000000000000000000000000006', '0xcf010ba185fd6ee6027b141e2c32614d673f8258'],
                lists=['new_pools?page=1', 'pools?sort=h24_tx_count_desc&page=1', 'new_pools?page=2',
                       'trending_pools?duration=6h&page=1', 'pools?sort=h24_volume_usd_desc&page=1', 'new_pools?page=3'],
                # caps tested live 28 Dec: rpc-qnd 10,000 blocks per getLogs, rpc-gel 1,000, drpc 100
                evm=dict(gt='ink', block_s=1.0, max_range=1000, back=600, bf_rng=10000,
                         rpcs=['https://rpc-qnd.inkonchain.com', 'https://rpc-gel.inkonchain.com', 'https://ink.drpc.org'])),
    'XLayer': dict(gt='x-layer', ds=None, gmgn='xlayer', short='XL', disc=2,
                   native=('XLayer', '0xe538905cf8410324e03a5a23c1c177a474d59b2b'),          # WOKB
                   base=['0xe538905cf8410324e03a5a23c1c177a474d59b2b'],
                   lists=['new_pools?page=1', 'trending_pools?duration=6h&page=1', 'pools?sort=h24_tx_count_desc&page=1',
                          'new_pools?page=2', 'trending_pools?duration=1h&page=1', 'pools?sort=h24_volume_usd_desc&page=1'],
                   # every public X Layer node refuses getLogs over 100 blocks (tested live 28 Dec)
                   evm=dict(gt='x-layer', block_s=1.0, max_range=100, back=600, bf_rng=100,
                            rpcs=['https://xlayer.drpc.org', 'https://xlayerrpc.okx.com', 'https://rpc.xlayer.tech'])),
}
for _c, _v in NEW_CHAINS.items():
    EVM[_c] = _v['evm']
    GT_NET[_c] = _v['gt']
# quote / base assets: a transfer of these is money moving, not a token pick
BASE_SYMBOLS = {'WETH', 'ETH', 'WBNB', 'BNB', 'USDC', 'USDT', 'DAI', 'BUSD', 'FDUSD', 'USD1', 'USDE', 'TUSD',
                'WSOL', 'SOL', 'WBTC', 'CBBTC', 'BTCB', 'USDC.E', 'USDBC', 'PYUSD', 'STETH', 'WSTETH', 'CBETH',
                'WOKB', 'OKB', 'USDT0', 'USD₮0', 'XAUT0', 'WBTC.E', 'XBTC', 'XETH', 'HKT'}
WSOL = 'So11111111111111111111111111111111111111112'
STABLES = {'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v', 'Es9vMFrzaCERmJfrF8KAQoQGyFw53xcjjZzdKgcqfTsQ'}
SOL_BASE_MINTS = {WSOL} | STABLES
SCAN_RESERVE = 200      # seconds kept back after the chain scans for prices, alerts, signals and discovery


def left():
    return RUN_BUDGET - (time.time() - T0)


def utc(ts):
    return dt.datetime.fromtimestamp(int(ts), dt.timezone.utc).strftime('%Y-%m-%d %H:%M')


def load(path, default):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default


def save(path, obj):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(obj, f, ensure_ascii=False, separators=(',', ':'))
    os.replace(tmp, path)


def http(url, body=None, timeout=20):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={
        'User-Agent': UA, 'Accept': 'application/json',
        **({'Content-Type': 'application/json'} if data else {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode('utf-8'))


QUOTA_MSG = ('usage limit', 'reached the usage', 'current plan', 'daily', 'upgrade', 'api key', 'apikey',
             'unauthorized', 'authenticate', 'unusual', 'request limit reached', 'credits', 'quota')
RESTING = {}            # url -> time it may be used again (daily / plan allowance spent)


class RPC:
    """JSON-RPC over a list of public endpoints; rotates on failure. An endpoint whose daily allowance is spent
    rests for 30 minutes instead of being retried (and is never mistaken for a block-range limit)."""
    def __init__(self, name, urls, gap=0.15):
        self.name, self.urls, self.i, self.gap, self.last = name, urls, 0, gap, 0.0

    def _url(self):
        now = time.time()
        for k in range(len(self.urls)):
            u = self.urls[(self.i + k) % len(self.urls)]
            if RESTING.get(u, 0) <= now:
                self.i += k
                return u
        return self.urls[self.i % len(self.urls)]

    def call(self, method, params, tries=4):
        err = None
        for k in range(tries):
            wait = self.gap - (time.time() - self.last)
            if wait > 0:
                time.sleep(wait)
            url = self._url()
            self.last = time.time()
            try:
                r = http(url, {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params})
                if 'error' in r:
                    err = RuntimeError(str(r['error'])[:200])
                    msg = str(r['error']).lower()
                    if any(q in msg for q in QUOTA_MSG):
                        RESTING[url] = time.time() + 1800
                        self.i += 1
                        continue
                    if 'rate' in msg or 'traffic' in msg or 'capacity' in msg:
                        time.sleep(1.5 * (k + 1))
                        self.i += 1
                        continue
                    if 'blocks are served' in msg:
                        self.i += 1
                        raise err          # wide scan jumps forward
                    if 'limit exceeded' in msg and not any(s in msg for s in ('range', 'block', 'result', 'topic')):
                        time.sleep(1.5 * (k + 1))      # -32005 'limit exceeded' is a rate limit
                        self.i += 1
                        continue
                    if any(s in msg for s in ('range', 'limit', 'too many', 'exceed', 'large')):
                        raise err          # caller shrinks the range
                    self.i += 1
                    continue
                return r.get('result')
            except urllib.error.HTTPError as e:
                err = e
                if e.code == 429:
                    time.sleep(1.5 * (k + 1))
                self.i += 1
            except RuntimeError:
                raise
            except Exception as e:
                err = e
                self.i += 1
        raise RuntimeError(f'{self.name} {method}: {err}')


# ---------------------------------------------------------------- GeckoTerminal
class GT:
    """Adaptive limiter shared by the main thread and the discovery worker. Dec 24 health check: over half of all
    calls came back 429 with a fixed 2.2 s gap and a shared 10-30 s hold, and the main thread queued behind the
    worker. GT limits calls per minute (30 on paper, fewer in practice from a shared Actions IP), so the limiter
    learns that number: after a 429 it allows at most (calls made in the last minute - 1) per rolling minute, and
    earns one more back after every `cap` calls in a row without a 429. The hold after a 429 is short (2.5 s, then
    5, 10, 20 s only while 429s keep coming). The main thread always goes first: the discovery worker never books a
    slot while the main thread is waiting, and never books one more than 0.5 s ahead. A caller can give up instead
    of waiting long (max_wait)."""
    base = 'https://api.geckoterminal.com/api/v2'
    gap = 2.2       # free tier: 30 calls / minute
    win = 60.0      # GT counts calls per minute
    cap_max = 30
    cap_min = 12      # Dec 24 live pass: a floor of 4 halved successful GT calls (32 vs 42 per pass)
    cap = 30        # calls allowed per rolling minute, learned from the 429s
    last = 0.0
    calls = 0
    hold = 0.0      # after a 429 nobody calls until this time
    streak = 0      # 429s in a row
    good = 0        # calls without a 429 since the cap last changed
    n429 = 0
    main_wait = 0   # main-thread callers waiting for a slot: the worker steps aside
    worker_calls = 0
    hist = None     # times of the calls in the last minute
    _lock = threading.Lock()

    @staticmethod
    def _is_main():
        return threading.current_thread() is threading.main_thread()

    @classmethod
    def _next(cls, now):
        """Earliest time the next call may go (caller holds the lock)."""
        if cls.hist is None:
            cls.hist = collections.deque()
        while cls.hist and cls.hist[0] <= now - cls.win:
            cls.hist.popleft()
        t = max(cls.last + cls.gap, cls.hold, now)
        if len(cls.hist) >= cls.cap:
            t = max(t, cls.hist[-cls.cap] + cls.win)
        return t

    @classmethod
    def _slot(cls, max_wait=None):
        """Reserve the next call slot. Returns False (no call made) if it would be more than max_wait seconds
        away, or if a worker thread could not get one before the pass ends."""
        main = cls._is_main()
        if main:
            with cls._lock:
                cls.main_wait += 1
        try:
            while True:
                with cls._lock:
                    now = time.time()
                    t = cls._next(now)
                    if not main and (cls.main_wait > 0 or t - now > 0.5):
                        t = None                        # worker: the main thread first, and no booking far ahead
                    elif max_wait is not None and t - now > max_wait:
                        return False
                    else:
                        cls.last = t
                        cls.hist.append(t)
                        cls.calls += 1
                        if not main:
                            cls.worker_calls += 1
                if t is not None:
                    break
                if left() < 25:
                    return False
                time.sleep(0.25)
            d = t - time.time()
            if d > 0:
                time.sleep(min(d, max(0.0, left() - 20)))
            return True
        finally:
            if main:
                with cls._lock:
                    cls.main_wait -= 1

    @classmethod
    def _ok(cls):
        with cls._lock:
            cls.streak = 0
            cls.good += 1
            if cls.cap < cls.cap_max and cls.good >= max(4, cls.cap // 3):
                cls.cap += 1
                cls.good = 0

    @classmethod
    def _hit429(cls):
        with cls._lock:
            cls.n429 += 1
            cls.streak += 1
            cls.good = 0
            now = time.time()
            n = sum(1 for x in (cls.hist or ()) if x > now - cls.win)
            # one 429 cuts the cap by a third at most: a lone 429 after only a few calls (the shared Actions IP,
            # not our rate) must not drop it to cap_min for the whole pass (audit: 215 -> 60 calls in 8 min)
            cls.cap = max(cls.cap_min, min(cls.cap, max(n - 1, cls.cap * 2 // 3)))
            back = min(20.0, 2.5 * 2 ** (cls.streak - 1))   # 2.5, 5, 10, 20 s while the 429s keep coming
            cls.hold = max(cls.hold, now + max(0.0, min(back, left() - 30)))

    @classmethod
    def get(cls, path, max_wait=None):
        for k in range(3):
            if not cls._slot(max_wait):
                return None
            try:
                r = http(cls.base + path)
                cls._ok()
                return r
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    cls._hit429()
                    continue
                if e.code == 404:
                    cls._ok()
                    return None
                ERRORS.append(f'geckoterminal {e.code} {path[:60]}')
                return None
            except Exception as e:
                ERRORS.append(f'geckoterminal {type(e).__name__} {path[:60]}')
                time.sleep(2)
        return None


def token_info(chain, addrs, cache, ds_px=True):
    """Fill cache[(chain, addr)] with symbol/decimals/price/mc. Refreshes prices for the given tokens."""
    net = GT_NET[chain]
    addrs = [a for a in dict.fromkeys(addrs) if a and
             (cache.get(f'{chain}|{a if chain == "Solana" else a.lower()}') or {}).get('at') != NOW]   # once per pass
    for i in range(0, len(addrs), 30):
        if left() < 25:
            break
        chunk = addrs[i:i + 30]
        r = GT.get(f'/networks/{net}/tokens/multi/{",".join(chunk)}?include=top_pools')
        pools = {p.get('id'): p.get('attributes') or {} for p in (r or {}).get('included', [])}
        for t in (r or {}).get('data', []):
            a = t.get('attributes', {})
            addr = a.get('address') or t.get('id', '').split('_', 1)[-1]
            key = f'{chain}|{addr if chain == "Solana" else addr.lower()}'
            mc = _f(a.get('fdv_usd') or a.get('market_cap_usd'))   # Dec 30: one basis everywhere (price x total supply)
            old = cache.get(key) or {}
            row = dict(sym=(a.get('symbol') or '?')[:24], name=(a.get('name') or '')[:40],
                       dec=a.get('decimals'), price=_f(a.get('price_usd')), mc=mc,
                       liq=_f(a.get('total_reserve_in_usd')), at=NOW,
                       peak=max(old.get('peak') or 0, mc or 0) or None, created=old.get('created'), _po=old.get('peak'))
            for f in ('liq_max', 'liq_max_mc', 'rug'):
                if old.get(f) is not None:
                    row[f] = old[f]
            tp = ((t.get('relationships') or {}).get('top_pools') or {}).get('data') or []
            pa = pools.get(tp[0].get('id')) if tp else None
            if pa:
                pc = pa.get('price_change_percentage') or {}
                row['pool'] = pa.get('address') or tp[0].get('id', '').split('_', 1)[-1]
                made = []
                for x in tp:                      # token age = its oldest top pool, not a fresh side pool
                    try:
                        made.append(int(dt.datetime.fromisoformat(
                            pools[x.get('id')]['pool_created_at'].replace('Z', '+00:00')).timestamp()))
                    except Exception:
                        pass
                if made:
                    row['created'] = min(made + ([old['created']] if old.get('created') else []))
                row.update(ch1=_f(pc.get('h1')), ch6=_f(pc.get('h6')), ch24=_f(pc.get('h24')),
                           vol24=_f((pa.get('volume_usd') or {}).get('h24')))
            if liq_zero_unknown(chain, row):
                row['liq'] = None                 # GT reports 0 reserve for many live Robinhood pools: unknown, not $0
            liq_track(row, old)
            cache[key] = row
            row['sym'] = html.unescape(row['sym'])
            row['name'] = html.unescape(row['name'])
        _liq_from_ds(chain, chunk, cache, px=ds_px)
        for a in chunk:                                # drop the helper field (kept only for the price check)
            (cache.get(f'{chain}|{a if chain == "Solana" else a.lower()}') or {}).pop('_po', None)


def _liq_from_ds(chain, chunk, cache, px=False):
    """Ink (28 Dec): GeckoTerminal values hub-quoted / v4 pools at a few dollars (SIPHON: $15 of 'reserve' on a
    pool DexScreener shows with $195K), which made a real runner look like a fake market cap. On such chains, a
    GT reserve under $1K is replaced by DexScreener's best pair (its liquidity, or 'unknown' for a v4 pool that
    really trades).
    Dec 30: price too, on every chain DexScreener indexes. GeckoTerminal's token price can come from a stale side
    pool (OKTO on Ink: GT $326K market cap while its real pool, $31K liquidity, traded at $128K), which gave wrong
    "now" market caps and wrong x on the boards. When DexScreener's most liquid pair really trades and its price is
    more than 25% off GeckoTerminal's, its price, market cap and pool are used."""
    if chain not in DS_CHAIN or not DS.ok() or (not px and chain not in LIQ_ZERO_UNKNOWN):
        return
    keys = {}
    for a in chunk:
        k = f'{chain}|{a if chain == "Solana" else a.lower()}'
        row = cache.get(k)
        if row and row.get('at') == NOW and (px or row.get('liq') is None or row['liq'] < 1000):
            keys[k.split('|', 1)[1]] = row
    if not keys:
        return
    try:
        for d in ds_tokens(chain, list(keys)):
            row = keys.get(d['ca'])
            if not row:
                continue
            real = (d.get('liq') or 0) >= 1000 or (d.get('liq') is None and (d.get('tx24') or 0) >= 30)
            if px and real and d.get('price') and d.get('mc') and row.get('price') and \
                    abs(d['price'] / row['price'] - 1) > 0.25:
                row['mc'] = d['price'] * (row['mc'] / row['price']) if row.get('mc') else d['mc']   # GT's supply, real price
                row['price'], row['px_src'] = d['price'], 'ds'
                row['peak'] = max(row.get('_po') or 0, row['mc']) or None   # the wrong price never becomes a peak
                if d.get('pool'):
                    row['pool'] = d['pool']
            elif px and real and d.get('price') and row.get('price'):
                row['px_src'] = 'ds'                   # checked against the real pool: within 25%
                if d.get('pool'):
                    row['pool'] = d['pool']            # candles come from the most liquid pool
            if chain not in LIQ_ZERO_UNKNOWN or not (row.get('liq') is None or row['liq'] < 1000):
                continue
            if d.get('liq') is not None and d['liq'] >= 1000:
                row['liq'] = d['liq']
                if row['liq'] > (row.get('liq_max') or 0):
                    row['liq_max'], row['liq_max_mc'] = int(row['liq']), int(row['mc']) if row.get('mc') else None
            elif d.get('liq') is None and (d.get('tx24') or 0) >= 30 and (d.get('vol24') or 0) >= 3000:
                row['liq'] = None
            if (d.get('vol24') or 0) > (row.get('vol24') or 0):
                row['vol24'] = d['vol24']
    except Exception as e:
        ERRORS.append(f'ds liquidity {chain}: {type(e).__name__}')


LIQ_ZERO_UNKNOWN = {'Robinhood', 'Ink', 'XLayer'}   # Ink / X Layer: Uniswap v4 pools (hookit.fun) report no reserve   # chains where GT's total_reserve_in_usd is 0.0 for live pools (Dec 24 check)


def liq_zero_unknown(chain, row):
    """GT's 0.0 reserve means "unknown" only for a pool that really trades: $1K+ volume, and a market cap not
    1000x+ that volume (a fake market cap with $0 behind it stays $0, so fast.py and the alerts still block it).
    Market cap alone is no evidence: anyone can print a $10M market cap with nothing behind it."""
    vol, mc = row.get('vol24') or 0, row.get('mc') or 0
    return row.get('liq') == 0 and chain in LIQ_ZERO_UNKNOWN and vol >= 1000 and mc <= 1000 * vol
RUG_S = 3600                        # liquidity pulled this soon after launch: an instant rug (a real scam signal)


def liq_track(row, old):
    """Keep the best liquidity a token ever showed us (and its market cap then), so a coin that pumped and later
    died is judged on how it looked when our teams bought it, not on its dead pool now. Flags an instant rug:
    liquidity of $10K+ pulled to under a tenth within an hour of launch."""
    liq, lm = row.get('liq'), old.get('liq_max') or 0
    if liq is not None and liq >= 1000 and liq > lm:
        row['liq_max'], row['liq_max_mc'] = int(liq), int(row['mc']) if row.get('mc') else None
    created = row.get('created')
    if not row.get('rug') and lm >= 10_000 and liq is not None and liq < 0.1 * lm and created \
            and 0 <= time.time() - created <= RUG_S:
        row['rug'] = int(time.time())


def token_state(info):
    """fresh / running / fading / older, so the page can push already-dumped tokens out of the way."""
    mc, peak, created = info.get('mc'), info.get('peak'), info.get('created')
    ch1, ch6, ch24 = info.get('ch1'), info.get('ch6'), info.get('ch24')
    age_h = (NOW - created) / 3600 if created else None
    if (ch6 is not None and ch6 <= -35) or (ch24 is not None and ch24 <= -60) or (peak and mc and mc < 0.4 * peak):
        return 'fading', age_h
    if age_h is not None and age_h <= 6:
        return 'fresh', age_h                     # Dec 31: fresh = 6 h, as everywhere else (was 24 h)
    if (ch1 or 0) >= 10 or (ch6 or 0) >= 25:
        return 'running', age_h
    return 'older', age_h


def token_extra(info):
    state, age_h = token_state(info)
    return dict(state=state, age_h=round(age_h, 1) if age_h is not None else None, created=info.get('created'),
                ch1=info.get('ch1'), ch6=info.get('ch6'), ch24=info.get('ch24'), vol24=info.get('vol24'),
                peak=info.get('peak'))


# ---------------------------------------------------------------- is this a real, tradable coin?
SAFE_TTL = 6 * 3600
RISK_TOK = {}           # 'chain|ca' -> reasons found this pass (KOL dump ring active, insiders dumping sent tokens)
_BLOCK = {'t': 0, 'coins': {}}


def blocked_coins():
    """docs/blocked.json: coins blocked after a manual audit ('chain|ca' -> reason). Re-read every 5 min so the fast
    watcher picks up new blocks without a restart. A blocked coin never raises an alert (Dec 29 audit)."""
    if time.time() - _BLOCK['t'] > 300:
        _BLOCK['t'] = time.time()
        try:
            with open(os.path.join(ROOT, 'docs', 'blocked.json')) as f:
                _BLOCK['coins'] = (json.load(f) or {}).get('coins') or {}
        except Exception:
            pass
    return _BLOCK['coins']
WARN_TOK = {}           # 'chain|ca' -> softer warnings shown on the token (a flagged team is buying it)
SAFE_CALLS = [0]


def safety(chain, ca, st, budget=14):
    """Holder spread and sell checks from GeckoTerminal's token info, cached for 6 hours per token."""
    sc = st.setdefault('safe', {})
    key = f'{chain}|{ca}'
    row = sc.get(key)
    if row and NOW - row.get('at', 0) < SAFE_TTL:
        return row
    if SAFE_CALLS[0] >= budget or left() < 30:
        return row
    SAFE_CALLS[0] += 1
    r = GT.get(f'/networks/{GT_NET[chain]}/tokens/{ca}/info')
    a = ((r or {}).get('data') or {}).get('attributes') or {}
    if not a:
        return row
    h = a.get('holders') or {}
    dist = h.get('distribution_percentage') or {}
    row = dict(at=NOW, holders=h.get('count'), top10=_f(dist.get('top_10')), honeypot=a.get('is_honeypot'),
               mint=bool(a.get('mint_authority')) and a.get('mint_authority') not in ('no', 'renounced'),
               freeze=bool(a.get('freeze_authority')) and a.get('freeze_authority') not in ('no', 'renounced'),
               gt_score=_f(a.get('gt_score')))
    sc[key] = row
    return row


def tradable(info, sf, strict=True, key=None):
    """(ok, reasons). Fails closed only on hard evidence; unknown holder data is not a pass for buy signals."""
    why = []
    liq, mc = info.get('liq'), info.get('mc')
    if liq is None:
        if strict:
            why.append('liquidity unknown')
    elif liq < 10_000:
        why.append('liquidity under $10K')
    elif mc and mc > 40 * liq:
        why.append('market cap far above liquidity')
    vol, ch = info.get('vol24'), str(key or '').split('|', 1)[0]
    if liq and mc and mc >= FAKE_NOLIQ_MC and mc > FAKE_MC_X * liq \
            and (vol is None or vol * FAKE_THIN_VOL < mc or (liq >= 10_000 and ch not in LIQ_ZERO_UNKNOWN)):
        # audit 26: a $100K+ market cap on 150x+ its liquidity and little trading is printed, also when liquidity
        # is under $10K (BSC SKYAI copies: a $2.9B market cap on $0.00006 of liquidity and $160K of volume went out
        # as a mere "liquidity under $10K" warning). Small caps under $100K are never called fake by this ratio
        # (most coins start that small), nor are coins that really trade when liquidity is under $10K or on Robinhood
        # (GT shows live Robinhood pools at $0-5 of liquidity with 25%+ of their market cap traded a day).
        why.append(f'fake market cap: {mc / liq:.0f}x its liquidity')
    if key and blocked_coins().get(key):
        why.append('blocked after audit: ' + str(blocked_coins()[key])[:80])
    if key and RISK_TOK.get(key):              # .get: the fast watcher rebuilds RISK_TOK from another thread
        why.extend(RISK_TOK.get(key) or [])
    if key and '|' in key:
        cc = copycat(key.split('|', 1)[0], key.split('|', 1)[1], info)
        if cc:
            why.append(cc)
    if sf:
        if sf.get('honeypot') is True:
            why.append("honeypot: can't sell")
        if sf.get('holders') is not None and sf['holders'] < 100:
            why.append(f"only {sf['holders']} holders")
        if sf.get('top10') is not None and sf['top10'] > 75:
            why.append(f"top 10 wallets hold {sf['top10']:.0f}%")
        if sf.get('freeze'):
            why.append('creator can freeze wallets')
        if sf.get('mint'):
            why.append('creator can mint more')
    return (not why), why


def safe_book(frb, st, budget=24):
    """docs/data/safe.json: holders / top10 / honeypot for coins the site shows, from the 6h GeckoTerminal cache.
    The site hides a coin with under 50 holders or a honeypot flag (Dec 29 user: "check every coin"). Checking from
    the scanner means the page no longer waits on the browser's own rate-limited GeckoTerminal calls."""
    budget += SAFE_CALLS[0]                          # its own 24 calls on top of what this pass already used
    if frb:
        for r in (frb.get('live') or []) + (frb.get('hits') or []):
            if left() < 25:
                break
            if r.get('chain') in GT_NET and r.get('ca'):
                safety(r['chain'], r['ca'], st, budget=budget)
    out = {}
    for k, v in (st.get('safe') or {}).items():
        if NOW - (v.get('at') or 0) < 24 * 3600 and (v.get('holders') is not None or v.get('honeypot') is not None):
            out[k] = dict(n=v.get('holders'), hp=v.get('honeypot') is True, top10=v.get('top10'))
    save(os.path.join(OUT, 'safe.json'), dict(updated=NOW, coins=out))


def _stair_add(stair, ts, mc):
    """Staircase of suffix maxima [[ts, mc], ...] (ts up, mc down): the peak since T is the mc of the first point
    at or after T. Adding a newer sample drops every older point it beats."""
    while stair and stair[-1][1] <= mc:
        stair.pop()
    if not stair or stair[-1][0] < ts:
        stair.append([int(ts), round(mc)])


def _stair_thin(stair, step=1.02):
    """Fewer points, never losing the top: a point within 2% of the step before it extends that step forward
    (the peak since any time is then at most 2% high, never low)."""
    out = []
    for t, m in stair:
        if out and m * step >= out[-1][1]:
            out[-1][0] = t
        else:
            out.append([t, m])
    return out


def peak_since(st, key, ts):
    """Real peak market cap of a coin from ts to now (GeckoTerminal candles + live samples), or None."""
    for t, m in (((st.get('cpk') or {}).get(key) or {}).get('stair') or []):
        if t >= ts - 60:
            return m
    return None


def cpk_sample(st, tokens, want):
    """Every live price the scanner saw this pass (pool with real liquidity) goes into the coin's peak staircase."""
    cpk = st.setdefault('cpk', {})
    for k in want:
        tk = tokens.get(k) or {}
        mc, liq, ch = tk.get('mc'), tk.get('liq'), k.split('|', 1)[0]
        if ch in DS_CHAIN and tk.get('px_src') != 'ds':
            continue                                  # GeckoTerminal's token price can be a stale side pool (OKTO)
        if tk.get('at') == NOW and mc and not tk.get('nopool') and \
                ((liq and liq >= 1000 and mc <= 40 * liq) or (liq is None and ch in LIQ_ZERO_UNKNOWN and (tk.get('tx24') or 0) >= 30)):
            row = cpk.setdefault(k, dict(at=0, stair=[]))
            _stair_add(row['stair'], NOW, mc)
            if len(row['stair']) > 150:
                row['stair'] = _stair_thin(row['stair'])


WANT_TIER = {}
WANT_BASE = {}          # coin -> the base times the boards measure from (first buy, alert, signal)


def board_want():
    """{coin key: earliest base ts} for every coin on the fresh / alerts / hot / signals boards (last pass's files)."""
    want = {}
    WANT_TIER.clear()
    WANT_BASE.clear()

    def w(chain, ca, ts, tier=2):
        if chain and ca and ts and NOW - ts < 7 * 86400:
            k = f'{chain}|{ca}'
            want[k] = min(want.get(k) or ts, ts)
            WANT_TIER[k] = min(WANT_TIER.get(k, 9), tier)
            WANT_BASE.setdefault(k, set()).add(int(ts))
    fr = load(os.path.join(OUT, 'fresh.json'), {})
    for r in fr.get('live', []) + fr.get('hits', []):
        w(r.get('chain'), r.get('ca'), (r.get('first') or {}).get('ts'), 0)   # the fresh board's cards first
    for r in [r for r in fr.get('all', []) if r.get('health') in ('live', 'thin')]:
        w(r.get('chain'), r.get('ca'), (r.get('first') or {}).get('ts'), 1)   # dead / rugged / no-pool coins are hidden
    for r in load(os.path.join(OUT, 'alerts.json'), {}).get('rows', []):
        w(r.get('chain'), r.get('ca'), r.get('first_alert'))
    for r in load(os.path.join(OUT, 'hot.json'), {}).get('rows', [])[:200]:
        w(r.get('chain'), r.get('ca'), r.get('first_buy'))
        for t in (r.get('team_buys') or [])[:6]:
            w(r.get('chain'), r.get('ca'), t.get('ts'))
    for r in load(os.path.join(OUT, 'signals.json'), {}).get('rows', []):
        w(r.get('chain'), r.get('ca'), r.get('first_signal'))
    for t in load(os.path.join(OUT, 'watch.json'), {}).get('teams', []):
        for c in t.get('coins') or []:
            w(c.get('chain'), c.get('ca'), (c.get('first_buy') or {}).get('ts'))
    return want


CANDLE_CALLS = [0]


def cpeaks(st, tokens, want, budget=16, alive=None):
    """Dec 30 (user: "we want the peak real market cap of each coin, from the first buy to the peak, not where it is
    now"). Peaks used to be sampled once per pass (every ~9 min) and only from when the scanner first priced a coin,
    so a coin that ran and came back between two passes showed the wrong x. Now: the coin's 5-minute (and hourly,
    for buys older than 3 days) candles since our first buy, kept as a staircase of peaks, plus every live price
    the scanner sees. A candle only counts with real trading in it (>= $200), a one-trade wick is cut to 1.5x the
    candle's open/close, and on chains that report liquidity, nothing above 40x the most liquidity we saw counts.
    want: {key: earliest base ts}. Refetched every hour while young (under 2 days since the buy), else every 12 h.
    Runs in its own thread while the chains are scanned (GeckoTerminal is idle then), on copies merged after join."""
    cpk = st.setdefault('cpk', {})
    for k in [k for k, v in cpk.items() if NOW - (v.get('at') or 0) > 9 * 86400 and k not in want]:
        cpk.pop(k)
    cpk_sample(st, tokens, want)
    due = []
    for k, since in want.items():
        row = cpk.get(k) or {}
        young = NOW - since < 2 * 86400
        if NOW - (row.get('at') or 0) < ((1800 if NOW - since < 86400 else 3600) if young else 12 * 3600) or row.get('since', 1e12) <= since and row.get('dead'):
            continue
        tk = tokens.get(k) or {}
        if not tk.get('pool') or k.split('|', 1)[0] not in GT_NET:
            continue
        due.append((bool(row.get('at')), WANT_TIER.get(k, 2), -since, k, since))
    due.sort()
    done = 0
    t_end = time.time() + 40
    for _, _, _, k, since in due:
        if done >= budget or (alive() if alive else (left() >= 60 and time.time() <= t_end)) is False:
            break
        chain, ca = k.split('|', 1)
        tk = tokens.get(k) or {}
        old_row = cpk.get(k) or dict(at=0, stair=[])
        sup = (tk['mc'] / tk['price']) if tk.get('mc') and tk.get('price') else old_row.get('sup')
        if not sup:
            continue
        net, pool = GT_NET[chain], tk['pool']
        cl, ok = [], False
        for res, agg, lim, span in (('minute', 5, 1000, 300), ('hour', 1, 200, 3600)):
            if res == 'hour' and (NOW - since < 80 * 3600 or (alive and not alive())):
                break                                  # 1000 five-minute candles cover the last 83 hours
            r = GT.get(f'/networks/{net}/pools/{pool}/ohlcv/{res}?aggregate={agg}&limit={lim}&currency=usd&token={ca}',
                       max_wait=20)
            done += 1
            CANDLE_CALLS[0] += 1
            if not isinstance(r, dict):
                ok = False                             # 429 / timeout: not stamped, so the next pass retries
                break
            ok = True
            got = (((r.get('data') or {}).get('attributes') or {}).get('ohlcv_list') or [])
            lo = min([c[0] for c in cl] or [1e12])
            cl += [(c[0], c[1], c[2], c[4], c[5], span, c[3]) for c in got
                   if isinstance(c, list) and len(c) >= 6 and (res == 'minute' or c[0] + span <= lo)]
        if not ok:
            continue
        # Dec 30 (2028: a $925K run on the pump.fun curve before it moved to its pool): when the main pool's candles
        # start after our buy, the coin's other pools (its launch curve) are read too.
        if cl and min(c[0] for c in cl) > since + 900 and NOW - since < 80 * 3600 and done < budget - 2 \
                and not (alive and not alive()):
            r = GT.get(f'/networks/{net}/tokens/{ca}/pools?page=1', max_wait=20)
            done += 1
            CANDLE_CALLS[0] += 1
            others = [((x.get('attributes') or {}).get('address')) for x in ((r or {}).get('data') or [])] if isinstance(r, dict) else []
            for op in [x for x in others if x and x.lower() != str(pool).lower()][:2]:
                r2 = GT.get(f'/networks/{net}/pools/{op}/ohlcv/minute?aggregate=5&limit=1000&currency=usd&token={ca}', max_wait=20)
                done += 1
                CANDLE_CALLS[0] += 1
                got = (((r2 or {}).get('data') or {}).get('attributes') or {}).get('ohlcv_list') or [] if isinstance(r2, dict) else []
                cl += [(c[0], c[1], c[2], c[4], c[5], 300, c[3]) for c in got if isinstance(c, list) and len(c) >= 6]
        lm = max(tk.get('liq_max') or 0, tk.get('liq') or 0, (st.get('fresh_liqmax') or {}).get(k) or 0)
        cap = None if chain in LIQ_ZERO_UNKNOWN else (40 * lm if lm >= 1000 else 0)
        vmin = 300 if chain in LIQ_ZERO_UNKNOWN else 200   # no liquidity figure there: a little more real trading
        pts = []
        for t, o, h, c, v, span, _l in sorted(cl):
            if t + span <= since or (v or 0) < vmin or not h:
                continue                               # before our buy, or no real trading in the candle
            m = min(h, (1.5 if span <= 300 else 2.5) * max(o or 0, c or 0)) * sup   # an hour can hold a real 2x spike
            if t < since:
                m = (c or 0) * sup                     # the candle holding the buy: its high may be from before the buy
            if cap is not None and m > cap:
                continue                               # price on a pool too thin to be real
            pts.append((max(t, since), m))
        # the candles rebuild their own window: older points outside it are kept, a different pool starts over
        lo_t = min([t for t, *_ in cl] or [NOW])
        old = [] if old_row.get('pool') not in (None, pool) else \
            [tuple(x) for x in (old_row.get('stair') or []) if x[0] < lo_t or x[0] > (max([t for t, *_ in cl]) + 300 if cl else NOW)]
        stair = []
        for t, m in sorted(pts + old):
            _stair_add(stair, t, m)
        # Dec 30: the MC at each base time (buy / alert / signal) from the candle it falls in: [low, estimate, high].
        # A stored base outside that range was stamped minutes later (when the scanner priced it) and gets replaced.
        bases = dict(old_row.get('bases') or {})
        recent = [bt for bt in (WANT_BASE.get(k) or ()) if NOW - bt < 16 * 3600 and str(bt) not in (old_row.get('bases1') or {})]
        c1 = []
        if recent and done < budget and not (alive and not alive()):
            r1 = GT.get(f'/networks/{net}/pools/{pool}/ohlcv/minute?aggregate=1&limit=1000&currency=usd&token={ca}', max_wait=20)
            done += 1
            CANDLE_CALLS[0] += 1
            c1 = [(c[0], c[1], c[2], c[4], c[5], 60, c[3]) for c in ((((r1 or {}).get('data') or {}).get('attributes') or {}).get('ohlcv_list') or [])
                  if isinstance(c, list) and len(c) >= 6] if isinstance(r1, dict) else []
        b1 = dict(old_row.get('bases1') or {})
        for bt in sorted(WANT_BASE.get(k) or ()):
            cc = [x for x in cl + c1 if x[0] <= bt < x[0] + x[5]]
            if any(x[5] == 60 for x in cc):
                b1[str(bt)] = 1                        # measured on the minute candle: final
            if not cc:
                continue
            t0, o, h, c, v, span, lo = min(cc, key=lambda x: x[5])          # the finest candle holding that time
            est = o + (c - o) * (bt - t0) / span
            bases[str(bt)] = [round(lo * sup), round(min(max(est, lo), h) * sup), round(h * sup)]
        cpk[k] = dict(at=NOW, stair=_stair_thin(stair), sup=sup, pool=pool, bases=dict(list(bases.items())[-12:]),
                      bases1=dict(list(b1.items())[-12:]),
                      since=min(since, old_row.get('since') or since), dead=bool(tk.get('nopool')))   # one assignment
    st.setdefault('cpk_stat', {})['calls'] = done
    print(f'  candle peaks: {done} GeckoTerminal calls, {len(due)} due, {len(cpk)} coins tracked')


def base_mc(st, key, ts, stored):
    """The MC at a base time: the stored one, unless the candle at that time shows it is impossible (outside the
    candle's low-high, 10% slack); then the candle's estimate."""
    b = (((st.get('cpk') or {}).get(key) or {}).get('bases') or {}).get(str(int(ts or 0)))
    if not b or not stored:
        return stored
    lo, est, hi = b
    if not (0.9 * lo <= stored <= 1.1 * hi):
        return est
    if key.startswith('Solana|'):
        return stored                                  # Solana buys are priced from the trade itself: exact
    return est if hi > 1.5 * lo and not (0.6 * est <= stored <= 1.6 * est) else stored   # a launch candle spans 2-14K:
    # a value at its top, far from where the candle was at that minute, is the price minutes later


def add_real_peaks(st, frb, alerts, hrows, srows):
    """Real peak (peak_since) on every board row, from that board's own starting point (first buy / alert / signal)."""
    def pk(chain, ca, ts):
        return peak_since(st, f'{chain}|{ca}', ts) if chain and ca and ts else None

    def fixb(r, base_f, ts_v, holder=None):
        h = holder if holder is not None else r
        old = h.get(base_f)
        new = base_mc(st, f"{r.get('chain')}|{r.get('ca')}", ts_v, old)
        if new and old and new != old:
            h[base_f + '_scan'] = old                 # kept for reference: the late-stamped value
            h[base_f] = new
    ff = st.get('fresh_first') or {}
    vps = st.get('fresh_vpeak') or {}
    for r in (frb or {}).get('live', []) + (frb or {}).get('hits', []) + (frb or {}).get('all', []):
        f = r.get('first') or {}
        k = f"{r.get('chain')}|{r.get('ca')}"
        f0 = ff.get(k)
        if f0 and f0.get('ts') == f.get('ts') and f0.get('chk') == 'paid':
            continue                                  # checked against what the wallet paid: exact
        old = f.get('mc')
        fixb(r, 'mc', f.get('ts'), f)
        if f.get('mc') != old:
            if f0 and f0.get('ts') == f.get('ts'):
                f0['mc0'], f0['mc'], f0['chk'] = f0.get('mc0') or old, f['mc'], 'candle'   # kept for the next passes
            r['vpeak'] = round(max(vps.get(k) or 0, pk(r.get('chain'), r.get('ca'), f.get('ts')) or 0, f['mc']))
            if r.get('mc_now'):
                r['x'] = round(r['mc_now'] / f['mc'], 2) if 'x' in r else r.get('x')
    for r in alerts or []:
        fixb(r, 'mc_at_alert', r.get('first_alert'))
    for r in hrows or []:
        # Dec 30: "1st team buy" is the coin's first team buy, not the first one inside the hot window (OK宝藏: 13:48
        # in the window, 12:30 for real, so 2.0x shown for a 6.1x)
        f0 = ff.get(f"{r.get('chain')}|{r.get('ca')}")
        if f0 and f0.get('ts') and f0.get('mc') and r.get('first_buy') and f0['ts'] < r['first_buy']:
            r['first_buy_window'], r['mc_first_window'] = r['first_buy'], r.get('mc_first')
            r['first_buy'], r['mc_first'] = f0['ts'], f0['mc']
            # Dec 31: the drop-down of team buys starts with that real first buy too (安静的鹅: row said 1d ago at
            # $2.7K, drop-down only listed the teams of the last hours)
            tbs = r.setdefault('team_buys', [])
            t0 = next((t for t in tbs if t.get('g') == f0.get('g')), None)
            if t0 is None:
                tbs.insert(0, dict(g=f0.get('g') or '?', ts=f0['ts'], mc=round(f0['mc']), usd=round(f0.get('usd') or 0, 2),
                                   buys=1, w=1, sells=0, sold=0, last=f0['ts'], early=1))
            elif f0['ts'] < (t0.get('ts') or 9e18):
                t0['ts'], t0['mc'], t0['early'] = f0['ts'], round(f0['mc']), 1
            tbs.sort(key=lambda t: t.get('ts') or 9e18)
            del tbs[15:]
        fixb(r, 'mc_first', r.get('first_buy'))
        if r.get('mc_first') and r.get('mc_now'):
            r['change'] = round(r['mc_now'] / r['mc_first'] - 1, 4)
    for r in srows or []:
        fixb(r, 'mc_at_signal', r.get('first_signal'))
    for r in (frb or {}).get('live', []) + (frb or {}).get('hits', []) + (frb or {}).get('all', []):
        f = r.get('first') or {}
        p = pk(r.get('chain'), r.get('ca'), f.get('ts'))
        if p and f.get('mc'):
            r['vpeak'] = round(max(r.get('vpeak') or 0, p))
            r['peak_x'] = round(r['vpeak'] / f['mc'], 2)
            if 'hit' in r:
                r['hit'] = r['peak_x'] >= 5 or (r['vpeak'] >= 300_000 and r['peak_x'] >= 2)
    if frb:                                           # a coin that became a hit through its candles shows now
        seen, hits = set(), []
        bl = blocked_coins()
        for r in frb.get('hits', []) + frb.get('live', []):
            k = (r.get('chain'), r.get('ca'))
            ck = f'{k[0]}|{k[1]}'
            cp = peak_since(st, ck, (r.get('first') or {}).get('ts') or 0) if ((st.get('cpk') or {}).get(ck) or {}).get('at') else None
            if not cp or (r.get('vpeak') or 0) > 1.5 * cp:
                continue                              # Dec 30: a verified hit needs its peak confirmed by candles (LeCun 282x)
            if r.get('hit') and k not in seen and ck not in bl and r.get('health') not in ('rugged', 'no pool', 'dead', 'fake MC'):
                seen.add(k)
                hits.append(r)
        frb['hits'] = sorted(hits, key=lambda r: -(r.get('peak_x') or 0))[:60]
        frb.setdefault('counts', {})['hits'] = len(frb['hits'])
    for r in alerts or []:
        p = pk(r.get('chain'), r.get('ca'), r.get('first_alert'))
        if p:
            r['pk'] = round(p)
    for r in hrows or []:
        for t in r.get('team_buys') or []:            # each team's own buy: MC checked on its candle, peak since it
            ck = f"{r.get('chain')}|{r.get('ca')}"
            if t.get('mc'):
                nb = base_mc(st, ck, t['ts'], t['mc'])
                if nb and nb != t['mc']:
                    t['mc_scan'], t['mc'] = t['mc'], nb
            p = pk(r.get('chain'), r.get('ca'), t.get('ts'))
            if p:
                t['pk'] = round(p)
    for r in hrows or []:
        p = pk(r.get('chain'), r.get('ca'), r.get('first_buy'))
        if p:
            r['pk'] = round(p)
    for r in srows or []:
        p = pk(r.get('chain'), r.get('ca'), r.get('first_signal'))
        if p:
            r['pk'] = round(p)


# ---------------------------------------------------------------- real scam, or pumped and died?
# User rule (Dec 24): "just because a coin pumped fast and is now dead is the majority of how coins go, so don't rule
# them out, only real scam tokens". tradable() looks at the token NOW (right for a buy decision at buy / alert time);
# judge() is for anything shown later (hot board, discovery, old alerts and signals): it judges the token at the best
# moment we saw it, and only real scam signals count against it. A coin whose liquidity was fine once and is low now
# is 'died' (pumped then faded): shown as info, never as a scam.
LIQ_WHY = ('liquidity unknown', 'liquidity under $10K', 'market cap far above liquidity')
FAKE_MC_X = 40         # market cap over 40x the best liquidity we ever saw: a fake market cap (was 150x; Dec 29 QTC 128x)
RUG_WHY = 'liquidity pulled within an hour of launch (instant rug)'
FAKE_THIN_VOL = 20       # ... and under 1/20 of the market cap traded a day: thin enough to be printed
FAKE_NOLIQ_MC = 100_000  # liquidity unknown / $0: a market cap this big ...
FAKE_VOL_X = 1000        # ... over 1000x its 24 h volume is a fake market cap (live Robinhood pools: under 100x)


def liq_best(info):
    """(liquidity, market cap) at the token's best moment we saw (highest liquidity, at first sight or its peak)."""
    liq, mc = info.get('liq'), info.get('mc')
    lm = info.get('liq_max')
    if lm and (liq is None or lm > liq):
        return lm, info.get('liq_max_mc') or mc
    return liq, mc


def faded(info, ref_mc=None):
    """Pumped then died: liquidity is low now, but it was $10K+ once, or the market cap fell under 40% of its peak
    (or of ref_mc, the market cap when our teams bought / the alert fired)."""
    liq, mc = info.get('liq'), info.get('mc')
    if liq is None or not (liq < 10_000 or (mc and mc > 100 * liq)):
        return False
    hi = max(info.get('peak') or 0, ref_mc or 0)
    if hi and mc and mc >= 0.5 * hi:
        return False      # still near its high: a thin pool, not a dead coin (Dec 29: CLANK +279% was shown 'died')
    if (info.get('liq_max') or 0) >= 10_000:
        return True
    return bool(hi and (not mc or mc < 0.4 * hi))


REAL_SCAM = ('honeypot', 'creator can freeze', 'creator can mint', 'fake market cap', 'liquidity pulled', 'blocked after audit',
             'market cap far above liquidity')


def real_scam(w):
    """Dec 25 (user: "only real scam tokens"; "why would we miss small cap coins, most start off really small and
    go on to millions"): the only token problems that make it a scam. Small market cap, low or unknown liquidity,
    few holders, concentrated holders (every coin in its first minutes), a copycat name, dump-ring or flagged
    wallets in it are warnings shown next to the coin, never a reason to hide or drop it. The live data had a
    $6.5M SKYNET with $311K liquidity marked scam only because dump-ring wallets traded it."""
    w = str(w or '')
    if w == 'market cap far above liquidity':
        return False                     # judge() re-checks this with the token's best liquidity (150x rule)
    return w.startswith(REAL_SCAM)


def scam_reasons(why):
    """The real-scam part of tradable()'s reasons (the same hard blocks as fast.py's blockers()): honeypot, mint /
    freeze authority. Fake market cap and instant rugs are added by judge()."""
    return [w for w in why or [] if real_scam(w)]


def disc_view(r, info):
    """A discovery row as judge() input: its liquidity / market cap, plus the best liquidity the token cache saw."""
    v = dict(liq=r.get('liq'), mc=r.get('mc'), peak=r.get('ath'))
    for f in ('liq_max', 'liq_max_mc', 'rug'):
        if (info or {}).get(f) is not None:
            v[f] = info[f]
    if r.get('liq_ok') and not v.get('liq_max'):
        v['liq_max'] = 10_000                          # it passed the $10K check on an earlier pass
    return v


def judge(info, sf, key=None, strict=True, ref_mc=None):
    """(bad, why, fate) for a token shown after the fact. bad: real scam signals only (judged at the token's best
    moment, plus a fake market cap of 150x+ its best liquidity and an instant rug). why: every reason, bad first,
    for the page. fate: 'died' when it pumped and faded (not a scam), else None."""
    liq, mc = liq_best(info)
    ok, why = tradable(dict(info, liq=liq, mc=mc), sf, strict=strict, key=key)
    bad = scam_reasons(why)           # tradable() adds the 150x fake-market-cap rule ($100K+ market caps only)
    if not liq and (mc or 0) >= FAKE_NOLIQ_MC and info.get('vol24') is not None \
            and mc > FAKE_VOL_X * info['vol24'] and mc >= 0.4 * (info.get('peak') or 0) \
            and info.get('created') and NOW - info['created'] > 3600:
        # no liquidity ever seen (unknown or $0) and next to no trading for a market cap this size: a printed
        # market cap (e.g. a $64M "Solana Classic" with $0.10 of volume), not a coin that pumped and died
        bad.append('fake market cap: no liquidity seen and almost no trading')
    if info.get('rug'):
        bad.append(RUG_WHY)
    fate = 'died' if not info.get('rug') and faded(info, ref_mc) else None
    return bad, bad + [w for w in why if w not in bad], fate


# ---------------------------------------------------------------- alert quality (Dec 24 audit)
# 14 days of site alerts (7,380 rows, 4,288 tokens): 86% came from dump rings, auto-found crews and unproven teams.
# Auto-found crews alone made the worst ones: up to 10 "different" crews (one farm) buying serial copies of the same
# names (ANTS, MANDY, ...) on Robinhood at $35-55K; 91% of those died. Their copy-trade result was -100% while their
# peak-after-entry looked fine, so for auto-found crews only the copy record counts.
COPY_MIN_PEAK = 300_000        # an earlier token of the same name that reached this (and 3x this one) = copycat
TINY_MC = 30_000               # under this: pre-bonding / very first minutes; never a reason alone to drop a proven buy
SYM_BOOK = {}                  # (chain, normalised symbol) -> {ca: [created or first seen, peak mc]}


def norm_sym(s):
    return re.sub(r'[^0-9A-Z\u0080-\uffff]', '', html.unescape(str(s or '')).upper())


def sym_book(tokens, disc_rows=()):
    """Names of every token seen lately (token cache + discovery), for the copycat check in tradable()."""
    book = {}

    def add(chain, ca, sym, created, peak):
        s = norm_sym(sym)
        if len(s) < 2 or s in BASE_SYMBOLS or s == '?':
            return
        row = book.setdefault((chain, s), {}).setdefault(ca if chain == 'Solana' else ca.lower(), [created, peak or 0])
        if created and (not row[0] or created < row[0]):
            row[0] = created
        row[1] = max(row[1] or 0, peak or 0)
    for k, v in (tokens or {}).items():
        if '|' in k and isinstance(v, dict):
            # Dec 31: a peak only counts if real liquidity backed it (fake-MC copies "reached $3,338,633M")
            lm = v.get('liq_max') or 0
            pk = min(max(v.get('peak') or 0, v.get('mc') or 0), 40 * lm) if lm >= 8000 else 0
            add(k.split('|', 1)[0], k.split('|', 1)[1], v.get('sym'), v.get('created'), pk)
    for r in disc_rows or ():
        if r.get('chain') and r.get('ca'):
            lq = r.get('liq') or 0
            add(r['chain'], r['ca'], r.get('sym'), r.get('created'),
                min(max(r.get('ath') or 0, r.get('mc') or 0), 40 * lq) if lq >= 8000 else 0)
    SYM_BOOK.clear()
    SYM_BOOK.update(book)


def copycat(chain, ca, info):
    """'copycat ...' when an EARLIER token on the same chain with the same name ran far bigger, or the name was
    already used by 2+ other recent tokens (serial relaunches). None otherwise. The original is never flagged:
    a token only counts against this one if it was created before it."""
    s = norm_sym((info or {}).get('sym'))
    if len(s) < 2 or s in BASE_SYMBOLS or not SYM_BOOK:
        return None
    if not (info or {}).get('created'):
        return None                              # age unknown: it may be the original, so never call it a copy
    me = ca if chain == 'Solana' else ca.lower()
    mc, created = (info or {}).get('mc') or 0, (info or {}).get('created')
    if mc >= 5_000_000:
        return None                              # big on its own: whatever came first, this is the one people trade
    big, others, top = 0, 0, 0
    for c, (cr, pk) in list((SYM_BOOK.get((chain, s)) or {}).items()):
        if c == me or not cr or (created and cr >= created):
            continue
        if (pk or 0) >= max(COPY_MIN_PEAK, 3 * mc):
            big = max(big, pk)                   # any age: a new "PEPE" at $40K next to the real one
        if created and NOW - cr <= 7 * 86400:
            others += 1                          # serial relaunches of one name (only when we know this one's age)
            top = max(top, pk or 0)
    if big:
        return f'copycat: an earlier {s} reached ${big / 1e6:.1f}M' if big >= 1e6 else \
            f'copycat: an earlier {s} reached ${big / 1e3:.0f}K'
    if others >= 2 and mc < 2 * top:             # one that clearly outran the earlier ones is the narrative's winner
        return f'copycat: name used by {others} earlier tokens this week'
    return None


def copy_ok(c):
    """Live copy-trade record (buy with the team, sell when it sells) is not losing."""
    return bool(c) and (c.get('n') or 0) >= 5 and (c.get('med') or 0) >= 0 and (c.get('mean') or 0) >= 0


def live_poor(lv):
    """Dec 24 (user: scams still shown): a team whose own LIVE record says following it loses. 20+ judged buys where
    under 15% ever doubled after a follower could get in, unless copying it still wins often (40%+ wins, mean > 0).
    Returns a short reason, or '' when the record is fine or too thin to judge."""
    p, c = (lv or {}).get('peak') or {}, (lv or {}).get('copy') or {}
    n = p.get('n') or 0
    if n < 20 or (p.get('x2') or 0) >= 0.15:
        return ''
    if (c.get('win') or 0) >= 0.4 and (c.get('mean') or 0) > 0:
        return ''
    return (f"live record poor: only {round((p.get('x2') or 0) * 100)}% of its last {n} buys doubled after you could "
            f"get in, copying won {round((c.get('win') or 0) * 100)}% of the time")


def alert_teams(groups, good_ids, live=None):
    """Teams whose buys may raise an alert or a phone push: proven + unflagged (good_ids), never a ring or KOL, and
    an auto-found crew only once its live copy-trade record is not losing. live: id -> previous groups.json row."""
    out = set()
    for g in groups:
        if g['id'] not in good_ids or g.get('flag') or g.get('kind') in ('ring', 'kol'):
            continue
        lv = (live or {}).get(g['id']) or {}
        if lv.get('flag'):
            continue                             # flagged live last pass (dumps tokens it never bought)
        if live_poor(lv) and (g['id'] not in STARS_WIN):
            continue                             # Dec 24: its live buys rarely double and copying it loses
        if g.get('kind') == 'auto' and not copy_ok(lv.get('copy') or g.get('copy')):
            continue
        out.add(g['id'])
    return out


def team_clusters(gids, gwal, bought=None):
    """Independent operators among teams: teams that share any wallet (in their member lists or in this token's
    buys) are one operator. Auto-found crews are mined from the same tokens, so they count as one together."""
    cl = []                                      # [set(team ids), set(wallets)]
    for g in gids:
        ws = set(gwal.get(g) or ()) | set((bought or {}).get(g) or ())
        if g.startswith('AUTO:'):
            ws.add('*auto*')
        hit = [c for c in cl if c[1] & ws]
        if hit:
            for c in hit[1:]:
                hit[0][0] |= c[0]
                hit[0][1] |= c[1]
                cl.remove(c)
            hit[0][0].add(g)
            hit[0][1] |= ws
        else:
            cl.append([{g}, ws])
    return cl


def alert_level(why, sf, mc):
    """'alert' (clean), or 'warning' (proven team, but the token fails a scam / dump-ring check). Plus soft notes."""
    notes = []
    if mc and mc < TINY_MC:
        notes.append(f'tiny market cap (under ${TINY_MC // 1000}K): very early or pre-bonding')
    if not sf:
        notes.append('holder / honeypot check not done yet')
    hard = [w for w in why or [] if real_scam(w)]  # Dec 25: only real scams make an alert a warning
    notes = [w for w in why or [] if w not in hard] + notes
    return ('warning' if hard else 'alert'), notes


def _kind(w):
    return re.sub(r'\d[\d,.]*', '#', str(w))


ALERT_SETTLE_S = 900    # an alert's verdict follows the token for its first 15 min (holder checks come back), then is frozen


def alert_verdict(a, info, sf, k, settle=ALERT_SETTLE_S, t_key='first_alert'):
    """tradable / risk / fate for an alert (or signal) row. The verdict is the one at alert time, kept in the row
    ('frz': ok, why, liquidity and market cap then), and only a real scam signal seen later downgrades it (sticky).
    A coin that pumped and died after the alert stays a clean alert, with fate 'died'. Rows from before the freeze
    are judged on the token's best moment we saw. Robinhood 'liquidity unknown' does not count (as in fast.py)."""
    def rh(why):
        return [w for w in why if not (w == 'liquidity unknown' and a.get('chain') in LIQ_ZERO_UNKNOWN)]
    bad, jwhy, fate = judge(info, sf, key=k, ref_mc=a.get('mc_at_alert') or a.get('mc_at_signal'))
    frz = a.get('frz') if isinstance(a.get('frz'), dict) else None
    unknown = frz is not None and 'liquidity unknown' in frz.get('why', []) and info.get('liq') is not None
    if NOW - (a.get(t_key) or NOW) < settle or unknown:
        # at alert time: the token as it is now (once liquidity was unknown then: the best look we have since)
        liq, mc = liq_best(info) if unknown else (info.get('liq'), info.get('mc'))
        if frz and not unknown and frz.get('liq') is not None and (liq is None or frz['liq'] > liq):
            liq, mc = frz['liq'], frz.get('mc') or mc   # liquidity seen at the alert: a dump minutes later is not "thin"
        ok, why = tradable(dict(info, liq=liq, mc=mc), sf, key=k)
        why = rh(why)
        frz = dict(ok=not why, why=why[:8], liq=liq, mc=mc, at=NOW,
                   bad=list((frz or {}).get('bad') or []))
    elif frz is None:                                           # older row from before the freeze
        why = rh([w for w in jwhy if not (fate and w in LIQ_WHY)])
        liq, mc = liq_best(info)
        frz = dict(ok=not why, why=why[:8], liq=liq, mc=mc, at=NOW, bad=[], est=1)
    # a real scam signal seen later sticks; compared without its numbers ("fake market cap: 812x", "top 10 wallets
    # hold 93%" change every pass), so each kind is kept once instead of a new copy every pass
    have = {_kind(w) for w in frz['why'] + (frz.get('bad') or [])}
    later = [w for w in bad if _kind(w) not in have]
    frz['bad'] = ((frz.get('bad') or []) + later)[:8]
    why = frz['why'] + frz['bad']
    return dict(tradable=not why, risk=why, fate=fate, frz=frz, liq_at_alert=frz.get('liq'))


QUALITY_ORDER = {'proven': 0, 'unproven': 1, 'warning': 2, 'scam': 3}


def hot_quality(h, ok, alert_ids, gflag, warn_tok=None):
    """Hot-board label: 'proven' (an alert-grade team bought, token passes the checks), 'unproven' (only crews
    without a track record), 'warning' (a dump ring or flagged team is in it), 'scam' (fails the scam checks)."""
    warn = list(warn_tok or [])
    bad = [gflag[g] for g in h['groups'] if g in gflag]
    rings = [g for g in bad if g.get('kind') == 'ring']
    if rings and not any(w.startswith('dump-ring') for w in warn):
        warn.append(f"dump-ring wallets bought it ({rings[0].get('name') or rings[0]['id']})")
    if any(g.get('kind') != 'ring' for g in bad) and not any(w.startswith('flagged team') for w in warn):
        b = next(g for g in bad if g.get('kind') != 'ring')
        warn.append(f"flagged team bought it ({b.get('nick') or b['id']}: {b.get('flag')})")
    proven = bool(alert_ids & h['groups'])
    if not proven:
        warn.append('no proven team in it: only unproven or auto-found crews')
    if not ok:
        return 'scam', warn
    return ('proven' if proven else 'unproven'), warn  # Dec 25: rings / flagged teams are warnings on the card


def _f(x):
    try:
        return float(x) if x is not None else None
    except Exception:
        return None


# ---------------------------------------------------------------- EVM
def topic(addr):
    return '0x' + '0' * 24 + addr.lower()[2:]


def scan_evm(chain, cfg, wallets, st, newmoves, contracts=None):
    if not wallets:
        return
    if contracts is not None and not contracts:
        ERRORS.append(f'{chain}: no candidate contracts this pass')
        return                  # never move the cursor past blocks we did not look at
    rpc = RPC(chain, cfg['rpcs'], gap=0.12)
    cur = st.setdefault('evm', {}).setdefault(chain, {})
    try:
        head = int(rpc.call('eth_blockNumber', []), 16)
    except Exception as e:
        ERRORS.append(f'{chain}: no RPC ({str(e)[:80]})')
        return
    start = cur.get('last', head - cfg['back']) + 1
    # never fall more than ~3 h behind; skip ahead instead of crawling forever. Base cannot keep up with its blocks
    # at all (it sat at the 3 h limit, skipping blocks every pass), so it keeps a 1 h limit: the same number of
    # blocks per pass, but buys found 1 h late instead of 3 h, and priced closer to the market cap they were made at
    max_lag = int(cfg.get('max_lag_s', 10800) / cfg['block_s'])
    if head - start > max_lag:
        # Jump to a quarter of the limit behind the head (at least one window), not to the limit itself: sitting
        # right at the limit meant the start moved every pass, so a window spread over several passes could never
        # finish. The jump is persisted at once: BSC logged the same 1.16M-block skip every pass for days, because
        # the cursor only moved when a whole window had finished.
        jump = max(cfg['max_range'], max_lag // 4)
        ERRORS.append(f'{chain}: skipped {head - jump - start} blocks after an outage')
        start = head - jump
        cur['last'] = start - 1
        cur.pop('part', None)
    if start > head:
        return
    wl = sorted(wallets)
    wset = set(wl)
    tops = [topic(w) for w in wl]
    groups_of = 60     # addresses per OR-filter
    n_w = len(tops)
    fp = f'{len(wl)}:{zlib.crc32(",".join(wl).encode()) & 0xffffffff}'
    rng = cur.get('range', cfg['max_range'])
    logs = []
    b = start
    # A window costs the same number of calls whatever its size (wallet groups x contract chunks), and on BSC / Base
    # one window took longer than the chain's share of the pass, so the cursor sat still for days (BSC) or an hour
    # (Base) while every pass threw its half-done window away. Now a window is resumable: progress is kept in
    # cur['part'] as the index (and address) of the first wallet of the sorted list not yet scanned, and the next pass
    # carries on from there. And a chain whose share was used up before it got here (the wide scan, the contract
    # list) still gets ~25 s, eating at most 20 s into the end-of-pass reserve.
    t_end = min(time.time() + 100, SLICE[0])                               # this chain's share of the pass
    t_end = max(t_end, min(time.time() + 25, T0 + RUN_BUDGET - SCAN_RESERVE + 20))
    part = cur.get('part') if isinstance(cur.get('part'), dict) else None
    if part and not (part.get('b') == start and isinstance(part.get('e'), int) and part['e'] >= start
                     and isinstance(part.get('wi'), int)):
        part = None                                  # cursor moved (or an unknown shape): start the window again
    if part and part.get('fp') != fp:
        # The watch list changed since (auto-found crews come and go: on BSC one wallet flipped in and out every
        # pass or two). Carry on from the first wallet not done yet, found by address in the new sorted list, so
        # the window is not thrown away again (a new wallet sorted before it misses this one window only).
        part = dict(part, fp=fp, wi=bisect.bisect_left(wl, part['w']) if part.get('w') else n_w)
    if part and not 0 <= part['wi'] <= n_w:
        part = None
    while b <= head and time.time() < t_end and left() > SCAN_RESERVE / 2:
        if part and part['b'] == b:
            e, wi = part['e'], part['wi']
        else:
            e, wi = min(head, b + rng - 1), 0
        part = dict(b=b, e=e, wi=wi, w=wl[wi] if wi < n_w else None, fp=fp,
                    err=(part or {}).get('err', 0) if part and part['b'] == b else 0)
        shrink = False
        while wi < n_w and time.time() < t_end and left() > SCAN_RESERVE / 2:
            g = tops[wi:wi + groups_of]
            try:
                got = []
                for flt in ([TRANSFER, None, g], [TRANSFER, g]):
                    q = {'fromBlock': hex(b), 'toBlock': hex(e), 'topics': flt}
                    if contracts is None:
                        got += rpc.call('eth_getLogs', [q]) or []
                    else:
                        for j in range(0, len(contracts), 10):
                            got += rpc.call('eth_getLogs', [dict(q, address=contracts[j:j + 10])]) or []
                logs += got
                wi = min(n_w, wi + groups_of)
                part.update(wi=wi, w=wl[wi] if wi < n_w else None, err=0)
            except Exception as ex:
                msg = str(ex).lower()
                if rng > 20 and e - b + 1 > 20 and any(x in msg for x in ('range', 'too many', 'exceed', 'large',
                                                                          'limit', 'results')):
                    rng = max(20, min(rng, e - b + 1) // 4)
                    shrink = True                    # same window start, smaller window, all wallets again
                    break
                part['err'] = part.get('err', 0) + 1
                ERRORS.append(f'{chain} getLogs: {str(ex)[:100]}')
                if part['err'] >= 3:                 # one wallet group failing pass after pass must not pin the cursor
                    ERRORS.append(f'{chain}: gave up on wallets {wi + 1}-{min(n_w, wi + groups_of)}/{n_w} '
                                  f'for blocks {b}-{e}')
                    wi = min(n_w, wi + groups_of)
                    part.update(wi=wi, w=wl[wi] if wi < n_w else None, err=0)
                    continue
                break
        if shrink:
            part = None
            continue
        if wi >= n_w:                                # window done: move the cursor
            cur['last'] = e
            b = e + 1
            part = None
            if rng < cfg['max_range']:
                rng = min(cfg['max_range'], rng * 2)
            continue
        break                                        # out of time or an error: keep the progress for next pass
    if part and part['b'] == b and b <= head:
        cur['part'] = part
    else:
        cur.pop('part', None)
    cur['range'] = rng
    cur['head'] = head
    cur['at'] = NOW
    _evm_moves(chain, cfg, rpc, logs, wset, newmoves)


def scan_evm_wide(chain, cfg, wallets, st, newmoves):
    """Every token a watched wallet receives, with no contract list: small block windows on public endpoints
    that allow wallet-only log filters. This is what catches a team buying a brand-new launch on BSC / Base."""
    if not wallets or not cfg.get('wide'):
        return
    rpc = RPC(chain + ' wide', cfg['wide'], gap=0.25)
    cur = st.setdefault('evm', {}).setdefault(chain, {})
    try:
        head = int(rpc.call('eth_blockNumber', []), 16)
    except Exception as e:
        ERRORS.append(f'{chain} wide: no RPC ({str(e)[:60]})')
        return
    start = cur.get('wlast', head - int(600 / cfg['block_s'])) + 1
    max_lag = int(2400 / cfg['block_s'])              # a buy more than ~40 min old is not worth chasing
    if head - start > max_lag:
        start = head - max_lag
    wl = sorted(wallets)
    wset = set(wl)
    tops = [topic(w) for w in wl]
    step = cfg.get('wide_range', 50)
    logs, fails, tc = [], 0, 200
    cur.pop('wtc', None)                             # learned per run, never persisted
    b = start
    t_end = time.time() + max(12, 0.45 * (SLICE[0] - time.time()))        # wide scan: under half the chain's share
    while b <= head and left() > SCAN_RESERVE / 2 and time.time() < t_end and fails < 4:
        e = min(head, b + step - 1)
        try:
            got = []
            try:
                for i in range(0, len(tops), tc):
                    got += rpc.call('eth_getLogs', [{'fromBlock': hex(b), 'toBlock': hex(e),
                                                     'topics': [TRANSFER, None, tops[i:i + tc]]}]) or []
            except Exception as ex2:
                m2 = str(ex2).lower()
                if tc > 10 and any(x in m2 for x in ('topic', 'address', 'search position', 'or-filter')):
                    tc = 10                              # this endpoint set wants small filters
                    continue
                raise
            logs += got
            cur['wlast'] = e
            b = e + 1
        except Exception as ex:
            m3 = re.search(r'latest (\d+) blocks', str(ex))
            if m3 and b < head - int(m3.group(1)) + 5:    # endpoint only keeps recent blocks: the live watcher
                b = head - int(m3.group(1)) + 5           # covers the gap, so start where it can still answer
                cur['wlast'] = b - 1
                continue
            fails += 1
            if fails == 1:
                ERRORS.append(f'{chain} wide getLogs: {str(ex)[:90]}')
            time.sleep(1.5)
    cur['wide_behind_s'] = int((head - cur.get('wlast', head)) * cfg['block_s'])
    _evm_moves(chain, cfg, rpc, logs, wset, newmoves)


def _evm_moves(chain, cfg, rpc, logs, wset, newmoves):
    if not logs:
        return
    # timestamps: interpolate between the first and last block we fetched
    blocks = sorted({int(l['blockNumber'], 16) for l in logs})
    try:
        t_lo = int(rpc.call('eth_getBlockByNumber', [hex(blocks[0]), False])['timestamp'], 16)
        t_hi = int(rpc.call('eth_getBlockByNumber', [hex(blocks[-1]), False])['timestamp'], 16)
    except Exception:
        t_hi = NOW
        t_lo = NOW - int((blocks[-1] - blocks[0]) * cfg['block_s'])
    span = max(1, blocks[-1] - blocks[0])
    seen = set()
    agg = {}
    for l in logs:
        if len(l.get('topics', [])) != 3:
            continue            # ERC-721 (4 topics) or malformed
        key = (l['transactionHash'], l.get('logIndex'))
        if key in seen:
            continue
        seen.add(key)
        frm = '0x' + l['topics'][1][-40:]
        to = '0x' + l['topics'][2][-40:]
        bn = int(l['blockNumber'], 16)
        ts = int(t_lo + (bn - blocks[0]) * (t_hi - t_lo) / span)
        try:
            raw = int(l.get('data') or '0x0', 16)
        except Exception:
            raw = 0
        tok = l['address'].lower()
        if frm in wset and to in wset:
            side, w = 'internal', to
        elif to in wset:
            side, w = 'buy', to
        elif frm in wset:
            side, w = 'sell', frm
        else:
            continue
        k = (l['transactionHash'], w, tok, side)       # split routes / tax tokens: add the legs together
        if k in agg:
            agg[k]['raw'] = str(int(agg[k]['raw']) + raw)
        else:
            agg[k] = dict(chain=chain, wallet=w, ts=ts, side=side, ca=tok, raw=str(raw),
                          tx=l['transactionHash'], cp=frm if side == 'buy' else to)
    newmoves.extend(agg.values())


def pick_rotating(tiers, n, cur, key):
    """Pick at most n wallets from tiers (lists, most important first) without starving anyone: a tier that does
    not fit in whole is walked round in sorted order from a cursor kept in cur[key][tier], so over a few passes
    every wallet gets its turn (a plain sorted(...)[:n] only ever reached the same alphabetically-first wallets).
    Later tiers keep a small reserve (a tenth of n each) so a big important tier cannot shut them out for good."""
    curs = cur.get(key)
    if not isinstance(curs, dict):
        curs = cur[key] = {}
    seen, tiers = set(), [sorted(set(t)) for t in tiers]
    clean = []
    for t in tiers:                                   # a wallet counts in its most important tier only
        clean.append([w for w in t if w not in seen])
        seen.update(t)
    out = []
    for i, t in enumerate(clean):
        room = n - len(out) - sum(min(len(u), max(1, n // 10)) for u in clean[i + 1:])
        room = max(0, min(len(t), room if i < len(clean) - 1 else n - len(out)))
        if room >= len(t):
            out += t
            continue
        if room <= 0:
            continue
        c = curs.get(str(i)) if isinstance(curs.get(str(i)), str) else ''
        j = next((k for k, w in enumerate(t) if w > c), 0)
        take = (t[j:] + t[:j])[:room]
        curs[str(i)] = take[-1]
        out += take
    return out


# ---------------------------------------------------------------- Blockscout (per wallet, no key)
BLOCKSCOUT = {'Ethereum': 'https://eth.blockscout.com'}
BS_BONUS = (6 * 3600, 2 * 3600, 0)      # proven, other teams, rings: how much sooner each comes round again


def blockscout_order(tiers, scanned):
    """least recently scanned first, with proven teams and then other teams coming round sooner than rings"""
    order, seen = [], set()
    for i, t in enumerate(tiers):
        for w in t:
            if w not in seen:
                seen.add(w)
                order.append((scanned.get(w, 0) - BS_BONUS[min(i, len(BS_BONUS) - 1)], w))
    order.sort()
    return [w for _, w in order]


def scan_blockscout(chain, wallets, st, newmoves, tiers=None):
    host = BLOCKSCOUT[chain]
    cur = st.setdefault('bs', {}).setdefault(chain, {})
    last = cur.setdefault('last', {})
    scanned = cur.get('scanned')                     # wallet -> when we last asked Blockscout about it
    if not isinstance(scanned, dict):
        scanned = cur['scanned'] = {}
    wset = set(wallets)
    done = fails = 0
    t_end = min(time.time() + 100, SLICE[0])
    for w in blockscout_order([[x for x in t if x in wset] for t in (tiers or [])] + [sorted(wset)], scanned):
        if left() < SCAN_RESERVE / 2 or time.time() > t_end or fails >= 5:
            break
        try:
            try:
                r = http(f'{host}/api/v2/addresses/{w}/token-transfers?type=ERC-20', timeout=20)
            except urllib.error.HTTPError as e1:
                if e1.code != 429:
                    raise
                time.sleep(5)
                r = http(f'{host}/api/v2/addresses/{w}/token-transfers?type=ERC-20', timeout=20)
        except Exception as e:
            fails += 1
            if fails == 1:
                ERRORS.append(f'{chain} blockscout: {getattr(e, "code", type(e).__name__)}')
            if getattr(e, 'code', None) in (401, 403):
                break                                # blocked for this runner: no use asking 4 more times
            time.sleep(1)
            continue
        done += 1
        scanned[w] = NOW
        # a wallet's turn now comes round every few passes: look back at most 6 h (as the Solana scan does), since
        # older buys would be priced at today's market cap
        since = max(last.get(w, NOW - 3 * 3600), NOW - 6 * 3600)
        newest = since
        agg = {}
        for it in (r or {}).get('items', []):
            try:
                ts = int(dt.datetime.fromisoformat(it['timestamp'].replace('Z', '+00:00')).timestamp())
            except Exception:
                continue
            if ts <= since:
                continue
            newest = max(newest, ts)
            frm = ((it.get('from') or {}).get('hash') or '').lower()
            to = ((it.get('to') or {}).get('hash') or '').lower()
            t = it.get('token') or {}
            tok = (t.get('address') or t.get('address_hash') or '').lower()
            raw = (it.get('total') or {}).get('value') or '0'
            if frm in wset and to in wset:
                side, ww = 'internal', to
            elif to == w:
                side, ww = 'buy', w
            elif frm == w:
                side, ww = 'sell', w
            else:
                continue
            tx = it.get('transaction_hash') or it.get('tx_hash') or ''
            k = (tx, ww, tok, side)
            try:
                rv = int(raw)
            except Exception:
                rv = 0
            if k in agg:
                agg[k]['raw'] = str(int(agg[k]['raw']) + rv)
            else:
                agg[k] = dict(chain=chain, wallet=ww, ts=ts, side=side, ca=tok, raw=str(rv), tx=tx)
        newmoves.extend(agg.values())
        last[w] = newest
        time.sleep(1.0)
    for w in [x for x in scanned if x not in wset]:
        scanned.pop(w)
    for w in [x for x in last if x not in wset]:
        last.pop(w)
    cur['covered'] = done
    cur['of'] = len(wallets)
    cur['ever'] = len(scanned)                       # wallets scanned at least once (should climb to 'of')
    cur['at'] = NOW


def bsc_contracts(st, moves, chain='BSC'):
    """BSC public nodes only answer log queries scoped to token contracts, so watch trending and new
    BSC tokens plus every token our teams touched in the last 7 days."""
    cas = []
    n = GT_NET[chain]
    # main thread, inside this chain's share of the pass: GT waits (429 holds) must not eat the time the log scan
    # needs (the Dec 24 health check found BSC / Base wallet scans starved behind them). Each list waits at most
    # 4 s for a slot and all of them together get 15 s; whatever is not fetched comes from last pass's list.
    t_end = time.time() + 15
    for path in (f'/networks/{n}/trending_pools?duration=5m&page=1', f'/networks/{n}/new_pools?page=1',
                 f'/networks/{n}/trending_pools?duration=1h&page=1', f'/networks/{n}/new_pools?page=2',
                 f'/networks/{n}/trending_pools?duration=6h&page=1', f'/networks/{n}/new_pools?page=3'):
        if left() < 200 or time.time() > t_end:
            break
        r = GT.get(path, max_wait=4)
        SIDE_LISTS.append((chain, r))              # the same lists feed discovery and mining (no second call)
        for p in (r or {}).get('data', []):
            base = (p.get('relationships', {}).get('base_token', {}).get('data', {}) or {}).get('id', '')
            if base:
                cas.append(base.split('_', 1)[-1].lower())
    key = f'{chain.lower()}_contracts'
    fresh = list(dict.fromkeys(c for c in cas if c.startswith('0x')))[:60]
    moved = list(dict.fromkeys(m['ca'] for m in sorted(moves, key=lambda m: -m['ts']) if m['chain'] == chain))
    cas = list(dict.fromkeys(fresh + moved[:40] + st.get(key, [])))[:120]
    st[key] = cas
    return cas


# ---------------------------------------------------------------- Solana
def _sol_parse(w, s, tx, wset, newmoves):
    """One Solana transaction -> buy / sell / internal moves for wallet w."""
    m = tx['meta']
    ts = tx.get('blockTime') or s.get('blockTime') or NOW
    own = {}                             # (owner, mint) -> balance change, for every watched owner
    for sgn, arr in ((-1, m.get('preTokenBalances') or []), (1, m.get('postTokenBalances') or [])):
        for b in arr:
            o = b.get('owner')
            if o in wset:
                amt = _f((b.get('uiTokenAmount') or {}).get('uiAmountString')) or 0.0
                own[(o, b['mint'])] = own.get((o, b['mint']), 0.0) + sgn * amt
    d = {mint: v for (o, mint), v in own.items() if o == w}
    sol_delta = 0.0
    try:
        keys = [k['pubkey'] if isinstance(k, dict) else k for k in tx['transaction']['message']['accountKeys']]
        i = keys.index(w)
        sol_delta = (m['postBalances'][i] - m['preBalances'][i]) / 1e9
    except Exception:
        pass
    picks = [k for k, v in d.items() if k not in SOL_BASE_MINTS and abs(v) > 1e-12]
    one = len(picks) == 1                # only value a plain one-token swap
    base_sol = sol_delta + d.get(WSOL, 0.0)
    base_usd = sum(d.get(k, 0.0) for k in STABLES)
    for mint in picks:
        delta = d[mint]
        opp = any(o != w and mm == mint and v * delta < 0 for (o, mm), v in own.items())
        side = 'internal' if opp else ('buy' if delta > 0 else 'sell')
        newmoves.append(dict(chain='Solana', wallet=w, ts=ts, side=side, ca=mint, amount=abs(delta),
                             sol=base_sol if one else 0.0, stable=base_usd if one else 0.0,
                             tx=s['signature']))


def _sol_pool(jobs, fn, deadline):
    """Run fn(rpc, job) over jobs with one worker per public endpoint (each has its own rate limit)."""
    import threading
    q = list(jobs)
    lock = threading.Lock()
    fails = [0]

    def worker(url, gap):
        rpc = RPC('Solana', [url], gap=gap)
        while True:
            if left() < 75 or time.time() > deadline or fails[0] > 80:
                return
            with lock:
                if not q:
                    return
                job = q.pop(0)
            try:
                fn(rpc, job)
            except Exception as e:
                with lock:
                    fails[0] += 1
                    if fails[0] in (1, 10):
                        ERRORS.append(f'Solana {url.split("/")[2][:20]}: {str(e)[:70]}')
                time.sleep(1.0)
    ts = [threading.Thread(target=worker, args=(u, g), daemon=True) for u, g in SOL_RPCS_GAP]
    for t in ts:
        t.start()
    for t in ts:
        t.join(max(1, deadline - time.time() + 20))
    return q                                           # jobs not reached this pass


def scan_solana(wallets, st, newmoves, priority=(), deadline=None):
    """Freshness first. Step 1: list the latest signatures of every watched wallet (proven ones first), spread
    over several public endpoints at once. Step 2: open the new transactions newest-first until time runs out.
    A busy bot wallet only gets its newest few looked at: an hours-late trade is no use to anyone following."""
    if not wallets:
        return
    deadline = deadline or (time.time() + left())
    cur = st.setdefault('sol', {})
    cur.pop('last', None)                              # old single-bookmark format
    seen = cur.setdefault('seen', {})                  # wallet -> recent signatures already handled
    wset = set(wallets)
    pri = [w for w in sorted(set(priority)) if w in wset]
    rest = sorted(wset - set(pri))
    pos = cur.get('pos', 0) % max(1, len(rest))
    order = pri + rest[pos:] + rest[:pos]
    lists = {}

    def get_sigs(rpc, w):
        lists[w] = rpc.call('getSignaturesForAddress', [w, {'limit': 25}], tries=2) or []
    left_over = _sol_pool(order, get_sigs, time.time() + 0.45 * max(30, deadline - time.time()))
    listed = [w for w in order if w in lists]
    jobs, busy = [], 0
    for w in listed:
        sigs = lists[w]
        have = set(seen.get(w) or [])
        first = not have
        fresh = [s for s in sigs if s['signature'] not in have and not s.get('err')
                 and (s.get('blockTime') or NOW) >= NOW - 6 * 3600]
        if first:
            fresh = [s for s in fresh if (s.get('blockTime') or 0) >= NOW - 1800]
        if len(fresh) >= 25:
            busy += 1
            fresh = fresh[:8]                          # bot-like wallet: newest few only
        done = [s['signature'] for s in sigs if s not in fresh]
        seen[w] = (done + list(have))[:80]
        jobs += [(s.get('blockTime') or NOW, w, s) for s in fresh]
    jobs.sort(key=lambda j: -j[0])                     # newest first

    def get_tx(rpc, job):
        _, w, s = job
        try:
            tx = rpc.call('getTransaction', [s['signature'], {'encoding': 'jsonParsed',
                                                             'maxSupportedTransactionVersion': 0}], tries=2)
        except RuntimeError as e:
            if '-32015' in str(e):                    # a transaction format we cannot read: skip it for good
                seen[w] = [s['signature']] + (seen.get(w) or [])[:79]
                return
            raise
        if tx and tx.get('meta'):
            _sol_parse(w, s, tx, wset, newmoves)
            seen[w] = [s['signature']] + (seen.get(w) or [])[:79]
    not_done = _sol_pool(jobs, get_tx, deadline)
    rest_done = sum(1 for w in listed if w not in pri)
    cur['pos'] = (pos + rest_done) % max(1, len(rest))
    cur.update(covered=len(listed), of=len(order), txs=len(jobs) - len(not_done), tx_left=len(not_done),
               busy=busy, at=NOW)
    for w in list(seen):
        if w not in wset:
            seen.pop(w)


# ---------------------------------------------------------------- discovery
# GeckoTerminal lists, in rotation order per chain. The two hottest lists (new pools page 1, trending 5m page 1)
# come round every third slot; deeper pages and the 24h tx-count / volume rankings fill the others, so a runner
# that only shows on page 2-3, or only in the tx-count ranking, is still seen within a few passes.
_HOT = ['new_pools?page=1', 'trending_pools?duration=5m&page=1']
_DEEP = ['trending_pools?duration=1h&page=1', 'new_pools?page=2', 'trending_pools?duration=5m&page=2',
         'trending_pools?duration=6h&page=1', 'pools?sort=h24_tx_count_desc&page=1', 'new_pools?page=3',
         'trending_pools?duration=1h&page=2', 'trending_pools?duration=24h&page=1',
         'pools?sort=h24_volume_usd_desc&page=1', 'trending_pools?duration=6h&page=2',
         'trending_pools?duration=1h&page=3', 'pools?sort=h24_tx_count_desc&page=2',
         'trending_pools?duration=5m&page=3', 'trending_pools?duration=24h&page=2']
DISC_PATHS = []
for _i, _p in enumerate(_DEEP):
    if _i % 2 == 0:
        DISC_PATHS.append(_HOT[(_i // 2) % 2])
    DISC_PATHS.append(_p)
DISC_WEIGHT = {'Solana': 5, 'BSC': 3, 'Base': 3, 'Robinhood': 1, 'Ethereum': 1}   # share of list calls
DISC_WEIGHT.update({c: v['disc'] for c, v in NEW_CHAINS.items()})
DISC_MIN_MC = 500_000
DISC_MAX_AGE = 7 * 86400
CAND_MIN_MC = 30_000    # a token seen anywhere at $30K+ is tracked (cheap refreshes) until it crosses $500K or ages out
CAND_MAX_AGE = 48 * 3600
CAND_CAP = 2500
DSTATS = {}             # discovery / mining counters for this pass, written to meta.json


SLICE = [0.0]           # end time of the current chain's share of the pass
FRESH = []              # (chain, ca, pool, created, mc) seen this pass on GeckoTerminal's new / trending lists
SIDE_LISTS = []         # (chain, GT list response) fetched by other parts of the pass (BSC / Base contract lists)


def _stat(k, n=1):
    DSTATS[k] = DSTATS.get(k, 0) + n


def _iso(s):
    try:
        return int(dt.datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp())
    except Exception:
        return None


def _is_base(sym):
    s = (sym or '?').strip().upper()
    return s in BASE_SYMBOLS or 'USD' in s


def _gt_pool_row(chain, p):
    """One GeckoTerminal pool -> dict(ca, mc, created, pool, liq, sym, price) for its base token, or None."""
    if not isinstance(p, dict):
        return None
    a = p.get('attributes') or {}
    base = (((p.get('relationships') or {}).get('base_token') or {}).get('data') or {}).get('id') or ''
    ca = base.split('_', 1)[-1]
    if not ca:
        return None
    row = dict(ca=ca if chain == 'Solana' else ca.lower(),
               mc=_f(a.get('fdv_usd')) or _f(a.get('market_cap_usd')) or 0,
               created=_iso(a.get('pool_created_at') or ''), pool=a.get('address'),
               liq=_f(a.get('reserve_in_usd')), sym=html.unescape((a.get('name') or '?').split(' / ')[0].strip())[:24],
               price=_f(a.get('base_token_price_usd')))
    tx = (a.get('transactions') or {}).get('h24') or {}
    try:
        row['tx24'] = int(tx.get('buys') or 0) + int(tx.get('sells') or 0)
    except Exception:
        row['tx24'] = 0
    row['vol24'] = _f((a.get('volume_usd') or {}).get('h24')) or 0
    dex = str(((((p.get('relationships') or {}).get('dex') or {}).get('data') or {}).get('id')) or '')
    if row['liq'] is not None and row['liq'] < 1000 and (chain in LIQ_ZERO_UNKNOWN or 'v4' in dex) \
            and row['tx24'] >= 30 and row['vol24'] >= 3000:
        row['liq'] = None                         # trades for real; GeckoTerminal just cannot value the pool
    return row


def note_cand(cand, chain, x, src, now):
    """Track a token seen at $30K+ (any list, any source). Keeps the time and market cap of the first sighting."""
    key = f"{chain}|{x['ca']}"
    mc, cr = x.get('mc') or 0, x.get('created')
    c = cand.get(key)
    if c is None:
        if mc < CAND_MIN_MC or (cr and now - cr > CAND_MAX_AGE) or len(cand) >= CAND_CAP:
            return None
        if x.get('liq') is not None and x['liq'] < 3000:
            return None
        c = cand[key] = dict(ts0=now, mc0=round(mc), src=src, created=cr, pool=x.get('pool'), sym=x.get('sym'),
                             ath=0, ath_ts=now, at=0)
        _stat('cand_new')
    c['at'] = now
    if mc:
        c['mc'] = round(mc)
        if mc > (c.get('ath') or 0):
            c['ath'], c['ath_ts'] = round(mc), now
    for f in ('liq', 'price', 'sym'):
        if x.get(f):
            c[f] = x[f]
    if cr and (not c.get('created') or cr < c['created']):
        c['created'] = cr
    if x.get('pool') and (not c.get('pool') or (x.get('liq') or 0) > 2 * (c.get('liq') or 0)):
        c['pool'] = x['pool']
    return c


def promote(disc, cand, chain, x, now):
    """A token past $500K joins discovery. first_seen = when we first saw it past $500K; first_sight / _mc = when
    and at what market cap we first saw it at all (so 'found it too late' is measurable)."""
    mc = x.get('mc') or 0
    if mc < DISC_MIN_MC or mc > 2_000_000_000 or _is_base(x.get('sym')):
        return
    if x.get('created') and now - x['created'] > DISC_MAX_AGE:
        return
    key = f"{chain}|{x['ca']}"
    c = cand.get(key) or {}
    row = disc.get(key)
    if row is None:
        row = dict(chain=chain, ca=x['ca'], first_seen=now)
        _stat('promoted')
    if c and not row.get('first_sight'):
        row.update(first_sight=c.get('ts0'), first_sight_mc=c.get('mc0'), found_by=c.get('src'))
        c['promoted'] = c.get('promoted') or now
    row.update(sym=x.get('sym') or row.get('sym') or '?', mc=mc, ath=max(mc, row.get('ath') or 0), seen=NOW)
    if x.get('pool') and not row.get('pool'):
        row['pool'] = x['pool']
    if x.get('created') and not row.get('created'):
        row['created'] = x['created']
    disc[key] = row


def ingest(chain, rows, disc, cand, fresh, src, now):
    for x in rows:
        if not x or _is_base(x.get('sym')):
            continue
        mc, cr = x.get('mc') or 0, x.get('created')
        if cr and now - cr < 12 * 3600 and mc >= 20_000 and x.get('pool') and \
                ((x.get('liq') or 0) >= 5000 or (x.get('liq') is None and (x.get('tx24') or 0) >= 30)):
            fresh.append((chain, x['ca'], x['pool'], cr, mc))      # young pools with real money: mining candidates
        note_cand(cand, chain, x, src, now)
        promote(disc, cand, chain, x, now)


def _next_path(rot, chain):
    # quiet chains (Ink, X Layer): GT's 1h / 24h trending lists there are old coins, stables and xStocks; only new
    # pools, trending 6h and the 24h trade-count sort show young coins (OK生活 was #2 on trending 6h)
    paths = (NEW_CHAINS.get(chain) or {}).get('lists') or DISC_PATHS
    k = rot.get(chain, 0)
    rot[chain] = (k + 1) % len(paths)
    return paths[k % len(paths)]


def gt_list(chain, path, disc, cand, fresh):
    r = GT.get(f'/networks/{GT_NET[chain]}/{path}')
    data = (r or {}).get('data') if isinstance(r, dict) else None
    _stat('gt_lists')
    if not isinstance(data, list):
        return 0
    now = int(time.time())
    ingest(chain, [_gt_pool_row(chain, p) for p in data], disc, cand, fresh, 'gt:' + path.split('?')[0], now)
    return len(data)


def discover(chain, disc, st):
    """Before the chain scans: two GeckoTerminal lists for this chain from the rotation (the discovery worker
    goes on through the rest of the rotation while the chains are scanned)."""
    rot = st.setdefault('disc_rot2', {})
    cand = st.setdefault('cand', {})
    for _ in range(2):
        if left() < 60:
            return
        gt_list(chain, _next_path(rot, chain), disc, cand, FRESH)


# ---------------------------------------------------------------- DexScreener (free, no key; 60-300 calls/min)
# Not reachable from the dev container, so everything is defensive: 10 s timeouts, schema checks, and after three
# failures in a row it is switched off for the rest of the pass. Set DEXSCREENER=0 to switch it off entirely.
DS_CHAIN = {'Solana': 'solana', 'BSC': 'bsc', 'Base': 'base', 'Ethereum': 'ethereum'}
DS_CHAIN.update({c: v['ds'] for c, v in NEW_CHAINS.items() if v.get('ds')})
DS_CHAIN_R = {v: k for k, v in DS_CHAIN.items()}


class DS:
    base = 'https://api.dexscreener.com'
    gap = 0.4
    last = 0.0
    calls = 0
    fails = 0
    off = os.environ.get('DEXSCREENER', '1') == '0'
    _lock = threading.Lock()                       # Dec 30: the discovery worker calls it too

    @classmethod
    def ok(cls):
        return not cls.off and cls.fails < 3

    @classmethod
    def get(cls, path):
        if not cls.ok():
            return None
        with cls._lock:
            wait = cls.gap - (time.time() - cls.last)
            if wait > 0:
                time.sleep(wait)
            cls.last = time.time()
            cls.calls += 1
        try:
            r = http(cls.base + path, timeout=10)
            cls.fails = 0
            return r
        except urllib.error.HTTPError as e:
            cls.fails += 1
            if e.code == 429:
                time.sleep(3)
        except Exception:
            cls.fails += 1
        if not cls.ok():
            ERRORS.append(f'dexscreener off this pass ({path[:40]})')
        return None


def ds_seeds():
    """(chain, token) pairs from DexScreener's latest token profiles and boosts: fresh launches that are being
    promoted right now, often before they reach GeckoTerminal's trending lists."""
    out = []
    for path in ('/token-profiles/latest/v1', '/token-boosts/latest/v1', '/token-boosts/top/v1'):
        r = DS.get(path)
        if isinstance(r, dict):
            r = r.get('data') or r.get('pairs') or []
        if not isinstance(r, list):
            continue
        for x in r[:200]:
            if not isinstance(x, dict):
                continue
            chain = DS_CHAIN_R.get(str(x.get('chainId') or '').lower())
            ca = x.get('tokenAddress')
            if chain and isinstance(ca, str) and 20 <= len(ca) <= 64:
                out.append((chain, ca if chain == 'Solana' else ca.lower()))
    return list(dict.fromkeys(out))


def ds_tokens(chain, cas):
    """Best pair per token (most liquidity) from DexScreener /tokens/v1/{chain}/{up to 30 addresses}."""
    if chain not in DS_CHAIN or not cas:
        return []
    r = DS.get(f"/tokens/v1/{DS_CHAIN[chain]}/{','.join(cas[:30])}")
    if isinstance(r, dict):
        r = r.get('pairs')
    if not isinstance(r, list):
        return []
    want = set(cas)
    best, made = {}, {}
    for p in r:
        if not isinstance(p, dict):
            continue
        bt = p.get('baseToken') or {}
        ca = bt.get('address') if isinstance(bt, dict) else None
        if not isinstance(ca, str):
            continue
        ca = ca if chain == 'Solana' else ca.lower()
        if ca not in want:
            continue                               # the token is the quote side of this pair
        liq = _f((p.get('liquidity') or {}).get('usd')) if isinstance(p.get('liquidity'), dict) else None
        cr = p.get('pairCreatedAt')
        row = dict(ca=ca, mc=_f(p.get('fdv')) or _f(p.get('marketCap')) or 0, liq=liq,   # fdv: DS 'marketCap' on Base v4 coins counts ~1/4 of the supply (NEBULA)
                   created=int(cr / 1000) if isinstance(cr, (int, float)) and cr > 1e12 else None,
                   pool=p.get('pairAddress'), sym=html.unescape(str(bt.get('symbol') or '?'))[:24],
                   price=_f(p.get('priceUsd')))
        tx = p.get('txns') if isinstance(p.get('txns'), dict) else {}
        vo = p.get('volume') if isinstance(p.get('volume'), dict) else {}
        h24 = tx.get('h24') if isinstance(tx.get('h24'), dict) else {}
        h1 = tx.get('h1') if isinstance(tx.get('h1'), dict) else {}
        h6 = tx.get('h6') if isinstance(tx.get('h6'), dict) else None
        row['tx6'] = int((_f(h6.get('buys')) or 0) + (_f(h6.get('sells')) or 0)) if h6 is not None else None
        row.update(tx24=int((_f(h24.get('buys')) or 0) + (_f(h24.get('sells')) or 0)),
                   tx1h=int((_f(h1.get('buys')) or 0) + (_f(h1.get('sells')) or 0)),
                   sells24=int(_f(h24.get('sells')) or 0), vol24=_f(vo.get('h24')) or 0, vol1h=_f(vo.get('h1')) or 0)
        if row['created']:
            made[ca] = min(made.get(ca) or row['created'], row['created'])   # token age = its oldest pair
        def score(x):                              # Dec 30: a pool reporting < $1K liquidity never wins on volume
            lq = x.get('liq')                      # (stale / drained side pools: SORE, OKTO); v4 pools report none
            if lq is None and x.get('tx6') == 0:
                return 0                           # no liquidity figure, no trade in 6 h: a dead curve after migration
            return lq / 1e3 if lq is not None and lq < 1000 else (lq or 0) + ((x.get('vol24') or 0) / 1000 if lq is None else 0)
        if ca not in best or score(row) > score(best[ca]):
            best[ca] = row
    for ca, row in best.items():
        row['created'] = made.get(ca) or row['created']
    return list(best.values())


def gt_rows(chain, cas):
    """Same row shape as ds_tokens, from GeckoTerminal tokens/multi (30 per call): for chains DexScreener does not
    index (X Layer) and when DexScreener is off. Trades are summed over the token's top pools."""
    out = []
    if chain not in GT_NET or not cas:
        return out
    r = GT.get(f'/networks/{GT_NET[chain]}/tokens/multi/{",".join(cas[:30])}?include=top_pools')
    pools = {p.get('id'): p.get('attributes') or {} for p in (r or {}).get('included', []) if isinstance(p, dict)}
    for t in (r or {}).get('data', []) or []:
        if not isinstance(t, dict):
            continue
        a = t.get('attributes') or {}
        ca = a.get('address') or t.get('id', '').split('_', 1)[-1]
        ca = ca if chain == 'Solana' else ca.lower()
        tp = ((t.get('relationships') or {}).get('top_pools') or {}).get('data') or []
        made, best, tx24, tx1h, sells = [], None, 0, 0, 0
        for x in tp:
            pa = pools.get(x.get('id')) or {}
            c = _iso(pa.get('pool_created_at') or '')
            if c:
                made.append(c)
            h24 = (pa.get('transactions') or {}).get('h24') or {}
            h1 = (pa.get('transactions') or {}).get('h1') or {}
            tx24 += int(h24.get('buys') or 0) + int(h24.get('sells') or 0)
            tx1h += int(h1.get('buys') or 0) + int(h1.get('sells') or 0)
            sells += int(h24.get('sells') or 0)
            if best is None or (_f(pa.get('reserve_in_usd')) or 0) > (_f(best.get('reserve_in_usd')) or 0):
                best = pa
        liq = _f(a.get('total_reserve_in_usd'))
        vol24 = _f((a.get('volume_usd') or {}).get('h24')) or 0
        row = dict(ca=ca, mc=_f(a.get('fdv_usd')) or _f(a.get('market_cap_usd')) or 0, liq=liq,
                   created=min(made) if made else None, pool=(best or {}).get('address'),
                   sym=html.unescape(str(a.get('symbol') or '?'))[:24], price=_f(a.get('price_usd')),
                   vol24=vol24, vol1h=_f(((best or {}).get('volume_usd') or {}).get('h1')) or 0,
                   tx24=tx24, tx1h=tx1h, sells24=sells, src='gt')
        if chain in LIQ_ZERO_UNKNOWN and liq is not None and liq < 1000 and tx24 >= 30 and vol24 >= 3000:
            row['liq'] = None                  # v4 / hub-quoted pool GeckoTerminal cannot value: unknown, not $0
        out.append(row)
    return out


def market_rows(chain, cas):
    """(rows, authoritative). DexScreener first (no GT budget); GeckoTerminal for chains DexScreener does not index
    (X Layer) or when it is off. authoritative = the answering source indexes this chain, so a coin it did not return
    has no pool (only then may a coin be marked 'not trading')."""
    if chain in DS_CHAIN and DS.ok():
        rows = ds_tokens(chain, cas)
        if rows or DS.ok():
            return rows, True
    rows = gt_rows(chain, cas)
    return rows, bool(rows) and chain not in DS_CHAIN


def evm_backfill(chain, ca, created, wallets, st):
    """Every transfer of this token INTO a watched wallet since the token launched (getLogs with the token as
    address filter, so any block range is allowed). Resumes across passes; keeps each wallet's first receipt."""
    bf = st.setdefault('bf', {}).setdefault(f'{chain}|{ca}', {})
    if bf.get('v') != 3:
        bf.clear()
        bf['v'] = 3                                  # earlier entries used a token age that could be wrong
    if bf.get('done') or not wallets:
        return bf
    cfg = EVM[chain]
    rpc = RPC(chain, cfg['rpcs'], gap=0.12)
    try:
        head = int(rpc.call('eth_blockNumber', []), 16)
    except Exception:
        return bf
    floor = min(500, cfg['max_range'])               # X Layer nodes take 100 blocks per call at most
    if 'next' not in bf:
        age = max(NOW - (created or NOW), DISC_MAX_AGE)   # never trust a pool date alone: cover the full 7 days
        if cfg['max_range'] < 1000 and created:
            # 100-block chains: 7 days would be 6,000 calls. Only the first 6 h after launch count as FRESH, so
            # cover launch to launch + 6 h (and the 6 h before, in case the pool date is late): ~430 calls, resumable
            age = min(age, NOW - created + 6 * 3600)
        bf.update(next=max(0, head - int(age / cfg['block_s'] * 1.05) - 300), first={},
                  rng=100000 if chain == 'Robinhood' else cfg.get('bf_rng', 20000))
    wl = sorted(wallets)
    wset = set(wl)
    tops = [topic(w) for w in wl]
    t_end = time.time() + 20
    while bf['next'] <= head and time.time() < t_end and left() > 30:
        b = bf['next']
        e = min(head, b + bf['rng'] - 1)
        try:
            got = []
            for i in range(0, len(tops), 500):       # the token address filter lets one call carry every wallet
                got += rpc.call('eth_getLogs', [{'fromBlock': hex(b), 'toBlock': hex(e), 'address': ca,
                                                 'topics': [TRANSFER, None, tops[i:i + 500]]}]) or []
        except Exception as ex:
            msg = str(ex).lower()
            cap = re.search(r'only (\d+) are allowed|max(?:imum)? (?:block )?range[^0-9]*(\d+)|greater than (\d+)'
                            r'|limited to an? ([\d,]+)|over (\d+) blocks|(\d+) block', msg)
            if bf['rng'] > floor and any(x in msg for x in ('range', 'too many', 'exceed', 'large', 'limit', 'results',
                                                            'allowed', 'greater')):
                n = next((int(g.replace(',', '')) for g in (cap.groups() if cap else ()) if g), 0)
                if floor <= n < bf['rng']:
                    bf['rng'] = bf['cap'] = n          # the node told us its limit; remember it
                else:
                    bf['rng'] = max(floor, bf['rng'] // 4)
                continue
            ERRORS.append(f'{chain} backfill: {str(ex)[:80]}')
            break
        for l in got:
            t = l.get('topics') or []
            if len(t) != 3:
                continue
            frm, to = '0x' + t[1][-40:], '0x' + t[2][-40:]
            if frm in wset or to not in wset:
                continue                    # a team wallet passing tokens to its sibling is not a buy
            bn = int(l['blockNumber'], 16)
            prev = bf['first'].get(to)
            try:
                raw = int(l.get('data') or '0x0', 16)
            except Exception:
                raw = 0
            if not prev or bn < prev[0]:
                bf['first'][to] = [bn, l['transactionHash'], str(raw)]
            elif bn == prev[0] and l['transactionHash'] == prev[1]:
                prev[2] = str(int(prev[2]) + raw)      # split delivery in the same buy
        bf['next'] = e + 1
        bf['rng'] = min(bf['rng'] * 2, bf.get('cap') or (100_000 if chain == 'Robinhood' else cfg.get('bf_rng', 50_000)))
    if bf['next'] > head:
        bf['done'] = True
    tss = bf.setdefault('ts', {})
    for w, v in sorted(bf['first'].items(), key=lambda kv: kv[1][0])[:6]:
        if w not in tss and left() > 25:
            try:
                tss[w] = int(rpc.call('eth_getBlockByNumber', [hex(v[0]), False])['timestamp'], 16)
            except Exception:
                pass
    return bf


NATIVE_REF = {'BSC': ('BSC', '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c'),          # WBNB
              'Base': ('Ethereum', '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'),    # ETH (via mainnet WETH)
              'Ethereum': ('Ethereum', '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2'),
              'Robinhood': ('Ethereum', '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2')}
NATIVE_REF.update({c: v['native'] for c, v in NEW_CHAINS.items()})


def find_buy_tx(chain, ca, wallet, ts):
    """Dec 30: the tx of a wallet's buy around ts (older first buys were saved without it): the token's Transfer
    logs to that wallet within ~2 minutes of ts. Two block lookups to place ts, then getLogs in the chain's range."""
    cfg = EVM[chain]
    rpc = RPC(chain, cfg['rpcs'], gap=0.12)
    bs = cfg['block_s']
    head = int(rpc.call('eth_blockNumber', [], tries=2), 16)
    hb = rpc.call('eth_getBlockByNumber', [hex(head), False], tries=2) or {}
    est = head - int((int(hb.get('timestamp') or '0x0', 16) - ts) / bs)
    b = rpc.call('eth_getBlockByNumber', [hex(max(1, est)), False], tries=2) or {}
    if b.get('timestamp'):
        est += int((ts - int(b['timestamp'], 16)) / bs)
    span = max(int(120 / bs), 10)
    step = max(10, min(cfg.get('max_range', 1000), 1000))
    topic_to = '0x' + '0' * 24 + wallet[2:].lower()
    for a in range(est - span, est + span + 1, step):
        logs = rpc.call('eth_getLogs', [{'fromBlock': hex(a), 'toBlock': hex(min(est + span, a + step - 1)),
                                         'address': ca, 'topics': [TRANSFER, None, topic_to]}], tries=2) or []
        if logs:
            return logs[0].get('transactionHash')
    return None


def usd_paid(chain, tx, wallet, ca, tokens):
    """Dollars a wallet paid in one buy: native coin sent with the transaction, or other tokens it sent out."""
    rpc = RPC(chain, EVM[chain]['rpcs'], gap=0.12)
    t = rpc.call('eth_getTransactionByHash', [tx]) or {}
    native = int(t.get('value') or '0x0', 16) / 1e18
    if native > 0:
        rc, ra = NATIVE_REF[chain]
        token_info(rc, [ra], tokens)
        px = (tokens.get(f'{rc}|{ra}') or {}).get('price')
        return native * px if px else None
    rcpt = rpc.call('eth_getTransactionReceipt', [tx]) or {}
    outs = {}
    for l in rcpt.get('logs') or []:
        tp = l.get('topics') or []
        if len(tp) == 3 and tp[0] == TRANSFER and tp[1] == topic(wallet) and l['address'].lower() != ca:
            outs[l['address'].lower()] = outs.get(l['address'].lower(), 0) + int(l.get('data') or '0x0', 16)
    if not outs:
        return None
    token_info(chain, list(outs)[:3], tokens)
    usd = 0.0
    for a, raw in outs.items():
        i = tokens.get(f'{chain}|{a}') or {}
        if i.get('price') and i.get('dec') is not None:
            usd += raw / 10 ** int(i['dec']) * i['price']
    return usd or None


def price_at(candles, ts):
    """Close of the last 1-minute candle at or before ts (candles: [t, o, h, l, c, v])."""
    best = None
    for c in candles:
        if c[0] <= ts and (best is None or c[0] > best[0]):
            best = c
    if best is None:
        early = [c for c in candles if c[0] <= ts + 600]
        if early:
            best = min(early, key=lambda c: c[0])
            return best[1]
        return None
    return best[4]


def check_entry(r, first, st, tokens):
    """Market cap when the first team wallet bought, when our scanner would have seen it, and the best it
    reached afterwards: the honest answer to 'could we actually have bought this?'."""
    net = GT_NET[r['chain']]
    pool = r.get('pool')
    if not pool or not first:
        return
    fts, fw, seen_ts = first[0]['ts'], first[0]['wallet'], first[0].get('seen') or first[0]['ts'] + 420
    if r.get('entry_ts') == fts and (r.get('entry_mc') or NOW - (r.get('entry_try') or 0) < 1800):
        return                                       # done, or tried recently: do not burn API calls every pass
    r['entry_try'] = NOW
    m1 = GT.get(f'/networks/{net}/pools/{pool}/ohlcv/minute?aggregate=1&before_timestamp={int(seen_ts) + 600}'
                f'&limit=60&currency=usd&token={r["ca"]}')
    h1 = GT.get(f'/networks/{net}/pools/{pool}/ohlcv/hour?aggregate=1&limit=200&currency=usd&token={r["ca"]}')
    mins = ((m1 or {}).get('data', {}).get('attributes', {}) or {}).get('ohlcv_list') or []
    hours = ((h1 or {}).get('data', {}).get('attributes', {}) or {}).get('ohlcv_list') or []
    if not hours:
        return
    last_close = max(hours, key=lambda c: c[0])[4]
    supply = (r.get('mc') or 0) / last_close if last_close else None
    if not supply:
        return
    p_first, p_seen = price_at(mins, fts), price_at(mins, seen_ts)
    f0 = first[0]
    if not p_first and r['chain'] in EVM and f0.get('tx') and f0.get('raw') and left() > 30:
        info = tokens.get(f"{r['chain']}|{r['ca']}") or {}
        try:                                         # no candles that early (launchpad curve): price the buy itself
            paid = usd_paid(r['chain'], f0['tx'], f0['wallet'], r['ca'], tokens)
            amt = int(f0['raw']) / 10 ** int(info['dec']) if info.get('dec') is not None else 0
            if paid and amt:
                p_first = paid / amt
                if info.get('price') and info.get('mc'):
                    supply = info['mc'] / info['price']
                r['entry_from'] = 'buy'
        except Exception as e:
            ERRORS.append(f'entry price {r["chain"]}: {type(e).__name__}')
    if not p_seen:                                   # no minute candle then: first price the pool ever showed
        later = sorted(c for c in hours if c[0] >= fts - 3600)
        if later:
            p_seen, seen_ts = later[0][4], max(int(seen_ts), later[0][0])
            r['seen_from'] = 'first candle'
    peak_p = max([c[2] for c in hours if c[0] >= fts - 3600] or [0])
    top = max(r.get('ath') or 0, r.get('mc') or 0)

    def sane(v):                                     # reject numbers a bad candle or pool could produce
        return round(v) if v and top and top / 1e4 < v < top * 20 else None
    entry_mc = sane(p_first * supply if p_first else None)
    seen_mc = sane(p_seen * supply if p_seen else None)
    if entry_mc and seen_mc and seen_mc < entry_mc:
        seen_mc = entry_mc                           # a follower never gets in cheaper than the team did
    r.update(entry_ts=fts, entry_wallet=fw, entry_mc=entry_mc,
             seen_ts=int(seen_ts), seen_mc=seen_mc,
             peak_after=max(sane(peak_p * supply) or 0, r.get('peak_after') or 0, r.get('mc') or 0))


def verdict(r):
    seen, peak = r.get('seen_mc') or r.get('entry_mc'), r.get('peak_after')
    if not r.get('first_buys'):
        return 'none'
    if not seen or not peak:
        return 'unknown'
    room = peak / seen
    r['room'] = round(room, 2)
    return 'yes' if room >= 2 else 'some' if room >= 1.3 else 'late'


# ---------------------------------------------------------------- team labels
ADJ = ['Amber', 'Arctic', 'Ash', 'Azure', 'Black', 'Blaze', 'Bronze', 'Cedar', 'Chrome', 'Cobalt', 'Copper', 'Coral',
       'Crimson', 'Dawn', 'Dusk', 'Ember', 'Emerald', 'Frost', 'Ghost', 'Gold', 'Granite', 'Iron', 'Ivory', 'Jade',
       'Lunar', 'Midnight', 'Neon', 'Night', 'Obsidian', 'Onyx', 'Orchid', 'Phantom', 'Pine', 'Quartz', 'Rapid',
       'Raven', 'Ruby', 'Rust', 'Sable', 'Sage', 'Scarlet', 'Shadow', 'Silent', 'Silver', 'Slate', 'Solar', 'Steel',
       'Storm', 'Swift', 'Thunder', 'Tidal', 'Titan', 'Velvet', 'Violet', 'Wild', 'Winter', 'Zinc', 'Hollow', 'Echo']
NOUN = ['Badgers', 'Bears', 'Bees', 'Bulls', 'Cobras', 'Comets', 'Condors', 'Coyotes', 'Cranes', 'Crows', 'Dingos',
        'Eagles', 'Falcons', 'Foxes', 'Geckos', 'Hawks', 'Herons', 'Hornets', 'Hounds', 'Jackals', 'Jaguars', 'Kites',
        'Lions', 'Lynxes', 'Mantas', 'Marlins', 'Minks', 'Moths', 'Orcas', 'Otters', 'Owls', 'Panthers', 'Pumas',
        'Ravens', 'Rhinos', 'Sharks', 'Sparrows', 'Stags', 'Swifts', 'Tigers', 'Vipers', 'Wasps', 'Wolves', 'Wrens']
CHAIN_SHORT = {'Solana': 'SOL', 'Robinhood': 'RH', 'BSC': 'BSC', 'Base': 'BASE', 'Ethereum': 'ETH'}
CHAIN_SHORT.update({c: v['short'] for c, v in NEW_CHAINS.items()})


def team_style(g):
    """What kind of operation this is, in plain words, from how the research linked the wallets."""
    n, k = g['name'].lower(), g['kind']
    if k == 'copy':
        return 'Copy-trade picks', 'Hand-picked wallets that tested well when copied.'
    if k == 'deployer' or 'deployer' in n or 'launch' in n:
        return 'Launch team', 'Wallets tied to the token creator; they buy their own launches early.'
    if 'farm' in n or (n.startswith('funder ') and g['n'] >= 10):
        return 'Wallet farm', 'Many fresh wallets funded from one source, buying together to look like separate people.'
    if 'same-second' in n or 'same-block' in n:
        return 'Same-second snipers', 'Wallets that buy in the very same second, so one person or bot runs them.'
    if 'same-minute' in n:
        return 'Same-minute crew', 'Wallets that keep buying the same new tokens within a minute of each other.'
    if 'funder' in n:
        return 'One-funder crew', 'Wallets all funded by the same source wallet, trading the same tokens.'
    if k == 'cluster':
        return 'Linked cluster', 'Wallets linked by funding and timing that show up early together.'
    if k == 'solo' or g['n'] == 1:
        if 'insider' in n:
            return 'Solo insider', 'One wallet that keeps getting into winners before they pump.'
        return 'Smart early buyer', 'One wallet that is repeatedly early on tokens that go on to run.'
    return 'Insider team', 'Wallets linked together that keep getting in early on the same winners.'


def team_grade(g):
    w, f = g['winners'], g['failed']
    hit = w / (w + f) if (w + f) else 0
    if g['kind'] == 'copy':
        return 'Tested', hit
    if w >= 10 and hit >= 0.75:
        return 'Elite', hit
    if w >= 5 and hit >= 0.6:
        return 'Strong', hit
    if w >= 3:
        return 'Decent', hit
    return 'Unproven', hit


def label_groups(groups):
    used = set()
    for g in sorted(groups, key=lambda g: g['id']):
        h = zlib.crc32(g['id'].encode())
        while True:
            nick = f"{ADJ[h % len(ADJ)]} {NOUN[(h >> 12) % len(NOUN)]}"
            if (g['chain'], nick) not in used:
                break
            h = (h * 2654435761 + 1) & 0xffffffff
        used.add((g['chain'], nick))
        style, about = team_style(g)
        grade, hit = team_grade(g)
        g.update(nick=nick, style=style, about=about, grade=grade, hit=round(hit, 3),
                 label=f"{nick} · {style}", short=f"{nick} ({CHAIN_SHORT.get(g['chain'], g['chain'])})",
                 research_name=g['name'])
    return groups


# ---------------------------------------------------------------- phone alerts (ntfy.sh, free, no account)
GMGN_NET = {'Solana': 'sol', 'Robinhood': 'robinhood', 'BSC': 'bsc', 'Base': 'base', 'Ethereum': 'eth'}
GMGN_NET.update({c: v['gmgn'] for c, v in NEW_CHAINS.items()})


def _ntfy_seen(topic, hours=12):
    """Coins already pushed on the topic in the last 12 h (by the fast watcher or an earlier pass)."""
    seen = set()
    try:
        req = urllib.request.Request(f'https://ntfy.sh/{topic}/json?poll=1&since={hours}h', headers={'User-Agent': UA})
        with urllib.request.urlopen(req, timeout=10) as r:
            for line in r.read().decode('utf-8', 'replace').splitlines():
                try:
                    parts = str(json.loads(line).get('click') or '').split('/')
                    if len(parts) >= 6 and parts[4] == 'token':
                        seen.add(parts[5].lower())
                except Exception:
                    continue
    except Exception as e:
        ERRORS.append(f'ntfy history: {type(e).__name__}')
    return seen


def notify(rows, gmap):
    topic = os.environ.get('NTFY_TOPIC', 'insider-live-49ab55a62a52').strip()
    seen = None
    for r in rows:
        if r.get('notified') or not topic:
            continue
        if NOW - r['first_signal'] > 1800:
            r['notified'] = True             # too old to be useful on a phone
            continue
        if (r.get('age_at_signal_h') or 0) > 72:
            r['notified'] = True             # Dec 25 (user): fresh launches only, no pushes for coins over 3 days old
            continue
        if seen is None:
            seen = _ntfy_seen(topic)
        if str(r['ca']).lower() in seen:
            r['notified'] = True             # Dec 25 (user): first buy only: this coin was already pushed
            continue
        names = ', '.join(gmap[g].get('nick', g) + (' *' if gmap[g].get('legit') else '') for g in r['teams'][:3] if g in gmap)
        age = r.get('age_at_signal_h') or 0
        age_txt = f"{int(age * 60)}m old" if age < 1 else f"{age:.0f}h old"
        mc = r.get('mc_at_signal') or 0
        body = (f"{r['n_teams']} proven team(s), {r['n_wallets']} wallet(s) bought ${r['buy_usd']:,.0f} "
                f"in {r['sym']} on {r['chain']} ({age_txt}, MC ${mc:,.0f}). {names}"
                + (f". A wallet woke up after {r['woke']} days" if r.get('woke') else ''))
        fresh = age <= 6 and (not mc or mc <= 1_000_000)      # Dec 26 (user) rules: same as the fast watcher
        if not fresh:
            body = f"LATE: coin {age_txt}, MC ${mc:,.0f}. Not an early entry, don't chase. " + body
        payload = dict(topic=topic, title=('🆕 FRESH LAUNCH ' if fresh else '🟥 LATE ') + f"BUY SIGNAL {r['sym']} ({r['chain']})",
                       message=body, tags=['rotating_light'], priority=4 if fresh else 2,
                       click=f"https://gmgn.ai/{GMGN_NET.get(r['chain'], r['chain'])}/token/{r['ca']}")
        try:                                  # JSON body: emoji / Chinese names are fine, unlike HTTP headers
            req = urllib.request.Request('https://ntfy.sh/', data=json.dumps(payload).encode('utf-8'),
                                         headers={'Content-Type': 'application/json', 'User-Agent': UA})
            urllib.request.urlopen(req, timeout=10).read()
            r['notified'] = True              # only once it really went out; otherwise retried next pass
        except Exception as e:
            ERRORS.append(f'ntfy: {type(e).__name__}')


# ---------------------------------------------------------------- exchanges, bots and bridges: never team wallets
# Free public lists, refreshed once a day: Etherscan's label cloud via dawsbot/eth-labels (MIT) and Dune Spellbook's
# exchange lists (EVM + Solana). A wallet on these lists is an exchange hot wallet, MEV bot, router or bridge: being
# funded by it, or buying alongside it, says nothing about who owns a wallet, so it never joins a team or a ring.
INFRA = {}              # address (0x lower-cased) -> 'Binance 14 (exchange)'
INFRA_SKIPPED = []      # (group id, wallet, what it is) dropped this pass
INFRA_SRC = [
    ('ethlabels', 'https://raw.githubusercontent.com/dawsbot/eth-labels/v1/data/csv/accounts.csv'),
    ('dune_evm', 'https://raw.githubusercontent.com/duneanalytics/spellbook/main/dbt_subprojects/hourly_spellbook/'
                 'models/_sector/cex/addresses/chains/cex_evms_addresses.sql'),
    ('dune_sol', 'https://raw.githubusercontent.com/duneanalytics/spellbook/main/dbt_subprojects/hourly_spellbook/'
                 'models/_sector/cex/addresses/chains/solana/cex_solana_addresses.sql'),
]
INFRA_KIND = [('exploit', 'hacker'), ('exploiter', 'hacker'), ('hack', 'hacker'), ('pegged', 'token'),
              ('mev-bot', 'MEV bot'), ('erc-4337-bundler', 'bundler'), ('bridge', 'bridge'), ('router', 'router'),
              ('aggregator', 'router'), ('exchange', 'exchange'), ('binance', 'exchange'), ('coinbase', 'exchange'),
              ('kraken', 'exchange'), ('okx', 'exchange'), ('okex', 'exchange'), ('kucoin', 'exchange'), ('bybit', 'exchange'),
              ('gate', 'exchange'), ('mexc', 'exchange'), ('bitget', 'exchange'), ('htx', 'exchange'), ('huobi', 'exchange'),
              ('crypto-com', 'exchange'), ('bitfinex', 'exchange'), ('gemini', 'exchange'), ('bitstamp', 'exchange'),
              ('deribit', 'exchange'), ('bilaxy', 'exchange'), ('bithumb', 'exchange'), ('upbit', 'exchange'),
              ('poloniex', 'exchange'), ('hitbtc', 'exchange'), ('bitmart', 'exchange'), ('lbank', 'exchange')]


def _infra_parse(kind, text):
    out = {}
    if kind == 'ethlabels':
        import csv, io
        for r in csv.DictReader(io.StringIO(text)):
            lab = (r.get('label') or '').lower()
            what = next((v for k, v in INFRA_KIND if re.search(r'(^|-)' + re.escape(k) + r'(-|$)', lab)), None)
            if what == 'exchange' and lab.endswith('-exchange') and lab != 'exchange':
                what = 'DEX'                          # pharaoh-exchange, canary-exchange ...: protocols, not CEXs
            if what and (r.get('address') or '').startswith('0x'):
                out[r['address'].lower()] = f"{(r.get('nameTag') or r['label']).strip()} ({what})"
    elif kind == 'dune_evm':
        for a, n, dn in re.findall(r"\(\s*(0x[0-9a-fA-F]{40})\s*,\s*'([^']*)'\s*,\s*'([^']*)'", text):
            out[a.lower()] = f'{dn} (exchange)'
    elif kind == 'dune_sol':
        for a, n, dn in re.findall(r"\(\s*'solana'\s*,\s*'([1-9A-HJ-NP-Za-km-z]{32,44})'\s*,\s*'([^']*)'\s*,\s*'([^']*)'", text):
            out[a] = f'{dn} (exchange)'
    return out


def load_infra():
    """Cached in /tmp for a day (outside the repo, so it never bloats the data commits)."""
    if INFRA:
        return INFRA
    path = '/tmp/insider_infra.json'
    c = load(path, {})
    if c.get('at', 0) < time.time() - 86400 or len(c.get('m', {})) < 1000:
        m = {}
        for kind, url in INFRA_SRC:
            try:
                req = urllib.request.Request(url, headers={'User-Agent': UA})
                with urllib.request.urlopen(req, timeout=60) as r:
                    m.update(_infra_parse(kind, r.read().decode('utf-8', 'replace')))
            except Exception as e:
                ERRORS.append(f'exchange list {kind}: {type(e).__name__} {str(e)[:60]}')
        if len(m) >= 1000:
            c = {'at': time.time(), 'm': m}
            try:
                save(path, c)
            except Exception:
                pass
    INFRA.update(c.get('m', {}))
    return INFRA


def infra_of(w):
    return INFRA.get(w.lower() if w.startswith('0x') else w)


# ---------------------------------------------------------------- seed
ROLE = {'l': 'leader', 'm': 'member', 'f': 'funder', 's': 'solo', 'd': 'deployer', 'p': 'pre-pump buyer'}


def load_seed():
    """data/seed.txt: id, chain, kind, tier, name, winners, failed, profit, last_ts, wallets ("addr:r addr:r ...")."""
    groups, watch = [], {}
    try:
        load_infra()
    except Exception as e:
        ERRORS.append(f'exchange list: {type(e).__name__} {str(e)[:60]}')
    with open(os.path.join(DATA, 'seed.txt'), encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('\n').split('|')
            if len(p) < 10 or p[0].startswith('#'):
                continue
            gid, chain = p[0], p[1]
            ws = []
            for tok in p[9].split():
                w, _, r = tok.partition(':')
                if chain != 'Solana':
                    w = w.lower()
                if infra_of(w):
                    INFRA_SKIPPED.append((gid, w, infra_of(w)))
                    continue
                ws.append(dict(w=w, role=ROLE.get(r, r)))
                watch.setdefault(chain, {}).setdefault(w, [])
                if gid not in watch[chain][w]:
                    watch[chain][w].append(gid)
            if not ws:
                continue
            groups.append(dict(id=gid, chain=chain, kind=p[2], tier=p[3], name=p[4], n=len(ws),
                               winners=int(p[5] or 0), failed=int(p[6] or 0), profit=int(p[7] or 0),
                               seed_last_ts=int(p[8]) if p[8] else None, wallets=ws,
                               legit=int(p[10]) if len(p) > 10 and p[10].isdigit() else 0))
    return label_groups(groups), watch


def mirror_evm(watch, proven, good_ids):
    """An EVM address is the same wallet on every EVM chain. Proven, unflagged EVM team wallets are also watched on
    the quiet chains (28 Dec: a Base team wallet was among the first 150 buyers of OK生活 on X Layer), under their own
    team ids, so a buy there is credited to the team that earned its record elsewhere."""
    n = 0
    for mc in NEW_CHAINS:
        mw = watch.setdefault(mc, {})
        mp = proven.setdefault(mc, set())
        for c0 in list(proven):
            if c0 == 'Solana' or c0 in NEW_CHAINS:
                continue
            for w in proven[c0]:
                gids = [g for g in watch.get(c0, {}).get(w, []) if g in good_ids]
                if not gids:
                    continue
                w = w.lower()
                cur = mw.setdefault(w, [])
                for g in gids:
                    if g not in cur:
                        cur.append(g)
                mp.add(w)
                n += 1
    DSTATS['mirrored'] = n
    return n


def load_stars():
    """data/stars.txt (Dec 24): hand-verified winning teams, one per line: id|badge|why. badge 'win' = verified winning
    crew that alerts; 'win-watch' = same record but shown on the site only (no phone alerts). Missing file: none."""
    out = {}
    try:
        with open(os.path.join(DATA, 'stars.txt'), encoding='utf-8') as f:
            for line in f:
                q = line.rstrip('\n').split('|')
                if len(q) >= 3 and q[0].strip() and not q[0].startswith('#'):
                    out[q[0].strip()] = (q[1].strip() or 'win', '|'.join(q[2:]).strip())
                    if out[q[0].strip()][0] in ('win', 'win-watch', 'pick'):
                        STARS_WIN.add(q[0].strip())
    except FileNotFoundError:
        pass
    except Exception as e:
        ERRORS.append(f'stars.txt: {type(e).__name__} {str(e)[:60]}')
    return out


STARS_WIN = set()        # hand-verified winning crews (stars.txt badge win / win-watch / pick), filled by load_stars()
MONEY_MIN = 250_000     # 'money' badge: proven grade + at least this much realized research profit, never flagged


def star_of(g, stars, lv=None):
    """(badge, why) for a team, or (None, None). Hand-verified stars first; otherwise teams with an Elite / Strong
    record that also made real money (realized research profit) get the 'money' badge. Rings, KOLs and flagged teams
    never get one."""
    if not g or g.get('kind') in ('ring', 'kol') or g.get('flag'):
        return None, None
    if g.get('id') in stars:
        return stars[g['id']]
    try:
        prof = float(g.get('profit') or 0)
    except (TypeError, ValueError):
        prof = 0
    if g.get('grade') in ('Elite', 'Strong') and prof >= MONEY_MIN and not live_poor(lv or g):
        return 'money', (f"{g.get('grade')} record ({int(g.get('winners') or 0)} wins / {int(g.get('failed') or 0)} misses) "
                         f"and ${prof / 1e6:.1f}M realized profit in research")
    return None, None


# ---------------------------------------------------------------- top-wallet watch (Dec 25)
WATCH_BADGES = ('win', 'win-watch', 'pick')
SPAM_SYM = re.compile(r"discord|t\.me|telegram|https?|www\.|\.(com|io|net|org|xyz|site|app|gg|vip|fun)\b|`gg|claim|airdrop|visit|reward|voucher|\$\s*\d", re.I)
BAL_OF = '0x70a08231'


def _evm_bal(rpc, w, ca):
    r = rpc.call('eth_call', [{'to': ca, 'data': BAL_OF + w[2:].lower().rjust(64, '0')}, 'latest'], tries=2)
    return int(r, 16) if isinstance(r, str) and r.startswith('0x') and len(r) > 2 else None


def _sol_bal(rpc, w, ca):
    r = rpc.call('getTokenAccountsByOwner', [w, {'mint': ca}, {'encoding': 'jsonParsed'}], tries=2)
    tot = 0.0
    for a in (r or {}).get('value') or []:
        try:
            tot += float(a['account']['data']['parsed']['info']['tokenAmount']['uiAmount'] or 0)
        except Exception:
            pass
    return tot


def watch_book(out_groups, moves, gwal, budget_s=45):
    """docs/data/watch.json: for every gold crew and copy-trade pick, what it bought in the last 7 days (coin, $,
    market cap at the buy) and what it still holds now (on-chain balance x DexScreener price, market cap now).
    Holdings are checked only for coins the team bought in the last 7 days (that is where its money is)."""
    t_end = time.time() + budget_s
    top = {r['id']: r for r in out_groups if r.get('star') in WATCH_BADGES}
    if not top:
        return None
    wteam = {}
    for gid in top:
        for w in gwal.get(gid) or ():
            wteam.setdefault(w, set()).add(gid)
    recent = NOW - 7 * 86400
    pos = {}                                         # (gid, chain, ca) -> position
    buys = {gid: [] for gid in top}
    for m in moves:
        if m['side'] not in ('buy', 'sell') or m['ts'] < recent:
            continue
        if (m.get('mc') or 0) and (m.get('usd') or 0) > 0.2 * m['mc']:
            continue                                 # a 'buy' worth over 20% of the market cap: mispriced, not a real buy
        if SPAM_SYM.search(str(m.get('sym') or '')):
            continue                                 # airdropped spam token (link / "claim" in its name), not a real buy
        gs = [g for g in m['groups'] if g in top] or [g for g in wteam.get(m['wallet'], ()) if g in top]
        for g in gs:
            p = pos.setdefault((g, m['chain'], m['ca']), dict(chain=m['chain'], ca=m['ca'], sym=m['sym'], first=m['ts'],
                                                              mc_buy=None, bought=0.0, sold=0.0, wallets=set(), last=0,
                                                              per={}, fb=None, lb=None))
            p['last'] = max(p['last'], m['ts'])
            # Dec 25 (user): who bought first, how many of the crew's wallets came in, how much each keeps loading
            pw = p['per'].setdefault(m['wallet'], dict(w=m['wallet'], first=None, first_mc=None, first_usd=None, buys=0,
                                                       usd_in=0.0, sells=0, usd_out=0.0, last=0))
            if m['side'] == 'buy':
                u, mc = round(m.get('usd') or 0, 2), (round(m['mc']) if m.get('mc') else None)
                if pw['first'] is None or m['ts'] < pw['first']:
                    pw['first'], pw['first_mc'], pw['first_usd'] = m['ts'], mc, u
                pw['buys'] += 1
                pw['usd_in'] += u
                pw['last'] = max(pw['last'], m['ts'])
                if p['fb'] is None or m['ts'] < p['fb']['ts']:
                    p['fb'] = dict(ts=m['ts'], w=m['wallet'], usd=round(u), mc=mc)
                if p['lb'] is None or m['ts'] >= p['lb']['ts']:
                    p['lb'] = dict(ts=m['ts'], w=m['wallet'], usd=round(u), mc=mc)
                p['bought'] += m.get('usd') or 0
                p['wallets'].add(m['wallet'])
                if m['ts'] <= p['first'] or p['mc_buy'] is None:
                    p['first'], p['mc_buy'] = min(p['first'], m['ts']), m.get('mc') or p['mc_buy']
                buys[g].append(dict(ts=m['ts'], chain=m['chain'], ca=m['ca'], sym=m['sym'], usd=round(m.get('usd') or 0),
                                    mc=round(m.get('mc') or 0) or None, w=m['wallet']))
            else:
                p['sold'] += m.get('usd') or 0
                pw['sells'] += 1
                pw['usd_out'] += m.get('usd') or 0
                pw['last'] = max(pw['last'], m['ts'])
    # prices now
    price = {}
    for chain in set(p['chain'] for p in pos.values()):
        cas = sorted({p['ca'] for p in pos.values() if p['chain'] == chain})
        for i in range(0, len(cas), 30):
            if time.time() > t_end:
                break
            try:
                for row in market_rows(chain, cas[i:i + 30])[0]:
                    price[(chain, row['ca'])] = row
            except Exception as e:
                ERRORS.append(f'watch prices {chain}: {type(e).__name__}')
    # balances: newest positions first, within the time budget
    rpcs = {c: RPC(c, cfg['rpcs'], gap=0.05) for c, cfg in EVM.items()}
    srpc = RPC('Solana', SOL_RPCS, gap=0.12)
    dec = {}
    checked = 0
    for p in sorted(pos.values(), key=lambda p: -p['last']):
        if time.time() > t_end:
            break
        pr = price.get((p['chain'], p['ca'])) or {}
        if not pr.get('price'):
            continue
        amt = 0.0
        try:
            for w in p['wallets']:
                if p['chain'] == 'Solana':
                    amt += _sol_bal(srpc, w, p['ca']) or 0
                elif p['chain'] in rpcs:
                    rpc = rpcs[p['chain']]
                    if (p['chain'], p['ca']) not in dec:
                        r = rpc.call('eth_call', [{'to': p['ca'], 'data': '0x313ce567'}, 'latest'], tries=2)
                        dec[(p['chain'], p['ca'])] = int(r, 16) if isinstance(r, str) and len(r) > 2 else 18
                    b = _evm_bal(rpc, w, p['ca'])
                    amt += (b or 0) / 10 ** dec[(p['chain'], p['ca'])]
            p['held_usd'] = round(amt * pr['price'], 2)
            checked += 1
        except Exception as e:
            p['held_err'] = type(e).__name__
        p['mc_now'] = pr.get('mc')
    # Dec 26 (user): the "first buy" must not drift as old moves roll out of moves.json, and a late buy must say so.
    # data/watch_first.json keeps the earliest crew buy we ever saw per coin; data/entries.json holds launch entries
    # checked by hand against GMGN's first-70-buyers list (the crew's real entry, from before we were watching).
    fpath = os.path.join(DATA, 'watch_first.json')
    seen_first = load(fpath, {})
    entries = load(os.path.join(DATA, 'entries.json'), {})
    for (k, c, a), p in pos.items():
        if not p['fb']:
            continue
        key = f'{k}|{c}|{a}'
        old_fb = seen_first.get(key)
        if old_fb and old_fb.get('ts') and old_fb['ts'] < p['fb']['ts']:
            p['fb'] = old_fb
        else:
            seen_first[key] = p['fb']
    seen_first = {k: v for k, v in seen_first.items() if (v.get('ts') or 0) >= NOW - 30 * 86400}
    try:
        with open(fpath, 'w', encoding='utf-8') as f:
            json.dump(seen_first, f, separators=(',', ':'))
    except Exception as e:
        ERRORS.append(f'watch_first: {type(e).__name__}')
    teams = []
    for gid, g in top.items():
        P = [p for (k, c, a), p in pos.items() if k == gid]
        holds = sorted([dict(chain=p['chain'], ca=p['ca'], sym=p['sym'], usd=p['held_usd'], bought=round(p['bought']),
                             sold=round(p['sold']), mc_buy=round(p['mc_buy']) if p['mc_buy'] else None,
                             mc_now=round(p['mc_now']) if p.get('mc_now') else None, first=p['first'], last=p['last'],
                             wallets=len(p['wallets']))
                        for p in P if (p.get('held_usd') or 0) >= 20 and p.get('mc_now')
                        and p['held_usd'] <= 0.3 * p['mc_now']], key=lambda h: -h['usd'])   # no market cap / held > 30% of it: price unknown
        B = sorted(buys[gid], key=lambda b: -b['ts'])
        size = len(gwal.get(gid) or ())
        coins = []
        for p in sorted([p for p in P if p['fb']], key=lambda p: -p['fb']['ts'])[:15]:
            per = sorted(p['per'].values(), key=lambda x: (x['first'] is None, x['first'] or 9e18))
            held = p.get('held_usd') if (p.get('mc_now') and (p.get('held_usd') or 0) <= 0.3 * p['mc_now']) else None
            pr = price.get((p['chain'], p['ca'])) or {}
            if pr and ((pr.get('tx24') or 0) < 10 or not pr.get('mc')):
                continue                                 # Dec 28 (user): no trades in 24h / no market: not tradeable, not shown
            launched = pr.get('created')
            fb = p['fb']
            after_h = round((fb['ts'] - launched) / 3600, 1) if launched and fb.get('ts') else None
            late = bool((fb.get('mc') or 0) >= 1_000_000 or (after_h is not None and after_h > 6))
            ver = entries.get(f"{p['chain']}|{p['ca']}")
            if ver and ver.get('by') not in (None, gid):
                ver = None
            coins.append(dict(chain=p['chain'], ca=p['ca'], sym=p['sym'], first_buy=p['fb'], last_buy=p['lb'],
                              launched=launched, after_h=after_h, late=late, verified=ver,
                              liq=round(pr['liq']) if pr.get('liq') else None, tx24=pr.get('tx24'), vol24=round(pr.get('vol24') or 0),
                              wallets_in=len(p['wallets']), team_size=size,
                              n_buys=sum(x['buys'] for x in per), n_sells=sum(x['sells'] for x in per),
                              bought=round(p['bought']), sold=round(p['sold']), held=held,
                              mc_now=round(p['mc_now']) if p.get('mc_now') else None,
                              wallets=[dict(w=x['w'], first=x['first'], first_mc=x['first_mc'], first_usd=round(x['first_usd'] or 0),
                                            buys=x['buys'], usd_in=round(x['usd_in']), sells=x['sells'], usd_out=round(x['usd_out']),
                                            last=x['last']) for x in per[:12]]))
        teams.append(dict(id=gid, name=g.get('short') or g.get('name'), chain=g.get('chain'), star=g.get('star'),
                          why=g.get('star_why'), last_buy=B[0]['ts'] if B else None, buys=B[:25], holds=holds[:20],
                          held=round(sum(h['usd'] for h in holds)), n_buys=len(B), team_size=size, coins=coins))
    teams.sort(key=lambda t: -(t['last_buy'] or 0))
    print(f'  watch: {len(teams)} top teams, {len(pos)} positions, {checked} balances checked')
    return dict(updated=NOW, teams=teams)


BOT_FLIP_S = 90          # bought and sold the same coin within 90 s: a bot round trip, not a team buy
BOT_DUST_USD = 25        # buys under $25 ...
BOT_KEEP_S = 14 * 86400


def drop_bots(moves, st):
    """Dec 31 (user: PLUTO GywmEH... "this is a scam why aren't we catching this"): the 'teams' that bought it were
    MEV / sandwich and dust bots that buy $5-$200 and sell seconds later on every new coin, so a bot-churned coin looked
    like 8 teams buying. A wallet is a bot when 4+ of its buys are nearly all dust (80% under $25), or when it
    round-trips coins within 90 s again and again (5+ flips on 4+ coins, 60%+ of its buys). Bots are remembered for
    14 days and their moves never count as team buys (feed, hot, fresh, alerts, first buyer)."""
    bw = st.setdefault('botw', {})
    by, nb, small, flips, coins = {}, {}, {}, {}, {}
    for m in moves:
        if m['side'] in ('buy', 'sell'):
            by.setdefault((m['wallet'], m['ca']), []).append(m)
    for (w, ca), L in by.items():
        L.sort(key=lambda m: m['ts'])
        lb = None
        for m in L:
            if m['side'] == 'buy':
                lb = m['ts']
                nb[w] = nb.get(w, 0) + 1
                small[w] = small.get(w, 0) + ((m.get('usd') or 0) < BOT_DUST_USD)
            elif lb is not None and m['ts'] - lb <= BOT_FLIP_S:
                flips[w] = flips.get(w, 0) + 1
                coins.setdefault(w, set()).add(ca)
                lb = None
    new = 0
    for w, n in nb.items():
        dust = n >= 4 and small.get(w, 0) >= 0.8 * n
        churn = flips.get(w, 0) >= 5 and len(coins.get(w, ())) >= 4 and flips[w] >= 0.6 * n
        if dust or churn:
            new += w not in bw
            bw[w] = NOW
    for w in [w for w, t in bw.items() if NOW - t > BOT_KEEP_S]:
        del bw[w]
    ff = st.get('fresh_first') or {}
    for k in [k for k, f in ff.items() if f.get('w') in bw]:
        del ff[k]                                     # a bot's buy is never "the first buy"
    out = [m for m in moves if m['wallet'] not in bw]
    print(f'  bots: {len(bw)} wallets ({new} new), {len(moves) - len(out)} moves dropped')
    return out


def fresh_book(out_groups, pk, tokens, moves, st, good_ids, budget_s=40):
    """docs/data/fresh.json (Dec 26/28, user: "we want to see the best hits, not a lot of shit").
    Every coin our teams or wallets bought within 6 hours of its launch, last 7 days, judged strictly:
      health  = live (liquidity >= $8K and MC at most 40x liquidity) | rugged (liquidity was there, now gone) |
                dead (MC under $5K or liquidity under $1K) | unpriced
      vpeak   = VERIFIED peak: the highest MC we saw while the pool had real liquidity (>= $8K, MC <= 40x liq).
                Spikes after liquidity is pulled, and fake prices on empty pools, never count.
      hit     = bought at $1M MC or less, then vpeak 5x+ from that buy or past $300K
      copycat = the same name launched 3+ times on one chain in 48h (bot spam): only the best copy is kept
    Sections: live (bought in the last 24h, live now), hits (verified, 7 days), the rest is counted, not listed.
    Also sends one 🚀 MOONING push per coin and level (3x, 10x, 30x, 100x) for top teams' live fresh coins."""
    t_end = time.time() + budget_s
    gmap = {g['id']: g for g in out_groups}

    def usable(gid):
        g = gmap.get(gid)
        return bool(g) and not g.get('flag') and g.get('kind') not in ('ring', 'kol') \
            and not gid.startswith(('RING:', 'KOL:')) and g.get('grade') not in ('Ring', 'KOL')

    def top(gid):
        g = gmap.get(gid) or {}
        if g.get('poor_live') or g.get('flag'):
            return False                              # teams whose recent buys keep failing: never "best"
        return g.get('star') in ('win', 'pick', 'money') or g.get('grade') in ('Elite', 'Strong')
    ff = st.setdefault('fresh_first', {})            # coin -> the first buy we saw: ts, wallet, usd, mc, group
    for m in sorted(moves, key=lambda m: m['ts']):
        if m['side'] != 'buy' or (m.get('mc') or 0) < 2000 or (m.get('usd') or 0) < 20 or (m.get('usd') or 0) > 0.2 * m['mc']:
            continue
        if SPAM_SYM.search(str(m.get('sym') or '')):
            continue
        gs = [g for g in m['groups'] if usable(g)]
        if not gs:
            continue
        key = f"{m['chain']}|{m['ca']}"
        if key not in ff or m['ts'] < ff[key]['ts']:
            ff[key] = dict(ts=m['ts'], w=m['wallet'], usd=round(m.get('usd') or 0), mc=round(m['mc']), g=gs[0], sym=m['sym'],
                           tx=m.get('tx'), usd0=m.get('usd'))
    # Dec 30: on EVM chains a buy's MC was the token's MC when the scanner priced it, minutes later (on a fast launch
    # 2-10x off). The first buy of each fresh coin is now checked against what the wallet really paid: MC x paid / value.
    n_chk = 0
    for key, f in sorted(ff.items(), key=lambda kv: -kv[1]['ts']):
        ch = key.split('|', 1)[0]
        if f.get('chk') in (1, 'paid') or ch not in EVM or not f.get('tx') or not f.get('usd0') or n_chk >= 8 or left() < 35 \
                or time.time() > t_end - 0.6 * budget_s:   # leaves most of the budget for the price refresh
            continue
        n_chk += 1
        f['chk'] = 1                                   # tried once, whatever happens
        box = {}

        def _paid(ch=ch, f=f, ca=key.split('|', 1)[1], tk=dict(tokens)):
            try:                                       # on a copy of the price book: may finish after we moved on
                box['v'] = usd_paid(ch, f['tx'], f['w'], ca, tk)
            except Exception:
                box['v'] = None
        th = threading.Thread(target=_paid, daemon=True)
        th.start()
        th.join(timeout=6)                             # Dec 30: a slow RPC stalled a whole pass; never wait more than 6 s
        paid = box.get('v')
        if paid and 0.05 < paid / f['usd0'] < 20:
            m0 = f.get('mc0') or f['mc']
            f['mc0'], f['mc'] = m0, round(m0 * paid / f['usd0'])
            f['usd'], f['chk'] = round(paid), 'paid'
    for k in [k for k, v in ff.items() if NOW - v['ts'] > 8 * 86400]:
        ff.pop(k)
    coins = {}
    for kk, row in pk.items():
        e, ts, tp, sym, out, last, chain = row
        if NOW - ts > 7 * 86400 or not e or e < 2000:
            continue                                  # entry MC under $2K: unrealistic / mispriced
        g, key = kk.split('|', 1)
        if not usable(g) or SPAM_SYM.search(str(sym or '')):
            continue
        c = coins.setdefault(key, dict(key=key, chain=chain, ca=key.split('|', 1)[1], sym=sym, teams=[], first_ts=ts,
                                       first_mc=e))
        c['teams'].append(dict(id=g, ts=ts, mc=round(e), gold=gmap[g].get('star') in ('win', 'pick'), top=top(g)))
        if ts < c['first_ts']:
            c['first_ts'], c['first_mc'] = ts, e
    rows = []
    for key, c in coins.items():
        cr = (tokens.get(key) or {}).get('created')
        if not cr or (c['first_ts'] - cr) > 6 * 3600 or c['first_mc'] > 1_000_000:
            continue                                  # fresh buys only: within 6h of launch, at $1M MC or less
        c['created'] = cr
        rows.append(c)
    # refresh prices: newest first, top teams first
    rows.sort(key=lambda c: (not any(t['top'] for t in c['teams']), -c['first_ts']))
    rows = rows[:400]
    for chain in set(c['chain'] for c in rows):
        cas = [c['ca'] for c in rows if c['chain'] == chain]
        for i in range(0, len(cas), 30):
            if time.time() > t_end:
                break
            try:
                part = cas[i:i + 30]
                got, sure = market_rows(chain, part)
                seen = {r['ca'] for r in got}
                if got and sure:                         # the source indexes this chain: coins it has no pool for are not trading
                    for ca in part:
                        if ca not in seen:
                            tokens.setdefault(f'{chain}|{ca}', {}).update(mc=0, liq=0, at=NOW, tx24=0, tx1h=0, vol24=0, nopool=1)
                for r in got:
                    tk = tokens.setdefault(f'{chain}|{r["ca"]}', {})
                    tk.update(mc=r.get('mc'), liq=r.get('liq'), at=NOW, tx24=r.get('tx24'), tx1h=r.get('tx1h'),
                              sells24=r.get('sells24'), vol24=r.get('vol24'), tx6=r.get('tx6'))
                    if r.get('pool'):
                        tk['pool'] = r['pool']
                    if r.get('price'):                     # mc and price from the same row, or the supply goes wrong
                        tk['price'], tk['px_src'] = r['price'], r.get('src') or 'ds'
                    else:
                        tk.pop('price', None)
                        tk.pop('px_src', None)
                    tk.pop('nopool', None)
                    if r.get('created') and not tk.get('created'):
                        tk['created'] = r['created']
            except Exception as e:
                ERRORS.append(f'fresh prices {chain}: {type(e).__name__}')
    vp = st.setdefault('fresh_vpeak', {})            # coin -> verified peak MC (pool had real liquidity)
    lq = st.setdefault('fresh_liqmax', {})
    for k in [k for k in vp if k not in coins and len(vp) > 3000]:
        vp.pop(k, None)
    out = []
    for c in rows:
        tk = tokens.get(c['key']) or {}
        fresh_px = tk.get('at') and NOW - tk['at'] < 3 * 3600
        mc, liq = (tk.get('mc') or 0, tk.get('liq')) if fresh_px else (0, 0)
        liq_unknown = fresh_px and liq is None and tk.get('tx24') is not None   # e.g. Uniswap v4: DexScreener reports no liquidity
        liq = liq or 0
        if liq:
            lq[c['key']] = max(lq.get(c['key']) or 0, liq)
        tx24, vol24, tx1h = tk.get('tx24') or 0, tk.get('vol24') or 0, tk.get('tx1h') or 0
        has_tx = tk.get('tx24') is not None              # trade counts came with this price (DexScreener)
        trades = fresh_px and (not has_tx or (tx24 >= 30 and vol24 >= 3000 and (tk.get('sells24') or 0) >= 5)) \
            and tk.get('tx6') != 0                     # Dec 30: no trade in 6 h = the price is old, not live
        pool_ok = (liq >= 1000 and mc and mc <= 40 * liq) or (liq_unknown and tx24 >= 30 and vol24 >= 3000)
        # Dec 30 (user: the REAL peak): a thin pool's price is still the coin's price; only no-liquidity / fake MC is out
        # reported zero / tiny liquidity: the price is not real, whatever trades show
        live = bool(trades and pool_ok and mc)
        if live:
            vp[c['key']] = max(vp.get(c['key']) or 0, mc)
        # Dec 30: no more fallback to the token's all-time GT peak (unchecked pools, before our buy). A sampled peak
        # 1.5x above what the candles since the buy show is dropped once the candles are in.
        cr = (st.get('cpk') or {}).get(c['key']) or {}
        cpk_pk = peak_since(st, c['key'], ff[c['key']]['ts'] if c['key'] in ff else c['first_ts']) if cr.get('at') else None
        if cpk_pk and (vp.get(c['key']) or 0) > 1.5 * cpk_pk:
            vp[c['key']] = cpk_pk
        if live:
            health = 'live'
        elif tk.get('nopool') and fresh_px and not mc:
            health = 'no pool'
        elif not fresh_px or mc is None:
            health = 'unpriced'
        elif has_tx and (tx24 < 10 or tk.get('tx6') == 0):
            health = 'no trades'                      # nobody trading it in 24h (or 6h): not a coin you could trade
        elif (lq.get(c['key']) or 0) >= 8000 and liq < 1000 and not liq_unknown:
            health = 'rugged'
        elif mc < 5000 or liq < 1000:
            health = 'dead'
        elif mc > 40 * liq and not liq_unknown:
            health = 'fake MC'                        # Dec 29: QTC $5.4M on $42K liquidity (128x): nobody could sell into that
        else:
            health = 'thin'                           # priced but thin / odd liquidity: not trusted for peaks
        f0 = ff.get(c['key'])
        first = f0 if f0 and f0['ts'] <= c['first_ts'] + 60 else dict(
            ts=c['first_ts'], mc=round(c['first_mc']), g=min(c['teams'], key=lambda t: t['ts'])['id'])
        vpeak = max(vp.get(c['key']) or 0, peak_since(st, c['key'], first['ts']) or 0, first['mc'])
        x = round(mc / first['mc'], 2) if live else None
        px = round(vpeak / first['mc'], 2)
        hit = px >= 5 or (vpeak >= 300_000 and px >= 2)
        out.append(dict(chain=c['chain'], ca=c['ca'], sym=c['sym'], launched=c['created'], first=first,
                        mins_after=max(0, round((first['ts'] - c['created']) / 60)),
                        teams=sorted(c['teams'], key=lambda t: t['ts'])[:6], n_teams=len(c['teams']),
                        gold=any(t['gold'] for t in c['teams']), top=any(t['top'] for t in c['teams']),
                        health=health, mc_now=round(mc) if live else None, liq=round(liq) if liq else None,
                        tx24=tx24, vol24=round(vol24),
                        vpeak=round(vpeak), peak_x=px, x=x, hit=hit, copies=1))
    # copycat spam: same name 3+ times on one chain -> keep only the best copy
    by = collections.defaultdict(list)
    for r in out:
        by[(r['chain'], str(r['sym']).strip().lower())].append(r)
    keep = []
    spam = 0
    for k, L in by.items():
        L.sort(key=lambda r: (r['health'] == 'live', r['peak_x'], r['first']['ts']), reverse=True)
        L[0]['copies'] = len(L)
        keep.append(L[0])
        for r in L[1:]:
            r['copy_of'] = len(L)                     # a copycat launch of the same name (still listed in 'all')
        spam += len(L) - 1
    live_rows = [r for r in keep if r['health'] == 'live' and NOW - r['first']['ts'] <= 24 * 3600]
    live_rows.sort(key=lambda r: (not r['top'], -(r['x'] or 0)))
    hits = [r for r in keep if r['hit']]
    hits.sort(key=lambda r: (-r['peak_x']))
    hidden = collections.Counter(r['health'] for r in keep if r not in live_rows and r not in hits)
    # 🚀 MOONING pushes (top teams, live pool, 3x/10x/30x/100x since their first buy)
    ms = st.setdefault('moon_sent', {})
    for k in [k for k, v in ms.items() if NOW - v > 8 * 86400]:
        ms.pop(k)
    topic = os.environ.get('NTFY_TOPIC', '').strip()
    pushes = []
    for r in live_rows:
        if not r['top'] or not r['x'] or (r['mc_now'] or 0) < 100_000 or (r['liq'] or 0) < 10_000:
            continue
        lvl = max([l for l in (3, 10, 30, 100) if r['x'] >= l] or [0])
        key = f"{r['chain']}|{r['ca']}"
        if lvl and ms.get(f'{key}|{lvl}') is None:
            pushes.append((lvl, r))
    for lvl, r in sorted(pushes, key=lambda p: -p[1]['x'])[:5]:
        key = f"{r['chain']}|{r['ca']}"
        for l in (3, 10, 30, 100):
            if l <= lvl:
                ms.setdefault(f'{key}|{l}', NOW)
        if not topic:
            continue
        g = gmap.get(r['first'].get('g')) or {}
        name = g.get('nick') or g.get('short') or g.get('name') or r['first'].get('g')
        body = (f"{name} bought {r['sym']} at ${r['first']['mc']:,.0f} MC, {r['mins_after']} min after launch. "
                f"Now ${r['mc_now']:,.0f} MC = {r['x']:.1f}x, liquidity ${r['liq']:,.0f}. {r['n_teams']} of our teams in. "
                "Already up a lot: size small, it can drop fast.")
        payload = dict(topic=topic, title=f"🚀 MOONING {lvl}x {r['sym']} ({r['chain']})", message=body, tags=['rocket'],
                       priority=5 if r['gold'] or lvl >= 10 else 4,
                       click=f"https://gmgn.ai/{GMGN_NET.get(r['chain'], r['chain'])}/token/{r['ca']}")
        try:
            req = urllib.request.Request('https://ntfy.sh/', data=json.dumps(payload).encode('utf-8'),
                                         headers={'Content-Type': 'application/json', 'User-Agent': UA})
            urllib.request.urlopen(req, timeout=10).read()
        except Exception as e:
            ERRORS.append(f'moon push: {type(e).__name__}')
    print(f'  fresh: {len(out)} fresh buys, {len(live_rows)} live, {len(hits)} verified hits, {spam} copycats, hidden {dict(hidden)}')
    every = sorted(out, key=lambda r: -(r['first'].get('ts') or 0))[:450]
    slim = [dict(chain=r['chain'], ca=r['ca'], sym=r['sym'], launched=r['launched'], mins_after=r['mins_after'],
                 first=dict(ts=r['first'].get('ts'), mc=r['first'].get('mc'), g=r['first'].get('g')),
                 teams=[t['id'] for t in r['teams'][:3]], n_teams=r['n_teams'], top=r['top'], gold=r['gold'],
                 health=r['health'], mc_now=r['mc_now'], liq=r['liq'], vpeak=r['vpeak'], peak_x=r['peak_x'],
                 tx24=r.get('tx24'), vol24=r.get('vol24'),
                 copy_of=r.get('copy_of'), copies=r.get('copies', 1)) for r in every]
    return dict(updated=NOW, live=live_rows[:60], hits=hits[:60], all=slim,
                counts=dict(fresh=len(out), live=len(live_rows), hits=len(hits), copycats=spam,
                            hidden={k: v for k, v in hidden.items()}),
                rules='Fresh buy = our team bought within 6 hours of launch at $1M MC or less. Live = pool has at least $8K '
                      'liquidity and the MC is at most 40x it. Peak = the real peak market cap after the first buy (5-minute price candles plus every live price, a pool with real liquidity only). Hit = 5x+ from '
                      'their buy or past $300K (verified). Copycats (same name 3+ times on a chain) and dead or rugged '
                      'coins are hidden.')

def load_flags(groups, watch):
    """data/flags.txt from the research:
         team|<group id>|<label>|<reason>          a seed team caught dumping on followers: never drives signals
         ring|<chain>|<wallet>|<role>|<ring name>|<note>   KOL dump-ring wallets: watched, never followed"""
    path = os.path.join(DATA, 'flags.txt')
    if not os.path.exists(path):
        return
    byid = {g['id']: g for g in groups}
    rings, kols = {}, {}
    with open(path, encoding='utf-8') as f:
        for line in f:
            p = line.rstrip('\n').split('|')
            if p[0] == 'team' and len(p) >= 4 and p[1] in byid:
                byid[p[1]].update(flag=p[2], flag_reason=p[3], flag_src='research')
            elif p[0] == 'kol' and len(p) >= 8:
                chain, ws, name, tw, grade, why, stats = p[1], p[2], p[3], p[4], p[5], p[6], p[7]
                gid = 'KOL:' + (re.sub(r'[^A-Za-z0-9]+', '', tw or name)[:20] or 'x') + \
                      f'-{zlib.crc32((name + chain).encode()) % 1000:03d}'
                try:
                    st_ = json.loads(stats) if stats else {}
                except Exception:
                    st_ = {}
                wl = [w if chain == 'Solana' else w.lower() for w in ws.split(';') if w]
                wl = [w for w in wl if not infra_of(w)]
                if not wl or gid in kols:
                    continue
                kols[gid] = dict(id=gid, chain=chain, kind='kol', tier='K', name=name, twitter=tw, n=len(wl),
                                 winners=0, failed=0, profit=0, seed_last_ts=None, wallets=wl, legit=0,
                                 nick=name, style='KOL', about='', grade='KOL', hit=0, label=f'{name} (KOL)',
                                 short=f"{name} ({CHAIN_SHORT.get(chain, chain)})", research_name=name,
                                 kol_grade=grade, kol_why=why, kol_stats=st_)
                for w in wl:
                    lst = watch.setdefault(chain, {}).setdefault(w, [])
                    if gid not in lst:
                        lst.append(gid)
            elif p[0] == 'ring' and len(p) >= 6:
                chain, w, role, name, note = p[1], p[2], p[3], p[4], p[5]
                if chain != 'Solana':
                    w = w.lower()
                if infra_of(w):
                    INFRA_SKIPPED.append(('ring ' + name, w, infra_of(w)))
                    continue
                gid = 'RING:' + (re.sub(r'[^A-Za-z0-9]+', '', name)[:20] or 'x') + f'-{zlib.crc32(name.encode()) % 1000:03d}'
                g = rings.get((chain, gid))
                if not g:
                    g = rings[(chain, gid)] = dict(id=gid, chain=chain, kind='ring', tier='R', name=name, n=0,
                                                   winners=0, failed=0, profit=0, seed_last_ts=None, wallets=[],
                                                   legit=0, nick=f'{name} ring', style='KOL dump ring',
                                                   about=note, grade='Ring', hit=0, label=f'{name} ring · KOL dump ring',
                                                   short=f"{name} ring ({CHAIN_SHORT.get(chain, chain)})",
                                                   research_name=name, flag='KOL dump ring',
                                                   flag_reason=note)
                g['wallets'].append(dict(w=w, role=role))
                g['n'] = len(g['wallets'])
                lst = watch.setdefault(chain, {}).setdefault(w, [])
                if gid not in lst:
                    lst.append(gid)
    groups.extend(rings.values())
    groups.extend(kols.values())


def auto_flags(groups, moves, tokens):
    """Live check of the Cupsey pattern inside our own teams: selling tokens the team never bought (they were
    sent in by a deployer or an operational wallet) on tokens launched while we were watching."""
    if not moves:
        return
    t0 = min(m['ts'] for m in moves)
    got, recv, sold = set(), {}, {}
    for m in sorted(moves, key=lambda m: m['ts']):
        key = (m['wallet'], m['chain'], m['ca'])
        if m['side'] in ('buy', 'internal'):
            got.add(key)
            continue
        ti = tokens.get(f"{m['chain']}|{m['ca']}") or {}
        cr = ti.get('created')
        if not cr or cr < t0 + 600 or (ti.get('mc') or 0) > 50_000_000:
            continue                                  # older than our data (buy may be before it), or a big minted asset
        for g in m['groups']:
            sold[g] = sold.get(g, 0) + (m.get('usd') or 0)
            if key not in got:
                recv[g] = recv.get(g, 0) + (m.get('usd') or 0)
    for g in groups:
        r, s_ = recv.get(g['id'], 0), sold.get(g['id'], 0)
        g['recv_sold_usd'] = round(r)
        if not g.get('flag') and r >= 3000 and s_ and r / s_ >= 0.5:
            g.update(flag='Dumps tokens it never bought',
                     flag_reason=f'${r:,.0f} of its ${s_:,.0f} sells on new tokens were tokens sent to it, not bought '
                                 f'(the Cupsey side-wallet pattern)', flag_src='live')


def risk_tokens(moves, gmap, tokens):
    """Per token: a KOL dump ring touched it in the last 24h, or watched wallets dumped $2K+ of it in the last
    6h without ever buying it."""
    RISK_TOK.clear()
    WARN_TOK.clear()
    if not moves:
        return
    t0 = min(m['ts'] for m in moves)
    got, dump = set(), {}
    for m in sorted(moves, key=lambda m: m['ts']):
        k = f"{m['chain']}|{m['ca']}"
        ring = [gmap[g]['name'] for g in m['groups'] if g in gmap and gmap[g].get('kind') == 'ring']
        if ring and NOW - m['ts'] < 86400:
            why = f'dump-ring / insider wallets active ({ring[0]})'
            if why not in RISK_TOK.setdefault(k, []):
                RISK_TOK[k].append(why)
        flg = [gmap[g] for g in m['groups'] if g in gmap and gmap[g].get('flag') and gmap[g].get('kind') != 'ring']
        if flg and m['side'] == 'buy' and NOW - m['ts'] < 86400:
            why = f"flagged team buying ({flg[0].get('nick') or flg[0]['id']}: {flg[0]['flag']})"
            if not any(x.startswith('flagged team buying') for x in WARN_TOK.setdefault(k, [])):
                WARN_TOK[k].append(why)             # a warning on the token, not a block: shown, never pushed alone
        key = (m['wallet'], k)
        if m['side'] in ('buy', 'internal'):
            got.add(key)
        elif m['side'] == 'sell' and key not in got and NOW - m['ts'] < 6 * 3600:
            cr = (tokens.get(k) or {}).get('created') or 0
            if cr > t0 + 600:                         # launched while we were watching: no hidden earlier buy
                dump[k] = dump.get(k, 0) + (m.get('usd') or 0)
    for k, v in dump.items():
        if v >= 2000:
            RISK_TOK.setdefault(k, []).append(f'insiders dumping ${v:,.0f} of tokens they never bought')


# ---------------------------------------------------------------- team mining: find teams we do not watch yet
MINE_MIN_USD = 50
MINE_CAP = 1000         # young tokens followed for mining at once (was 400 and always full)
MINE_BUYS = 200         # earliest buyers kept per token


def _mine_iv(t, now):
    """Seconds between trade polls: the first hours matter most (the trades list only holds the latest 300)."""
    age = now - (t.get('created') or now)
    iv = 100 if age < 3600 else 180 if age < 3 * 3600 else 300 if age < 6 * 3600 else 600
    return max(60, iv // 2) if t.get('gap') else iv


def mine_due(toks, now, n):
    """The n tokens most in need of a trade poll: youngest bucket first, then the biggest."""
    due = []
    for k, t in toks.items():
        age = now - (t.get('created') or now)
        if age >= 12 * 3600 or t.get('dead') or not t.get('pool'):
            continue
        if now - (t.get('at') or 0) >= _mine_iv(t, now):
            due.append((0 if age < 3600 else 1 if age < 3 * 3600 else 2 if age < 6 * 3600 else 3,
                        -(t.get('peak') or 0), k))
    due.sort()
    return [k for _, _, k in due[:n]]


def mine_poll(key, t, info, min_usd=MINE_MIN_USD):
    """One GeckoTerminal trades call for a young token: new buyers ($50+) with the market cap they paid, a new
    peak if a trade printed one. Notes a gap when the 300-trade window no longer reaches back to the last poll."""
    chain, ca = key.split('|', 1)
    now = int(time.time())
    t['at'] = now
    r = GT.get(f"/networks/{GT_NET[chain]}/pools/{t['pool']}/trades?trade_volume_in_usd_greater_than={min_usd}")
    _stat('mine_polls')
    data = (r or {}).get('data') if isinstance(r, dict) else None
    if not isinstance(data, list):
        return 0
    supply = t.get('sup') or ((info['mc'] / info['price']) if info.get('mc') and info.get('price') else None)
    if supply:
        t['sup'] = supply
    new, oldest, newest = 0, None, 0
    for d in sorted(data, key=lambda d: (d.get('attributes') or {}).get('block_timestamp') or ''):
        a = d.get('attributes') or {}
        ta = (a.get('to_token_address') or '') if a.get('kind') == 'buy' else (a.get('from_token_address') or '')
        if (ta if chain == 'Solana' else ta.lower()) != ca:
            continue
        ts = _iso(a.get('block_timestamp') or '')
        if not ts:
            continue
        oldest = ts if oldest is None else min(oldest, ts)
        newest = max(newest, ts)
        px = _f(a.get('price_to_in_usd') if a.get('kind') == 'buy' else a.get('price_from_in_usd'))
        mc_at = px * supply if px and supply else None
        if mc_at and mc_at > (t.get('peak') or 0):
            t['peak'], t['peak_ts'] = mc_at, ts
        if a.get('kind') != 'buy' or (_f(a.get('volume_in_usd')) or 0) < min_usd:
            continue
        w = a.get('tx_from_address') or ''
        w = w if chain == 'Solana' else w.lower()
        if not w or not mc_at:
            continue
        if w not in t['buys'] and len(t['buys']) < MINE_BUYS:
            t['buys'][w] = [ts, round(_f(a.get('volume_in_usd')) or 0), round(mc_at)]
            new += 1
        elif w in t['buys'] and ts < t['buys'][w][0]:
            t['buys'][w] = [ts, round(_f(a.get('volume_in_usd')) or 0), round(mc_at)]
    last = t.get('last_tr') or 0
    if len(data) >= 290 and last and oldest and oldest > last:
        t['gap'] = (t.get('gap') or 0) + 1          # trades were lost between polls: poll this one twice as often
        _stat('mine_gaps')
    elif t.get('gap') and len(data) < 200:
        t['gap'] = 0
    t['last_tr'] = max(last, newest)
    t['sym'] = info.get('sym') or t.get('sym') or ''
    mc = info.get('mc')
    if mc and t.get('peak') and NOW - (t.get('created') or NOW) > 3600 and mc < 0.2 * t['peak'] and mc < 30_000:
        t['dead'] = 1                                # rugged / dead: stop spending calls, still scored at 24h
    _stat('mine_new_buyers', new)
    return new


def mine_admit(toks, fresh, scored):
    """New young tokens join mining; when full, dead or buyer-less tokens older than 6h make room."""
    now = int(time.time())
    for chain, ca, pool, cr, mc in fresh:
        key = f'{chain}|{ca}'
        if key in toks or key in scored or not pool:
            continue
        if len(toks) >= MINE_CAP:
            drop = [k for k, v in toks.items() if (v.get('dead') or not v.get('buys'))
                    and now - (v.get('created') or now) > 6 * 3600]
            if not drop:
                break
            toks.pop(min(drop, key=lambda k: toks[k].get('created') or 0))
        toks[key] = dict(pool=pool, created=cr, at=0, buys={}, peak=mc, peak_ts=now, sym='')
        _stat('mine_admitted')


# ---------------------------------------------------------------- earliest buyers on-chain (EVM)
def evm_early_buyers(chain, ca, c, budget_s=15):
    """The first ~200 wallets that received this token from its pool / launch curve, read straight from the chain
    (Transfer logs with the token as address filter, forward from the block the pool was created in). Works for
    any token age, so runners we only found at $500K+ still give their real early buyers. Resumable: progress is
    kept in c['eb']. Returns True when finished."""
    eb = c.setdefault('eb', {})
    if eb.get('fin'):
        return True
    cfg = EVM[chain]
    rpc = RPC(chain, cfg['rpcs'], gap=0.25)          # gentle: the chain scans use the same public nodes meanwhile
    t_end = time.time() + budget_s
    created = c.get('created')
    if not created:
        eb['fin'] = 'no age'
        return True

    def bts(bn):
        return int(rpc.call('eth_getBlockByNumber', [hex(bn), False])['timestamp'], 16)
    try:
        if 'next' not in eb:
            head = int(rpc.call('eth_blockNumber', []), 16)
            hts = bts(head)
            bs = cfg['block_s']
            start = max(0, head - int((hts - created) / bs) - 200)
            for _ in range(3):                       # block time in the config may be off: check and step back
                sts = bts(start)
                if sts <= created + 30:
                    break
                bs = max(0.02, (hts - sts) / max(1, head - start))
                start = max(0, start - int((sts - created) / bs * 1.1) - 200)
            sts = bts(start)
            bs = max(0.02, (hts - sts) / max(1, head - start))
            eb.update(next=start, b0=start, t0=sts, bs=bs, head=head,
                      end=min(head, start + int(6 * 3600 / bs)), rng=min(2000, cfg['max_range']), rcv={}, snd={})
    except Exception as e:
        eb['err'] = (eb.get('err') or 0) + 1
        if eb['err'] >= 3:
            eb['fin'] = 'rpc'
        _stat('eb_err')
        return bool(eb.get('fin'))
    rcv, snd = eb['rcv'], eb['snd']
    zero = '0x' + '0' * 40
    while eb['next'] <= eb['end'] and len(rcv) < 600 and time.time() < t_end and left() > 40:
        b, e = eb['next'], min(eb['end'], eb['next'] + eb['rng'] - 1)
        try:
            logs = rpc.call('eth_getLogs', [{'fromBlock': hex(b), 'toBlock': hex(e), 'address': ca,
                                             'topics': [TRANSFER]}]) or []
            _stat('eb_calls')
        except Exception as ex:
            msg = str(ex).lower()
            if eb['rng'] > 50 and any(x in msg for x in ('range', 'too many', 'exceed', 'large', 'limit',
                                                          'results', 'allowed', 'response size')):
                eb['rng'] = max(50, eb['rng'] // 4)
                continue
            eb['err'] = (eb.get('err') or 0) + 1
            if eb['err'] >= 4:
                eb['fin'] = 'rpc'
            break
        for l in logs:
            tp = l.get('topics') or []
            if len(tp) != 3:
                continue
            frm, to = '0x' + tp[1][-40:], '0x' + tp[2][-40:]
            if frm == zero or to == zero or to == ca:
                continue
            try:
                bn = int(l['blockNumber'], 16)
            except Exception:
                continue
            s = snd.setdefault(frm, [])
            if to not in s and len(s) < 12:
                s.append(to)
            if to not in rcv and len(rcv) < 600:
                rcv[to] = [bn, frm]
        eb['next'] = e + 1
        eb['rng'] = min(eb['rng'] * 2, 20000) if len(logs) < 2000 else eb['rng']
    if eb['next'] > eb['end'] or len(rcv) >= 600:
        eb['fin'] = 'ok'
    return bool(eb.get('fin'))


def early_buyers_tok(chain, ca, c):
    """Finished c['eb'] -> a mining token entry: buyers = wallets the pool / curve / router sent the token to,
    each with the market cap at its block (1-minute candles from GeckoTerminal, one call)."""
    eb = c.get('eb') or {}
    rcv, snd = eb.get('rcv') or {}, eb.get('snd') or {}
    liq = {s for s, rs in snd.items() if len(rs) >= 8}          # pools, curves, routers: they send to many wallets
    if not liq and snd:
        liq = {max(snd, key=lambda s: len(snd[s]))}
    buys = sorted((v[0], w) for w, v in rcv.items() if v[1] in liq and w not in liq)[:MINE_BUYS]
    if not buys or not c.get('pool') or not c.get('price') or not c.get('mc'):
        return None
    supply = c['mc'] / c['price']
    created = c.get('created') or eb['t0']
    r = GT.get(f"/networks/{GT_NET[chain]}/pools/{c['pool']}/ohlcv/minute?aggregate=1&limit=1000"
               f"&before_timestamp={int(created) + 60000}&currency=usd&token={ca}")
    _stat('eb_ohlcv')
    cl = ((((r or {}).get('data') or {}).get('attributes') or {}).get('ohlcv_list') or []) if isinstance(r, dict) else []
    cl = [x for x in cl if isinstance(x, list) and len(x) >= 5]
    if not cl:
        return None
    cl.sort()
    first = cl[0]
    out = {}
    for bn, w in buys:
        ts = int(eb['t0'] + (bn - eb['b0']) * eb['bs'])
        px = price_at(cl, ts) if ts >= first[0] else first[1]   # bought on the curve before the pool: no cheaper
        if px:
            out[w] = [ts, 0, round(px * supply)]
    hi = max(cl, key=lambda x: x[2])
    peak, pts = hi[2] * supply, hi[0]
    if (c.get('ath') or 0) > peak:
        peak, pts = c['ath'], c.get('ath_ts') or NOW
    _stat('eb_tokens')
    return dict(pool=c['pool'], created=int(created), at=int(time.time()), buys=out, peak=peak, peak_ts=pts,
                sym=c.get('sym') or '', src='chain', sup=supply)


# ---------------------------------------------------------------- discovery worker (runs while chains are scanned)
class CandleWorker(threading.Thread):
    """cpeaks() on copies while the chains are scanned; main() merges after join (so a slow worker never corrupts
    state)."""
    MAX_GT = 60

    def __init__(self, st, tokens, stop_at):
        super().__init__(daemon=True)
        self.stop_at, self.halt, self.done, self.err = stop_at, threading.Event(), False, None
        self.want = board_want()
        self.st = dict(cpk=json.loads(json.dumps(st.get('cpk') or {})), fresh_liqmax=dict(st.get('fresh_liqmax') or {}),
                       safe=dict(st.get('safe') or {}))
        # Dec 31 (user: "make sure we are showing no scams"): holder / honeypot checks for every coin on every board
        # and in the feed, newest first (6 h cache), done here while the chains are scanned
        keys = list(self.want)
        for m in sorted(load(os.path.join(OUT, 'moves.json'), {}).get('rows', []), key=lambda m: -(m.get('ts') or 0))[:300]:
            keys.append(f"{m.get('chain')}|{m.get('ca')}")
        sf = self.st['safe']
        self.safe_todo = [k for k in dict.fromkeys(keys) if '|' in k and k.split('|', 1)[0] in GT_NET
                          and NOW - ((sf.get(k) or {}).get('at') or 0) > SAFE_TTL][:40]
        self.tokens = {k: dict(tokens[k]) for k in self.want if isinstance(tokens.get(k), dict)}
        # Dec 30: EVM first buys to check against what the wallet paid (fresh_book runs too late in a pass for it)
        ff = st.get('fresh_first') or {}
        self.todo = [(k, dict(f)) for k, f in sorted(ff.items(), key=lambda kv: (not kv[1].get('tx'), -kv[1].get('ts', 0)))
                     if k.split('|', 1)[0] in EVM and (f.get('usd0') or f.get('usd')) and f.get('w')
                     and f.get('chk') not in (1, 'paid')][:80]   # with a tx first, then older ones (tx looked up)
        self.ptok = dict(tokens)
        self.paid = {}

    def run(self):
        alive = lambda: not self.halt.is_set() and time.time() < self.stop_at and left() > SCAN_RESERVE / 2
        t_paid = time.time() + 75                      # the paid checks first (at most 75 s, 4 at a time), then candles
        q = list(self.todo)
        lock = threading.Lock()

        def _w():
            while True:
                with lock:
                    if not q or not alive() or time.time() > t_paid:
                        return
                    k, f = q.pop(0)
                t0 = time.time()
                try:
                    tx = f.get('tx') or find_buy_tx(k.split('|', 1)[0], k.split('|', 1)[1], f['w'], f['ts'])
                    v = usd_paid(k.split('|', 1)[0], tx, f['w'], k.split('|', 1)[1], self.ptok) if tx else None
                except Exception:
                    v = None
                self.paid[k] = (f['ts'], v, round(time.time() - t0, 1))
        ths = [threading.Thread(target=_w, daemon=True) for _ in range(4)]
        for th in ths:
            th.start()
        for th in ths:
            th.join(timeout=max(1, t_paid - time.time() + 10))
        n0 = SAFE_CALLS[0]
        for k in self.safe_todo:
            if not alive() or SAFE_CALLS[0] - n0 >= 40:
                break
            try:
                safety(k.split('|', 1)[0], k.split('|', 1)[1], self.st, budget=SAFE_CALLS[0] + 1)
            except Exception:
                pass
        try:
            cpeaks(self.st, self.tokens, self.want, budget=self.MAX_GT, alive=alive)
        except Exception as e:
            self.err = f'{type(e).__name__} {str(e)[:80]}'
        self.done = True


class DiscWorker(threading.Thread):
    """GeckoTerminal sat idle for most of each pass (about 60 calls in 490 s, under a quarter of the free limit),
    because the chain scans only use RPCs. This thread spends that idle budget while the chains are scanned:
    more discovery lists, cheap candidate refreshes (DexScreener first), trade polls for young tokens, and
    on-chain earliest buyers of EVM runners. It works on its own copies; main() merges them after join(), so a
    worker that overruns can never corrupt state."""
    MAX_GT = 100                                   # hard cap on GeckoTerminal calls by this thread per pass (Dec 30: 140 -> 100, the rest goes to real peaks)

    def __init__(self, st, mine, tokens, stop_at):
        super().__init__(daemon=True)
        self.stop_at = stop_at
        self.halt = threading.Event()
        self.rot = dict(st.get('disc_rot2') or {})
        self.cand = json.loads(json.dumps(st.get('cand') or {}))
        self.toks = json.loads(json.dumps(mine.get('tok') or {}))
        self.scored = dict(mine.get('scored') or {})
        self.tokens = {}                           # fresh GT token_info rows (merged into the main cache)
        self.snap = {k: v for k, v in list(tokens.items()) if k.split('|', 1)[0] in GT_NET}
        self.disc, self.fresh = {}, []
        self.gt0, self.gt_used, self.done, self.err = GT.calls, 0, False, None
        self.cc0 = CANDLE_CALLS[0]                 # candle-peak calls run in their own thread and budget
        self.credit = {c: 0.0 for c in DISC_WEIGHT}

    def alive(self):
        return not self.halt.is_set() and time.time() < self.stop_at and left() > SCAN_RESERVE / 2 \
            and GT.calls - self.gt0 - (CANDLE_CALLS[0] - self.cc0) < self.MAX_GT

    def info(self, key):
        i = self.tokens.get(key) or self.snap.get(key)
        if i and i.get('mc') and i.get('price'):
            return i
        c = self.cand.get(key) or {}                 # price + market cap from the list / DexScreener row
        if c.get('mc') and c.get('price'):
            return dict(mc=c['mc'], price=c['price'], sym=c.get('sym'))
        return i or {}

    def run(self):
        try:
            self._run()
        except Exception as e:
            self.err = f'{type(e).__name__} {str(e)[:80]}'
        self.done = True

    def _pick_chain(self):                         # smooth weighted round robin over the chains
        for c, w in DISC_WEIGHT.items():
            self.credit[c] += w
        c = max(self.credit, key=self.credit.get)
        self.credit[c] -= sum(DISC_WEIGHT.values())
        return c

    def _seed(self):
        if not DS.ok():
            return
        seeds = [s for s in ds_seeds() if f'{s[0]}|{s[1]}' not in self.cand]
        _stat('ds_seeds', len(seeds))
        by = {}
        for chain, ca in seeds:
            by.setdefault(chain, []).append(ca)
        for chain, cas in by.items():
            for i in range(0, min(len(cas), 90), 30):
                if not self.alive():
                    return
                ingest(chain, ds_tokens(chain, cas[i:i + 30]), self.disc, self.cand, self.fresh, 'dexscreener',
                       int(time.time()))

    def _refresh_due(self, now):
        due = {}
        for k, c in self.cand.items():
            age = now - (c.get('created') or c.get('ts0') or now)
            iv = 180 if age < 6 * 3600 else 360 if age < 24 * 3600 else 900
            if now - (c.get('at') or 0) >= iv and not (c.get('promoted') and c.get('eb', {}).get('fin')
                                                       and age > 24 * 3600):
                due.setdefault(k.split('|', 1)[0], []).append((c.get('at') or 0, k.split('|', 1)[1]))
        return {ch: [ca for _, ca in sorted(v)] for ch, v in due.items()}

    def _refresh(self, gt_ok):
        """Re-price tracked candidates: DexScreener (30 per call, free of the GT budget); GeckoTerminal
        tokens/multi (30 per call) for Robinhood or when DexScreener is down."""
        now = int(time.time())
        n_gt = 0
        for chain, cas in self._refresh_due(now).items():
            for i in range(0, min(len(cas), 300), 30):
                if not self.alive():
                    return n_gt
                chunk = cas[i:i + 30]
                rows = ds_tokens(chain, chunk) if DS.ok() and chain in DS_CHAIN else None
                if rows is None or (not rows and not DS.ok()):
                    if not gt_ok or n_gt >= 2:
                        break
                    n_gt += 1
                    token_info(chain, chunk, self.tokens)
                    _stat('gt_refresh')
                    rows = []
                    for ca in chunk:
                        inf = self.tokens.get(f'{chain}|{ca}') or {}
                        if inf.get('at') == NOW:
                            rows.append(dict(ca=ca, mc=inf.get('mc') or 0, liq=inf.get('liq'),
                                             created=inf.get('created'), pool=inf.get('pool'), sym=inf.get('sym'),
                                             price=inf.get('price')))
                else:
                    _stat('ds_refresh')
                for ca in chunk:                     # not listed any more / no answer: do not ask again this round
                    c = self.cand.get(f'{chain}|{ca}')
                    if c:
                        c['at'] = now
                ingest(chain, rows, self.disc, self.cand, self.fresh, 'refresh', now)
                for x in rows:                       # a mined token's new high counts for its scoring
                    t = self.toks.get(f"{chain}|{x['ca']}")
                    if t and (x.get('mc') or 0) > (t.get('peak') or 0):
                        t['peak'], t['peak_ts'] = x['mc'], now
                    if t and x.get('mc') and x.get('price'):
                        t['sup'] = x['mc'] / x['price']
        return n_gt

    def _early(self, t_budget):
        """On-chain earliest buyers of EVM tokens that crossed $500K within 48h of launch."""
        t_end = time.time() + t_budget
        now = int(time.time())
        todo = sorted((k for k, c in self.cand.items() if k.split('|', 1)[0] in EVM and (c.get('ath') or 0) >= DISC_MIN_MC
                       and now - (c.get('created') or now) < CAND_MAX_AGE and not (c.get('eb') or {}).get('used')
                       and k not in self.scored), key=lambda k: -(self.cand[k].get('ath') or 0))
        for k in todo[:6]:
            if time.time() > t_end or not self.alive():
                return
            chain, ca = k.split('|', 1)
            c = self.cand[k]
            if not evm_early_buyers(chain, ca, c, budget_s=min(15, t_end - time.time())):
                continue
            c['eb']['used'] = 1
            tok = early_buyers_tok(chain, ca, c) if c['eb'].get('fin') == 'ok' else None
            c['eb'] = dict(fin=c['eb'].get('fin'), used=1)        # drop the raw logs: state stays small
            if not tok:
                continue
            old = self.toks.get(k)
            if old:                                  # merge with what the trade polls already saw
                for w, v in tok['buys'].items():
                    if w not in old['buys']:             # a trade-poll row (real usd) is never replaced
                        old['buys'][w] = v
                if len(old['buys']) > MINE_BUYS:
                    old['buys'] = dict(sorted(old['buys'].items(), key=lambda kv: kv[1][0])[:MINE_BUYS])
                if tok['peak'] > (old.get('peak') or 0):
                    old['peak'], old['peak_ts'] = tok['peak'], tok['peak_ts']
                old['src'] = 'chain+trades'
            else:
                self.toks[k] = tok

    def _run(self):
        mine_admit(self.toks, list(FRESH), self.scored)     # what the lists before the chain scans found
        self._seed()
        t_seed = time.time()
        early_left = 60.0                          # seconds of on-chain early-buyer work per pass
        k = 0
        while self.alive():
            k += 1
            now = int(time.time())
            if DS.ok() and time.time() - t_seed > 120:
                self._seed()
                t_seed = time.time()
            slot = k % 5                             # of every 5 GT calls: 2 lists, 2 trade polls, 1 refresh/early
            if slot in (1, 3):
                chain = self._pick_chain()
                gt_list(chain, _next_path(self.rot, chain), self.disc, self.cand, self.fresh)
                mine_admit(self.toks, self.fresh, self.scored)
            elif slot in (2, 4):
                due = mine_due(self.toks, now, 1)
                if due:
                    key = due[0]
                    mine_poll(key, self.toks[key], self.info(key))
                else:
                    chain = self._pick_chain()
                    gt_list(chain, _next_path(self.rot, chain), self.disc, self.cand, self.fresh)
            else:
                self._refresh(gt_ok=True)
                if early_left > 5:
                    t0 = time.time()
                    self._early(min(early_left, 25))
                    early_left -= time.time() - t0
            time.sleep(0.6)                          # leave GT slots for the main thread (and a 429 margin)
        self.gt_used = GT.calls - self.gt0

    def merge(self, st, mine, tokens, disc):
        """Main thread, after join(): adopt the worker's copies."""
        st['disc_rot2'] = self.rot
        st['cand'] = self.cand
        mine['tok'] = self.toks
        for k, v in self.tokens.items():
            if v.get('at') == NOW:
                old = tokens.get(k) or {}
                v['peak'] = max(old.get('peak') or 0, v.get('peak') or 0) or None
                if old.get('created') and (not v.get('created') or old['created'] < v['created']):
                    v['created'] = old['created']
                tokens[k] = v
        for k, r in self.disc.items():
            if k in disc:
                d = disc[k]
                for f in ('first_sight', 'first_sight_mc', 'found_by', 'pool', 'created'):
                    if r.get(f) and not d.get(f):
                        d[f] = r[f]
                d.update(sym=r.get('sym') or d.get('sym'), mc=r['mc'], ath=max(r.get('ath') or 0, d.get('ath') or 0),
                         seen=NOW)
            else:
                disc[k] = r
        FRESH.extend(self.fresh)


def prune_cand(st):
    st.pop('disc_rot', None)                         # rotation of the old 6-list discovery
    now = int(time.time())
    cand = st.get('cand') or {}
    for k in list(cand):
        c = cand[k]
        age = now - (c.get('created') or c.get('ts0') or now)
        if age > CAND_MAX_AGE + 3600 or (age > 6 * 3600 and (c.get('mc') or 0) < 15_000 and not c.get('promoted')):
            cand.pop(k)
    if len(cand) > CAND_CAP:
        for k in sorted(cand, key=lambda k: (bool(cand[k].get('promoted')), cand[k].get('ath') or 0))[:len(cand) - CAND_CAP]:
            cand.pop(k)


def mine_trades(mine, tokens, watched):
    """Who buys young tokens early, and did the token run after them? From GeckoTerminal trade lists (any wallet,
    $50+), polled while each token is under 12h old. A token is scored once it is 24h old: a buyer 'hit' if the
    token later reached 2x its entry market cap (and at least $100K) after it bought. Wallets that hit again and
    again, and the wallets that buy alongside them in the same seconds, become auto-found teams."""
    toks = mine.setdefault('tok', {})
    scored = mine.setdefault('scored', {})           # tokens already scored: never counted twice
    mine_admit(toks, FRESH, scored)
    young = mine_due(toks, int(time.time()), 4 if left() < 60 else 10)   # a few every pass even when out of time
    by_chain = {}
    for key in young:
        if not toks[key].get('sup') and (tokens.get(key) or {}).get('at') != NOW:
            by_chain.setdefault(key.split('|', 1)[0], []).append(key.split('|', 1)[1])
    for chain, cas in by_chain.items():               # price + supply, to turn each trade into a market cap
        token_info(chain, cas, tokens)
    for key in young:
        if left() < 15:
            break
        mine_poll(key, toks[key], tokens.get(key) or {})
    for key, t in toks.items():                      # every pass: the current market cap may be a new high
        info = tokens.get(key) or {}
        if info.get('mc') and info.get('at') == NOW and info['mc'] > (t.get('peak') or 0):
            t['peak'], t['peak_ts'] = info['mc'], NOW
    # score tokens that are a day old
    mw = mine.setdefault('w', {})                    # wallet -> [hits, tries, chain, last_ts, [best hits]]
    pairs = mine.setdefault('pairs', {})
    for key in [k for k, v in toks.items() if NOW - v['created'] >= 24 * 3600]:
        t = toks.pop(key)
        scored[key] = NOW
        chain = key.split('|', 1)[0]
        peak, pts = t.get('peak') or 0, t.get('peak_ts') or 0
        hitters = []
        for w, (ts, usd, e) in t['buys'].items():
            if not usd:                              # on-chain earliest buyers of a known winner (usd 0): a
                eh = mine.setdefault('eh', {})       # winners-only sample would inflate hit rates (sniper bots
                if peak >= 100_000 and ts <= pts and e and peak / e >= 2:   # become 'crews'): counted apart
                    r0 = eh.setdefault(w, [0, chain, 0])
                    r0[0] += 1
                    r0[2] = max(r0[2], ts)
                continue
            row = mw.setdefault(w, [0, 0, chain, 0, []])
            row[1] += 1
            row[3] = max(row[3], ts)
            if peak >= 100_000 and ts <= pts and e and peak / e >= 2:
                row[0] += 1
                row[4] = (row[4] + [[t.get('sym') or key[-6:], round(peak / e, 1)]])[-5:]
                hitters.append((ts, w))
        hitters.sort()
        for i in range(len(hitters)):                # bought within 10 s of each other, and both later hit
            for j in range(i + 1, min(len(hitters), i + 12)):
                if hitters[j][0] - hitters[i][0] > 10:
                    break
                pk = '|'.join(sorted((hitters[i][1], hitters[j][1])))
                pairs[pk] = pairs.get(pk, 0) + 1
    for key in [k for k, v in scored.items() if NOW - v > 4 * 86400]:
        scored.pop(key)
    eh = mine.get('eh')
    if isinstance(eh, dict) and len(eh) > 5000:
        mine['eh'] = dict(sorted(eh.items(), key=lambda kv: (-kv[1][0], -kv[1][2]))[:5000])
    if len(mw) > 20000:                              # forget one-off wallets that never hit
        for w in sorted(mw, key=lambda w: (mw[w][0], mw[w][3]))[:len(mw) - 20000]:
            mw.pop(w)
    for pk in [k for k in pairs if any(x not in mw for x in k.split('|'))]:
        pairs.pop(pk)
    if len(pairs) > 60000:                           # size guard (mine.json is committed every pass): with 4x the
        keep = sorted(pairs.items(), key=lambda kv: -kv[1])[:60000]   # trade polls and 200 buyers a token the
        pairs.clear()                                # pair list grows much faster; repeat pairs are what count
        pairs.update(keep)
    # build auto teams
    good = {w for w, r in mw.items() if r[0] >= 3 and r[0] / max(1, r[1]) >= 0.5 and w not in watched
            and not infra_of(w)}
    parent = {w: w for w in good}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x
    for pk, n in pairs.items():
        a, b = pk.split('|')
        if n >= 2 and a in good and b in good:
            parent[find(a)] = find(b)
    clusters = {}
    for w in good:
        clusters.setdefault(find(w), []).append(w)
    teams = []
    for ws in clusters.values():
        ws.sort(key=lambda w: -mw[w][0])
        hits = max(mw[w][0] for w in ws)
        tries = max(mw[w][1] for w in ws)
        best = sorted([h for w in ws for h in mw[w][4]], key=lambda h: -h[1])[:3]
        gid = 'AUTO:' + f'{zlib.crc32("".join(sorted(ws)).encode()):08x}'[:6]
        teams.append(dict(id=gid, chain=mw[ws[0]][2], wallets=ws[:12], hits=hits, tries=tries, best=best,
                          rate=round(hits / max(1, tries), 2)))
    teams.sort(key=lambda t: (-t['hits'], -t['rate']))
    mine['teams'] = teams[:120]
    return mine['teams']


def add_auto_teams(groups, watch, mine):
    """Auto-found teams join the watch list. They drive signals only with 4+ hits at 60%+, and then still
    have to pass the live copy / peak gates like every other team."""
    have = {g['id'] for g in groups}
    new = []
    for t in mine.get('teams', []):
        if t['id'] in have:
            continue
        w0 = [w for w in t['wallets'] if not infra_of(w)]
        if not w0:
            continue
        g = dict(id=t['id'], chain=t['chain'], kind='auto', tier='A', name=f"Auto-found crew ({len(w0)})",
                 n=len(w0), winners=t['hits'], failed=t['tries'] - t['hits'], profit=0, seed_last_ts=None,
                 wallets=[dict(w=w, role='member') for w in w0],
                 legit=1 if t['hits'] >= 4 and t['rate'] >= 0.6 else 0, auto_best=t['best'])
        new.append(g)
        for w in w0:
            lst = watch.setdefault(t['chain'], {}).setdefault(w, [])
            if t['id'] not in lst:
                lst.append(t['id'])
    for g in label_groups(new):
        g['style'] = 'auto-found: early on tokens that ran'
        g['about'] = ('Found by the scanner itself: these wallets bought early ($50+) on young tokens that went on to '
                      '2x+ after them, again and again' + (', and buy in the same seconds as each other' if g['n'] > 1 else '') + '.')
        groups.append(g)
    return groups


def stable_auto_ids(teams, prev):
    """Keep an auto-found team's id when its wallets change a little between passes (one wallet joins, one leaves),
    so its history, its legit flag and its place in fast.py's targets carry over. A new team takes the id of the
    previous team on the same chain it shares most wallets with (at least half of the smaller one); exact matches
    keep their own id first, and no id is ever given to two teams."""
    try:
        prev = [p for p in prev or [] if isinstance(p, dict) and p.get('id') and p.get('wallets')]
        new_ids = {t['id'] for t in teams}
        used = {t['id'] for t in teams if t['id'] in {p['id'] for p in prev}}       # exact matches
        cand = []
        for i, t in enumerate(teams):
            if t['id'] in used:
                continue
            tw = set(t.get('wallets') or [])
            for p in prev:
                if p['id'] in new_ids or p.get('chain') != t.get('chain'):
                    continue
                pw = set(p['wallets'])
                ov = len(tw & pw)
                if ov and ov * 2 >= min(len(tw), len(pw)):
                    cand.append((-ov, i, p['id']))
        cand.sort()
        moved = set()
        for _, i, pid in cand:
            if i in moved or pid in used:
                continue
            teams[i]['id'] = pid
            used.add(pid)
            moved.add(i)
    except Exception as e:
        ERRORS.append(f'auto ids: {type(e).__name__} {str(e)[:60]}')
    return teams


KOL_ORDER = ['Follow', 'Watch', 'Not enough data', "Don't follow", 'Exit liquidity', 'Avoid: dump ring']


def kol_followups(kmoves, tokens):
    """Market cap 1h and 6h after each KOL buy: what someone who copied it and held would have."""
    need = {}
    for m in kmoves:
        if m['side'] != 'buy' or not m.get('mc'):
            continue
        age = NOW - m['ts']
        for h, key in ((1, 'mc_1h'), (6, 'mc_6h')):
            if key not in m and h * 3600 <= age <= (h + 4) * 3600:
                need.setdefault(m['chain'], {})[m['ca']] = 1
    for chain, cas in need.items():
        if left() < SCAN_RESERVE / 2:
            break
        token_info(chain, list(cas)[:120], tokens)
    for m in kmoves:
        if m['side'] != 'buy' or not m.get('mc'):
            continue
        age = NOW - m['ts']
        for h, key in ((1, 'mc_1h'), (6, 'mc_6h')):
            if key not in m and h * 3600 <= age <= (h + 4) * 3600:
                i = tokens.get(f"{m['chain']}|{m['ca']}") or {}
                if i.get('at') == NOW and i.get('mc'):
                    m[key] = i['mc']


def kol_rows(groups, kmoves, tokens, safe):
    """One row per KOL: research grade (30-day copy backtest + ring check), adjusted by what we see live."""
    rows = []
    by = {}
    for m in kmoves:
        for g in m['groups']:
            by.setdefault(g, []).append(m)
    for g in groups:
        if g.get('kind') != 'kol':
            continue
        ms = sorted(by.get(g['id'], []), key=lambda m: -m['ts'])
        buys = [m for m in ms if m['side'] == 'buy' and (m.get('usd') or 0) >= 100]
        first = {}
        for m in sorted(buys, key=lambda m: m['ts']):
            first.setdefault(m['ca'], m)
        r1 = [max(-1, min(m['mc_1h'] / m['mc'] - 1, 10)) for m in first.values() if m.get('mc_1h') and m.get('mc')]
        r6 = [max(-1, min(m['mc_6h'] / m['mc'] - 1, 10)) for m in first.values() if m.get('mc_6h') and m.get('mc')]
        med = lambda v: round(sorted(v)[len(v) // 2], 3) if v else None
        live = dict(n1=len(r1), med1=med(r1), win1=round(sum(x > 0 for x in r1) / len(r1), 2) if r1 else None,
                    mean1=round(sum(r1) / len(r1), 3) if r1 else None, n6=len(r6), med6=med(r6))
        grade, why = g.get('kol_grade') or 'Not enough data', [x for x in (g.get('kol_why') or '').split(';') if x]
        if len(r1) >= 8:                              # live results can lower a grade, or lift one we had no data for
            if grade == 'Follow' and (live['med1'] < -0.15 or live['mean1'] < -0.05):
                grade = 'Watch'
                why.insert(0, f"live: copies held 1h lost (median {live['med1']:+.0%} over {len(r1)} buys)")
            elif grade == 'Not enough data':
                grade = 'Watch' if live['med1'] >= 0 else "Don't follow"
                why.insert(0, f"live only: median {live['med1']:+.0%} 1h after {len(r1)} buys")
        risky = [m for m in buys[:20] if RISK_TOK.get(f"{m['chain']}|{m['ca']}")]
        if len(risky) >= 3 and grade not in ('Avoid: dump ring',):
            why.insert(0, f'live: {len(risky)} of its recent buys had ring or insider dumping')
            if grade == 'Follow':
                grade = 'Watch'
        recent = []
        for m in buys[:8]:
            k = f"{m['chain']}|{m['ca']}"
            info = tokens.get(k) or {}
            bad, risk, fate = judge(info, safe.get(k), strict=False, key=k, ref_mc=m['mc']) if info else (None, [], None)
            ok = None if bad is None else not bad         # pumped and died is not a scam (user rule, Dec 24)
            recent.append(dict(ca=m['ca'], sym=m['sym'], ts=m['ts'], usd=m['usd'], mc=m['mc'], mc_now=info.get('mc'),
                               tradable=ok, risk=risk[:2], **({'fate': fate} if fate else {})))
        rows.append(dict(id=g['id'], name=g['name'], twitter=g.get('twitter'), chain=g['chain'], wallets=g['wallets'],
                         grade=grade, why=why[:5], research=g.get('kol_stats') or {}, live=live,
                         buys_3d=sum(1 for m in buys if NOW - m['ts'] < 3 * 86400),
                         last_buy=buys[0]['ts'] if buys else None, recent=recent))
    rows.sort(key=lambda r: (KOL_ORDER.index(r['grade']) if r['grade'] in KOL_ORDER else 9,
                             -((r['research'] or {}).get('copy5_mean') or -9)))
    return rows


# ---------------------------------------------------------------- old wallets waking up
WOKE_DAYS = 30          # a buy after this many days without any activity we saw is tagged "woke up after N days"
LAST_SEEN_CAP = 30000


def last_seen_boot(moves, kmoves, mine):
    """First run only: per-wallet last activity from the one-off history file (data/last_seen_boot.json, built from
    the git history of the page data), the moves on the page, and team mining."""
    ls = {w: int(t) for w, t in (load(os.path.join(DATA, 'last_seen_boot.json'), {}).get('w') or {}).items()}
    for m in moves + kmoves:
        w = m['wallet'] if m['chain'] == 'Solana' else m['wallet'].lower()
        if m['ts'] > ls.get(w, 0):
            ls[w] = m['ts']
    for w, r in (mine.get('w') or {}).items():
        try:
            if r[3] and r[3] > ls.get(w, 0):
                ls[w] = int(r[3])
        except Exception:
            pass
    return ls


def touch_activity(ls, m):
    """Record one move as activity; a buy after WOKE_DAYS+ of nothing gets m['woke'] = days."""
    w = m['wallet'] if m['chain'] == 'Solana' else m['wallet'].lower()
    prev = ls.get(w)
    if m['side'] == 'buy' and prev and 'woke' not in m and m['ts'] - prev >= WOKE_DAYS * 86400:
        m['woke'] = int((m['ts'] - prev) // 86400)
    if m['ts'] > (prev or 0):
        ls[w] = int(m['ts'])


def note_activity(ls, newmoves, watched):
    """ls: wallet -> last activity we saw (or when we started watching it). Tags each buy that comes after
    WOKE_DAYS+ of nothing with m['woke'] = days, then records every move as activity."""
    for m in sorted(newmoves, key=lambda m: m['ts']):
        touch_activity(ls, m)
    for w in watched:
        ls.setdefault(w, NOW)                        # newly watched: its quiet time counts from now
    for w in [w for w in ls if w not in watched]:
        ls.pop(w)
    if len(ls) > LAST_SEEN_CAP:
        for w in sorted(ls, key=ls.get)[:len(ls) - LAST_SEEN_CAP]:
            ls.pop(w)
    return ls


# ---------------------------------------------------------------- main
def main():
    groups, watch = load_seed()                              # teams + wallets from the research
    load_flags(groups, watch)                                # research flags + KOL dump-ring wallets
    mine = load(os.path.join(DATA, 'mine.json'), {})         # team mining state (who buys early, who hits)
    try:
        groups = add_auto_teams(groups, watch, mine)
    except Exception as e:
        ERRORS.append(f'auto teams: {type(e).__name__} {str(e)[:80]}')
    st = load(os.path.join(DATA, 'state.json'), {})
    try:                                             # start from the GT per-minute cap last pass learned (+2)
        if st.get('gt_cap'):
            GT.cap = max(GT.cap_min, min(GT.cap_max, int(st['gt_cap']) + 2))
    except Exception:
        pass
    tokens = st.setdefault('tokens', {})
    for k, v in tokens.items():                      # cached rows from before the Robinhood 0.0 fix (token_info)
        if isinstance(v, dict) and liq_zero_unknown(k.split('|', 1)[0], v):
            v['liq'] = None
    moves = load(os.path.join(OUT, 'moves.json'), {}).get('rows', [])
    kmoves = load(os.path.join(OUT, 'kol_moves.json'), {}).get('rows', [])   # KOL wallets: kept apart from teams
    kol_ids = {g['id'] for g in groups if g.get('kind') == 'kol'}
    auto_flags(groups, moves, tokens)
    alerts = load(os.path.join(OUT, 'alerts.json'), {}).get('rows', [])
    disc = {f"{r['chain']}|{r['ca']}": r for r in load(os.path.join(OUT, 'discovery.json'), {}).get('rows', [])}

    newmoves = []
    # proven = graded Elite/Strong/Tested or early on a lasting token; these drive buy signals
    good_ids = {g['id'] for g in groups if (g['grade'] in ('Elite', 'Strong', 'Tested') or g.get('legit'))
                and not g.get('flag')}                       # flagged dumpers and rings never drive signals
    proven = {}
    for chain, ws in watch.items():
        proven[chain] = {w for w, gids in ws.items() if any(x in good_ids for x in gids)}
    mirror_evm(watch, proven, good_ids)
    evm_order = ['Robinhood', 'BSC', 'Base', 'Ethereum'] + list(NEW_CHAINS)
    k = st.get('pass_n', 0) % len(evm_order)                       # rotate so no chain is always last in line
    st['pass_n'] = st.get('pass_n', 0) + 1
    chains_order = ['Solana'] + evm_order[k:] + evm_order[:k]
    # fresh launches first: the new / trending lists feed both discovery and team mining. Done before the chain
    # scans so a slow pass can never skip them (it did, and mining silently collected nothing).
    t_disc = time.time() + 25
    dorder = ['Solana', 'Robinhood', 'BSC', 'Base', 'Ethereum'] + list(NEW_CHAINS)
    dk = st.get('pass_n', 0) % len(dorder)                          # rotate: every chain gets new-launch lists
    for chain in dorder[dk:] + dorder[:dk]:
        if time.time() > t_disc:
            break
        try:
            discover(chain, disc, st)
        except Exception as e:
            ERRORS.append(f'discovery {chain}: {type(e).__name__}')
    worker = None
    try:                                             # more lists, refreshes and mining while the chains are scanned
        worker = DiscWorker(st, mine, tokens, stop_at=time.time() + max(0, left() - SCAN_RESERVE))
        worker.start()
    except Exception as e:
        worker = None
        ERRORS.append(f'discovery worker: {type(e).__name__} {str(e)[:80]}')
    cworker = None
    try:                                             # Dec 30: real peaks from candles for the coins on the boards
        cworker = CandleWorker(st, tokens, stop_at=time.time() + max(0, left() - SCAN_RESERVE))
        cworker.start()
    except Exception as e:
        cworker = None
        ERRORS.append(f'candle worker: {type(e).__name__} {str(e)[:80]}')
    sol_deadline = time.time() + 0.30 * max(60, left() - SCAN_RESERVE)   # Solana may not starve the EVM chains
    for i, chain in enumerate(chains_order):
        if left() < SCAN_RESERVE / 2:
            ERRORS.append(f'{chain}: skipped this pass (time budget)')
            continue
        # every chain left in this pass gets an equal share of the time that remains (at least 20 s)
        SLICE[0] = time.time() + max(20, (left() - SCAN_RESERVE) / max(1, len(chains_order) - i))
        try:
            if chain == 'Solana':
                scan_solana(list(watch.get('Solana', {})), st, newmoves, priority=proven.get('Solana', ()),
                            deadline=sol_deadline)
            elif chain in BLOCKSCOUT:
                ew = {w.lower(): gids for w, gids in watch.get(chain, {}).items()}
                ring_only = {w for w, gids in ew.items() if gids and all(g.startswith('RING:') for g in gids)}
                ew_tiers = [sorted(w for w in proven.get(chain, ()) if w.lower() in ew),        # proven teams
                            sorted(w for w in ew if w not in ring_only),                       # other teams
                            sorted(ring_only)]                                                 # dump-ring wallets
                ew_tiers[0] = [w.lower() for w in ew_tiers[0]]
                try:                                   # every watched ETH wallet, straight from the chain
                    pick = pick_rotating(ew_tiers, 400, st.setdefault('evm', {}).setdefault(chain, {}), 'wrot')
                    scan_evm_wide(chain, EVM[chain], pick, st, newmoves)   # teams first, the rest take turns
                except Exception as e:
                    ERRORS.append(f'{chain} wide: {type(e).__name__} {str(e)[:80]}')
                scan_blockscout(chain, list(ew), st, newmoves, tiers=ew_tiers)
            elif chain in ('BSC', 'Base'):
                try:
                    gb = {g['id']: g['winners'] + 5 * (g.get('legit') or 0) for g in groups if g['id'] in good_ids}
                    pw = watch.get(chain, {})
                    wide = sorted(proven.get(chain, ()), key=lambda w: (-max(gb.get(x, 0) for x in pw[w]), w))
                    wide = [w.lower() for w in wide]           # best teams only: these calls are slow. The 32
                    wide = pick_rotating([wide[:32], wide[32:]], 48,      # best always, the other proven take turns
                                         st.setdefault('evm', {}).setdefault(chain, {}), 'wrot')
                    scan_evm_wide(chain, EVM[chain], wide, st, newmoves)
                except Exception as e:
                    ERRORS.append(f'{chain} wide: {type(e).__name__} {str(e)[:80]}')
                scan_evm(chain, EVM[chain], [w.lower() for w in watch.get(chain, {})], st, newmoves,
                         contracts=bsc_contracts(st, moves, chain))
            else:
                scan_evm(chain, EVM[chain], [w.lower() for w in watch.get(chain, {})], st, newmoves)
        except Exception as e:
            ERRORS.append(f'{chain}: {type(e).__name__} {str(e)[:100]}')

    if cworker:
        cworker.halt.set()
        cworker.join(timeout=25)
        try:                                         # rows are published one assignment each: safe to merge
            st['cpk'] = dict(list(cworker.st['cpk'].items()))
            msf = st.setdefault('safe', {})
            for k, v in list(cworker.st['safe'].items()):
                if (v.get('at') or 0) > ((msf.get(k) or {}).get('at') or 0):
                    msf[k] = v
        except Exception as e:
            ERRORS.append(f'candle merge: {type(e).__name__}')
        if not cworker.done:
            ERRORS.append('candle worker overran: merged what it finished')
        ffm = st.get('fresh_first') or {}
        for k, (ts, paid, _secs) in list(cworker.paid.items()):
            f = ffm.get(k)
            if not f or f.get('ts') != ts or f.get('chk') in (1, 'paid'):
                continue
            f['chk'] = 1
            u0 = f.get('usd0') or f.get('usd')         # older entries: the usd value saved with the buy
            if paid and u0 and 0.05 < paid / u0 < 20:
                m0 = f.get('mc0') or f['mc']           # the MC the move was priced at (before any candle fix)
                f['mc0'], f['mc'] = m0, round(m0 * paid / u0)
                f['usd'], f['chk'] = round(paid), 'paid'
        if cworker.paid:
            print(f"  paid check: {len(cworker.paid)} EVM first buys, {sum(1 for v in cworker.paid.values() if v[1])} priced")
        if cworker.err:
            ERRORS.append(f'candle worker: {cworker.err}')
    if worker:
        worker.halt.set()
        worker.join(timeout=25)
        if worker.done:
            try:
                worker.merge(st, mine, tokens, disc)
            except Exception as e:
                ERRORS.append(f'discovery merge: {type(e).__name__} {str(e)[:80]}')
        else:
            ERRORS.append('discovery worker overran: its results were dropped this pass')
        if worker.err:
            ERRORS.append(f'discovery worker: {worker.err}')
    try:                                             # lists the BSC / Base scans fetched anyway
        now = int(time.time())
        for chain, r in SIDE_LISTS:
            data = (r or {}).get('data') if isinstance(r, dict) else None
            if isinstance(data, list):
                ingest(chain, [_gt_pool_row(chain, p) for p in data], disc, st.setdefault('cand', {}), FRESH,
                       'gt:contracts', now)
    except Exception as e:
        ERRORS.append(f'side lists: {type(e).__name__}')
    if worker:
        DSTATS.update(worker_gt=GT.calls - worker.gt0 if not worker.gt_used else worker.gt_used)
    # moves we could not price last time (token not indexed yet, rate limit) get another try for an hour
    newmoves = st.get('pending', []) + newmoves
    ls = None
    try:                                             # per-wallet last activity: tags old wallets waking up
        if not isinstance(st.get('last_seen'), dict) or not st['last_seen']:
            st['last_seen'] = last_seen_boot(moves, kmoves, mine)
        ls = st['last_seen']
    except Exception as e:
        ERRORS.append(f'last seen: {type(e).__name__} {str(e)[:80]}')
    newmoves.sort(key=lambda m: m['ts'])             # oldest first: the first buy after a long silence is the one tagged
    # token names / prices for everything new
    by_chain = {}
    for m in newmoves:
        by_chain.setdefault(m['chain'], []).append(m['ca'])
    for chain, cas in by_chain.items():
        need = [c for c in dict.fromkeys(cas)]
        token_info(chain, need, tokens, ds_px=True)      # Dec 30: the MC at a buy is the base of every x: real pool price
    sol_price = None
    if 'Solana' in by_chain:
        token_info('Solana', ['So11111111111111111111111111111111111111112'], tokens)
        sol_price = (tokens.get('Solana|So11111111111111111111111111111111111111112') or {}).get('price')

    have = {(m['chain'], m['tx'], m['wallet'], m['ca'], m['side']) for m in moves + kmoves}
    pending = []
    for m in newmoves:
        k = (m['chain'], m['tx'], m['wallet'], m['ca'], m['side'])
        if k in have:
            continue
        have.add(k)
        info = tokens.get(f"{m['chain']}|{m['ca']}") or {}
        sym = info.get('sym') or '?'
        if sym.upper() in BASE_SYMBOLS:
            continue
        if m['chain'] == 'Solana':
            amount = m['amount']
            if abs(m.get('stable', 0)) >= 1:
                usd = abs(m['stable'])
            elif sol_price and abs(m.get('sol', 0)) > 0.01:      # above token-account rent and fees
                usd = abs(m['sol']) * sol_price
            else:
                usd = None
        else:
            dec = info.get('dec')
            amount = int(m['raw']) / (10 ** int(dec)) if dec is not None else None
            usd = None
        if usd is None and amount is not None and info.get('price'):
            usd = amount * info['price']
        if usd is None:
            have.discard(k)
            if NOW - m['ts'] < 3600:
                pending.append(m)          # try again next pass
            continue                       # unpriced after an hour: airdrop spam / unknown token
        if usd < 5:
            continue                       # dust and rounding noise
        if ls is not None:                 # only real (priced) moves count as activity: unpriced airdrop spam
            try:                           # must not reset a wallet's quiet time
                touch_activity(ls, m)
            except Exception as e:
                ERRORS.append(f'last seen: {type(e).__name__}')
        gids = watch.get(m['chain'], {}).get(m['wallet'] if m['chain'] == 'Solana' else m['wallet'].lower()) \
            or watch.get(m['chain'], {}).get(m['wallet'], [])
        mc_row = info.get('mc')
        if m['chain'] == 'Solana' and amount and usd and info.get('mc') and info.get('price') and \
                (abs(m.get('stable', 0)) >= 1 or abs(m.get('sol', 0)) > 0.01):
            mt = usd / amount * (info['mc'] / info['price'])   # Dec 30: the MC of the trade itself (what was paid per
            if 0.05 < mt / info['mc'] < 20:                    # token), not the MC minutes later when we priced it
                mc_row = mt
        row = dict(chain=m['chain'], wallet=m['wallet'], groups=gids, ts=m['ts'], side=m['side'],
                   ca=m['ca'], sym=sym, usd=round(usd, 2) if usd else None,
                   mc=mc_row, tx=m['tx'], new=NOW)
        if m.get('woke'):
            row['woke'] = m['woke']                # days without any activity we saw before this buy
        team_ids = [g for g in gids if g not in kol_ids]
        if team_ids and len(team_ids) < len(gids):
            kmoves.append(dict(row, groups=[g for g in gids if g in kol_ids]))
            row['groups'] = team_ids
        if team_ids:
            moves.append(row)
        else:
            kmoves.append(row)

    st['pending'] = pending[-500:]
    if ls is not None:
        try:
            note_activity(ls, [], {w for c in watch.values() for w in c})   # new wallets start now; prune; cap
        except Exception as e:
            ERRORS.append(f'last seen: {type(e).__name__} {str(e)[:80]}')
    cut = NOW - KEEP_DAYS * 86400
    moves = [m for m in moves if m['ts'] >= cut]
    moves.sort(key=lambda m: -m['ts'])
    moves = moves[:6000]
    moves = drop_bots(moves, st)
    kmoves = [m for m in kmoves if m['ts'] >= cut and m['side'] != 'internal']
    kmoves.sort(key=lambda m: -m['ts'])
    kmoves = kmoves[:6000]
    risk_tokens(moves, {g['id']: g for g in groups}, tokens)

    # group status from the freshest move
    gl = {}
    for m in moves:
        if m['side'] == 'internal':
            continue
        for g in m['groups']:
            if g not in gl or m['ts'] > gl[g]['ts']:
                gl[g] = m
    stars = load_stars()
    out_groups = []
    for g in groups:
        r = dict(g)
        lm = gl.get(g['id'])
        last_ts = lm['ts'] if lm else g.get('seed_last_ts')
        if lm:
            r.update(last_side=lm['side'], last_sym=lm['sym'], last_ca=lm['ca'])
        r['last_ts'] = last_ts
        age = NOW - last_ts if last_ts else None
        r['status'] = ('dormant' if age is None else 'live' if age < 3600 else 'active' if age < 86400
                       else 'recent' if age < 3 * 86400 else 'quiet' if age < 30 * 86400 else 'dormant')
        r['buys_7d'] = sum(1 for m in moves if g['id'] in m['groups'] and m['side'] == 'buy')
        out_groups.append(r)

    # alerts (Dec 24 audit): only proven, unflagged teams raise one. 2+ wallets of one such team, or 2+ INDEPENDENT
    # such teams (teams sharing a wallet are one operator; auto-found crews count as one), buying ($50+) the same
    # token within 6 h. Dump rings, flagged teams and unproven crews never raise an alert: their buys show on Hot
    # as warnings. A proven-team alert on a token that fails the scam / dump-ring checks is kept as level 'warning'
    # (tradable false: hidden by default on the page, shown with the reason when risky tokens are switched on).
    gname = {g['id']: g['short'] for g in groups}
    gwal = {g['id']: {(w.get('w') if isinstance(w, dict) else w) for w in g.get('wallets') or []} for g in groups}
    live_prev = {r['id']: r for r in load(os.path.join(OUT, 'groups.json'), {}).get('rows', []) if r.get('id')}
    alert_ids = alert_teams(groups, good_ids, live_prev)
    for r in out_groups:
        r['alert_grade'] = r['id'] in alert_ids
        lv = live_prev.get(r['id']) or {}
        r['star'], r['star_why'] = star_of(r, stars, lv)
        r['poor_live'] = live_poor(lv) or None
    if left() > 120:
        try:
            wb = watch_book(out_groups, moves, gwal, budget_s=min(45, left() - 90))
            if wb:
                save(os.path.join(OUT, 'watch.json'), wb)
        except Exception as e:
            ERRORS.append(f'watch book: {type(e).__name__} {str(e)[:80]}')
    win = NOW - 6 * 3600
    buys = {}
    for m in moves:
        if m['side'] != 'buy' or m['ts'] < win or (m.get('usd') or 0) < 50:
            continue
        gs = [g for g in m['groups'] if g in alert_ids]
        if not gs:
            continue
        b = buys.setdefault((m['chain'], m['ca']), dict(sym=m['sym'], mc=m['mc'], by={}, usd=0, first=m['ts']))
        for g in gs:
            b['by'].setdefault(g, set()).add(m['wallet'])
        b['usd'] += m['usd'] or 0
        b['first'] = min(b['first'], m['ts'])

    def eligible(a):                                 # rows from earlier passes are re-judged by today's rules
        if a.get('kind') == 'group':
            return a.get('group') in alert_ids
        gs = [g for g in a.get('groups') or [] if g in alert_ids]
        return len(team_clusters(gs, gwal)) >= 2
    akeys = {(a['chain'], a['ca'], a['kind'], a.get('group', '')): a for a in alerts if eligible(a)}
    dropped_old = len(alerts) - len(akeys)
    for (chain, ca), b in buys.items():
        cl = team_clusters(list(b['by']), gwal, b['by'])
        multi = sorted(g for c in cl for g in c[0]) if len(cl) >= 2 and len(set().union(*b['by'].values())) >= 2 else []
        for g, ws in b['by'].items():
            if len(ws) >= 2:
                k = (chain, ca, 'group', g)
                a = akeys.get(k) or dict(chain=chain, ca=ca, kind='group', group=g, first_alert=NOW, mc_at_alert=b['mc'])
                a.update(sym=b['sym'], mc=b['mc'], wallets=len(ws), group_name=gname.get(g, g),
                         usd=round(b['usd'], 2), first_buy=b['first'], updated=NOW, rule=2)
                akeys[k] = a
        if multi:
            k = (chain, ca, 'multi', '')
            a = akeys.get(k) or dict(chain=chain, ca=ca, kind='multi', group='', first_alert=NOW, mc_at_alert=b['mc'])
            a.update(sym=b['sym'], mc=b['mc'], groups=multi[:12], n_groups=len(cl), n_teams=len(multi),
                     group_names=[gname.get(g, g) for g in multi[:6]],
                     usd=round(b['usd'], 2), first_buy=b['first'], updated=NOW, rule=2)
            akeys[k] = a
    alerts = [a for a in akeys.values() if a['first_alert'] >= cut]
    if dropped_old:
        print(f'  alerts: {dropped_old} older rows from rings / unproven / overlapping crews dropped')
    # refresh market caps of alerted tokens so the page shows what happened next
    for chain in GT_NET:
        cas = [a['ca'] for a in alerts if a['chain'] == chain and NOW - a.get('updated', 0) < 2 * 86400]
        if cas and left() > 60:
            token_info(chain, cas[:60], tokens)
    sym_book(tokens, disc.values())                  # names seen lately: copycat check in tradable()
    for a in alerts:
        k = f"{a['chain']}|{a['ca']}"
        info = tokens.get(k) or {}
        sf = (st.get('safe') or {}).get(k)
        if info and not sf and NOW - a['first_alert'] < 6 * 3600:
            sf = safety(a['chain'], a['ca'], st, budget=24)   # few alerts now: every fresh one gets the holder check
        if info:
            a.update(token_extra(info))
            a.update(alert_verdict(a, info, sf, k))
            level, notes = alert_level(a['risk'], sf, a.get('mc_at_alert') or info.get('mc'))
            a.update(level=level, notes=notes, warn=WARN_TOK.get(k) or [],
                     liq=info.get('liq'), holders=(sf or {}).get('holders'), top10=(sf or {}).get('top10'))
        if info.get('mc'):
            a['mc_now'] = info['mc']
            a.setdefault('mc_at_alert', a.get('mc') or info['mc'])
            a['peak_mc'] = max(a.get('peak_mc') or 0, info['mc'])
    alerts.sort(key=lambda a: -a.get('updated', 0))

    # hot board: every token our teams bought in the last 7 days, and how it has done since the first team buy
    since3 = NOW - 7 * 86400
    hot = {}
    for m in sorted(moves, key=lambda m: m['ts']):
        if m['side'] == 'internal' or m['ts'] < since3:
            continue
        k = f"{m['chain']}|{m['ca']}"
        h = hot.setdefault(k, dict(chain=m['chain'], ca=m['ca'], sym=m['sym'], first_buy=None, mc_first=None,
                                   buy_usd=0.0, sell_usd=0.0, buys=0, sells=0, wallets=set(), groups=set(),
                                   last=0, buys_6h=0, usd_6h=0.0, groups_6h=set(), tb={}))
        h['last'] = max(h['last'], m['ts'])
        for g in m['groups']:                       # Dec 31 (user): per team, when it bought, at what MC, how much
            t = h['tb'].setdefault(g, dict(g=g, ts=None, mc=None, usd=0.0, buys=0, w=set(), sells=0, sold=0.0, last=0))
            t['last'] = max(t['last'], m['ts'])
            if m['side'] == 'buy':
                if t['ts'] is None:
                    t['ts'], t['mc'] = m['ts'], m.get('mc')
                t['buys'] += 1
                t['usd'] += m.get('usd') or 0
                t['w'].add(m['wallet'])
            else:
                t['sells'] += 1
                t['sold'] += m.get('usd') or 0
        if m['side'] == 'buy':
            if h['first_buy'] is None:
                h['first_buy'], h['mc_first'] = m['ts'], m.get('mc')
            h['buys'] += 1
            h['last_buy'] = m['ts']
            h['buy_usd'] += m.get('usd') or 0
            h['wallets'].add(m['wallet'])
            h['groups'].update(m['groups'])
            if m['ts'] >= NOW - 6 * 3600:
                h['buys_6h'] += 1
                h['usd_6h'] += m.get('usd') or 0
                h['groups_6h'].update(m['groups'])
        else:
            h['sells'] += 1
            h['sell_usd'] += m.get('usd') or 0
    hot = {k: h for k, h in hot.items() if h['first_buy']}
    for chain in GT_NET:
        cas = [h['ca'] for h in sorted(hot.values(), key=lambda h: -h['last']) if h['chain'] == chain][:150]
        if cas and left() > 50:
            token_info(chain, cas, tokens, ds_px=left() > 80)
    hrows = []
    gflag = {g['id']: g for g in groups if g.get('flag') or g.get('kind') == 'ring'}
    for h in hot.values():
        info = tokens.get(f"{h['chain']}|{h['ca']}") or {}
        mc_now = info.get('mc')
        chg = (mc_now / h['mc_first'] - 1) if (mc_now and h['mc_first']) else None
        sf = (st.get('safe') or {}).get(f"{h['chain']}|{h['ca']}")
        if not sf and any(g in good_ids for g in h['groups_6h']) and h['buys_6h']:
            sf = safety(h['chain'], h['ca'], st)
        # judged at the token's best moment (liquidity at first sight / peak), not its pool now: a coin that pumped
        # and died is 'died' (fate), not a scam; only real scam signals make it 'scam' (user rule, Dec 24)
        bad, why, fate = judge(info, sf, key=f"{h['chain']}|{h['ca']}", ref_mc=h['mc_first'])
        ok = not bad
        q, warn = hot_quality(h, ok, alert_ids, gflag, WARN_TOK.get(f"{h['chain']}|{h['ca']}"))
        warn += [w for w in why if w not in bad and w not in warn and not (fate and w in LIQ_WHY)]
        hrows.append(dict(tradable=ok, risk=why, quality=q, warn=warn, fate=fate, proven_6h=len(alert_ids & h['groups_6h']),
                          proven=len(alert_ids & h['groups']), holders=(sf or {}).get('holders'), top10=(sf or {}).get('top10'),
                          chain=h['chain'], ca=h['ca'], sym=info.get('sym') or h['sym'], first_buy=h['first_buy'],
                          last=h['last'], last_buy=h.get('last_buy'), mc_first=h['mc_first'], mc_now=mc_now,
                          change=round(chg, 4) if chg is not None else None, liq=info.get('liq'),
                          buy_usd=round(h['buy_usd'], 2), sell_usd=round(h['sell_usd'], 2), buys=h['buys'],
                          sells=h['sells'], n_wallets=len(h['wallets']), n_groups=len(h['groups']),
                          groups=sorted(h['groups'])[:8], buys_6h=h['buys_6h'], usd_6h=round(h['usd_6h'], 2),
                          groups_6h=sorted(h['groups_6h'])[:12],
                          team_buys=[dict(g=t['g'], ts=t['ts'], mc=round(t['mc']) if t['mc'] else None, usd=round(t['usd'], 2),
                                          buys=t['buys'], w=len(t['w']), sells=t['sells'], sold=round(t['sold'], 2), last=t['last'])
                                     for t in sorted(h['tb'].values(), key=lambda t: t['ts'] or 9e18) if t['ts']][:15],
                          **token_extra(info)))
    hrows.sort(key=lambda r: (QUALITY_ORDER.get(r['quality'], 9), bool(r.get('fate')), -(r['last_buy'] or 0)))   # the 800 kept: proven first, live before died

    # follower score: what copying each team would have done lately. The research grade measures who was early,
    # which also rewards wallets that dump on their followers; the backtest showed it does not predict this.
    mc_now = {f"{r['chain']}|{r['ca']}": r.get('mc_now') for r in hrows}
    # 7-day ledger of every team's first buy per token (moves.json only holds ~3 days, so it is kept in state):
    # [entry mc when we saw it, buy ts, highest mc after, sym, mc at the team's first sell, latest mc, chain]
    pk = st.setdefault('pk', {})
    for kk in [k for k, v in pk.items() if len(v) < 7]:
        pk.pop(kk)                                   # old format
    seen_mc = {}
    for m in moves:
        if m.get('mc'):
            seen_mc.setdefault(f"{m['chain']}|{m['ca']}", []).append((m['ts'], m['mc']))
    for m in sorted(moves, key=lambda m: m['ts']):
        key = f"{m['chain']}|{m['ca']}"
        for g in m['groups']:
            kk = f'{g}|{key}'
            if m['side'] == 'buy' and (m.get('usd') or 0) >= 50 and m.get('mc') and kk not in pk \
                    and NOW - m['ts'] <= 7 * 86400:
                pk[kk] = [m['mc'], m['ts'], m['mc'], m['sym'], None, m['mc'], m['chain']]
            elif m['side'] == 'sell' and kk in pk and pk[kk][4] is None and m['ts'] >= pk[kk][1] and m.get('mc'):
                pk[kk][4] = m['mc']                  # the team's first sell after its first buy
    hits, fol, cpy, pk_by = {}, {}, {}, {}
    for kk, row in list(pk.items()):
        e, ts, top, sym, out, last, chain = row
        if NOW - ts > 7 * 86400:
            pk.pop(kk)
            continue
        g, key = kk.split('|', 1)
        ca = key.split('|', 1)[1]
        now_mc = mc_now.get(key) or ((tokens.get(key) or {}).get('mc') if (tokens.get(key) or {}).get('at') == NOW else None)
        if now_mc:
            row[5] = now_mc
        later = [x for t, x in seen_mc.get(key, []) if t >= ts]
        row[2] = max([row[2], row[5] or 0] + later)
        if not e:
            continue
        hits.setdefault(g, []).append((round(row[2] / e, 1), sym, chain, ca))
        if NOW - ts < 1800:
            continue                                 # too fresh to judge
        pk_by.setdefault(g, []).append(row[2] / e - 1)
        if NOW - ts >= 3600 and row[5]:
            fol.setdefault(g, []).append(max(-1.0, min(row[5] / e - 1, 10.0)))
            cpy.setdefault(g, []).append(max(-1.0, min((row[4] or row[5]) / e - 1, 10.0)))

    def stat(v):
        v = sorted(v)
        return dict(n=len(v), med=round(v[len(v) // 2], 3), win=round(sum(x > 0 for x in v) / len(v), 2),
                    mean=round(sum(v) / len(v), 3))
    follow = {g: stat(v) for g, v in fol.items()}
    copy = {g: stat(v) for g, v in cpy.items()}
    peak = {g: dict(n=len(v), med=round(sorted(v)[len(v) // 2], 3), x2=round(sum(x >= 1 for x in v) / len(v), 2),
                    x15=round(sum(x >= 0.5 for x in v) / len(v), 2)) for g, v in pk_by.items()}
    for r in out_groups:
        if r['id'] in follow:
            r['follow'] = follow[r['id']]
        if r['id'] in copy:
            r['copy'] = copy[r['id']]
        if r['id'] in peak:
            r['peak'] = peak[r['id']]
        if r['id'] in hits:
            r['best'] = [dict(x=x, sym=sy, chain=c, ca=ca) for x, sy, c, ca in sorted(hits[r['id']], reverse=True)[:3]]
    # per-chain scorecard for the page: proven teams' buys in the last 7 days, from when a follower could get in
    card = {}
    for kk, (e, ts, top, sym, out, last, chain) in pk.items():
        if not e or NOW - ts < 1800 or kk.split('|', 1)[0] not in good_ids:
            continue
        c = card.setdefault(chain, dict(n=0, x15=0, x2=0, x5=0, teams=set()))
        c['n'] += 1
        c['x15'] += top / e >= 1.5
        c['x2'] += top / e >= 2
        c['x5'] += top / e >= 5
        c['teams'].add(kk.split('|', 1)[0])
    scorecard = {c: dict(n=v['n'], x15=v['x15'], x2=v['x2'], x5=v['x5'], teams=len(v['teams'])) for c, v in card.items()}
    frb = None
    if left() > 20:                                  # cheap: one DexScreener call per 30 coins, within its own budget
        try:
            frb = fresh_book(out_groups, pk, tokens, moves, st, good_ids, budget_s=max(8, min(35, left() - 15)))
            if frb:
                save(os.path.join(OUT, 'fresh.json'), frb)
        except Exception as e:
            ERRORS.append(f'fresh book: {type(e).__name__} {str(e)[:80]}')
    try:                                             # Dec 29: holder/honeypot check for every coin the site shows
        safe_book(frb if left() > 20 else None, st)
    except Exception as e:
        ERRORS.append(f'safe book: {type(e).__name__} {str(e)[:80]}')
    trusted = {g for g in alert_ids                  # after we could get in, their tokens kept running often enough
               if (((peak.get(g) or {}).get('n', 0) >= 5 and (peak[g]['x2'] >= 0.25 or peak[g]['med'] >= 0.5))
                   or copy_ok(copy.get(g)))
               and not ((copy.get(g) or {}).get('n', 0) >= 5 and copy[g]['med'] <= -0.5)}   # peaks they sold into

    # buy signals: proven teams putting real money into a fresh launch, not dust and not exits
    sigs = {f"{r['chain']}|{r['ca']}": r for r in load(os.path.join(OUT, 'signals.json'), {}).get('rows', [])}
    win2 = NOW - 2 * 3600
    cand = {}
    for m in moves:
        if m['ts'] < win2 or m['side'] == 'internal':
            continue
        if not any(g in good_ids for g in m['groups']):
            continue
        k = f"{m['chain']}|{m['ca']}"
        c = cand.setdefault(k, dict(chain=m['chain'], ca=m['ca'], sym=m['sym'], buy=0.0, sell=0.0, wallets=set(),
                                    teams=set(), first=m['ts'], big=0.0, woke=0))
        usd = m.get('usd') or 0
        if m['side'] == 'buy':
            if usd < 50:
                continue                              # dust
            c['woke'] = max(c['woke'], m.get('woke') or 0)
            c['buy'] += usd
            c['big'] = max(c['big'], usd)
            c['wallets'].add(m['wallet'])
            c['teams'].update(g for g in m['groups'] if g in good_ids)
            c['first'] = min(c['first'], m['ts'])
        else:
            c['sell'] += usd
    need = {}
    for c in cand.values():
        need.setdefault(c['chain'], []).append(c['ca'])
    for chain, lst in need.items():
        if left() > 45:
            token_info(chain, lst[:60], tokens)       # fresh price change and age before judging
    for k, c in cand.items():
        info = tokens.get(k) or {}
        state, age_h = token_state(info)
        if age_h is None or age_h > 24 or state == 'fading':
            continue
        sym0 = (info.get('sym') or c['sym'] or '').upper()
        if sym0 in BASE_SYMBOLS or 'USD' in sym0:
            continue                                  # stablecoins and base coins are not launches
        sf = safety(c['chain'], c['ca'], st)
        ok, why = tradable(info, sf, key=k)
        if not ok or not sf:
            continue                                  # never signal a coin we cannot show is real and sellable
        strong = (c['buy'] >= 300 and len(c['wallets']) >= 2) or c['big'] >= 500
        if not (c['teams'] & trusted):
            continue                                  # at least one team whose recent buys paid a follower
        if not strong or c['sell'] > 0.5 * c['buy']:
            continue
        r = sigs.get(k)
        if not r:
            r = dict(chain=c['chain'], ca=c['ca'], first_signal=NOW, mc_at_signal=info.get('mc'),
                     age_at_signal_h=round(age_h, 2), first_buy=c['first'], notified=False)
            sigs[k] = r
        r.update(trusted=sorted(c['teams'] & trusted)[:6], sym=info.get('sym') or c['sym'], buy_usd=round(c['buy'], 2), sell_usd=round(c['sell'], 2),
                 n_wallets=len(c['wallets']), teams=sorted(c['teams'])[:8], n_teams=len(c['teams']),
                 biggest=round(c['big'], 2), last_seen=NOW)
        if c['woke']:
            r['woke'] = max(r.get('woke') or 0, c['woke'])
    cas = {}
    for r in sigs.values():
        if NOW - r['first_signal'] < 3 * 86400:
            cas.setdefault(r['chain'], []).append(r['ca'])
    for chain, lst in cas.items():
        if left() > 40:
            token_info(chain, lst[:60], tokens)
    for k, r in sigs.items():
        info = tokens.get(k) or {}
        if info.get('mc'):
            r['mc_now'] = info['mc']
            r['peak_mc'] = max(r.get('peak_mc') or 0, info['mc'])
            if r.get('mc_at_signal'):
                r['change'] = round(info['mc'] / r['mc_at_signal'] - 1, 4)
                r['peak_change'] = round(r['peak_mc'] / r['mc_at_signal'] - 1, 4)
        r.update({kk: v for kk, v in token_extra(info).items() if kk in ('state', 'age_h', 'ch1', 'ch6', 'liq')} if info else {})
        r['liq'] = info.get('liq')
        sf = (st.get('safe') or {}).get(k)
        if info and not sf and NOW - r['first_signal'] < 86400:
            sf = safety(r['chain'], r['ca'], st)
        if info and NOW - r['first_signal'] < 1800:     # the phone-push window: the token as it is now
            ok, why = tradable(info, sf, key=k)
            r.update(tradable=ok and bool(sf), risk=why if why or sf else ['holder data not checked yet'],
                     holders=(sf or {}).get('holders'), top10=(sf or {}).get('top10'))
            f0 = r.get('frz') if isinstance(r.get('frz'), dict) else {}
            fl, fm, fok, fwhy = info.get('liq'), info.get('mc'), ok, why
            if f0.get('liq') is not None and (fl is None or f0['liq'] > fl):   # keep the liquidity seen at the signal
                fl, fm = f0['liq'], f0.get('mc') or fm
                fok, fwhy = tradable(dict(info, liq=fl, mc=fm), sf, key=k)
            r['frz'] = dict(ok=fok, why=fwhy[:8], liq=fl, mc=fm, at=NOW, sf=1 if (sf or f0.get('sf')) else 0,
                            bad=list(f0.get('bad') or []))
        elif info:                                    # later: frozen, only a real scam signal downgrades it
            v = alert_verdict(r, info, sf, k, settle=0, t_key='first_signal')
            chk = bool(sf) or bool((v['frz'] or {}).get('sf'))   # unknown holder data is still not a pass
            r.update(tradable=v['tradable'] and chk, risk=v['risk'] if v['risk'] or chk else ['holder data not checked yet'],
                     fate=v['fate'], frz=v['frz'], holders=(sf or {}).get('holders'), top10=(sf or {}).get('top10'))
        sym0 = (r.get('sym') or '').upper()
        if sym0 in BASE_SYMBOLS or 'USD' in sym0:
            r.update(tradable=False, risk=['stablecoin or base coin'])
    srows = sorted((r for r in sigs.values() if NOW - r['first_signal'] < 7 * 86400), key=lambda r: -r['first_signal'])
    notify([r for r in srows if r.get('tradable')], {g['id']: g for g in groups})

    # discovery: every token past $500K in the last 7 days, whether our teams bought it, at what market cap,
    # and whether a follower could still have made money after our scanner saw the buy
    for m in moves:                                   # anything our teams bought that went past $500K
        if m['side'] == 'buy' and (m.get('mc') or 0) >= DISC_MIN_MC:
            disc.setdefault(f"{m['chain']}|{m['ca']}", dict(chain=m['chain'], ca=m['ca'], first_seen=NOW,
                                                             sym=m['sym'], mc=m['mc'], ath=m['mc'], seen=NOW))
    by_c = {}
    for r in sorted(disc.values(), key=lambda r: -r.get('seen', 0)):
        by_c.setdefault(r['chain'], []).append(r['ca'])
    for chain, cas in by_c.items():
        if left() > 60:
            token_info(chain, cas[:60], tokens)
    for key, r in list(disc.items()):
        info = tokens.get(key) or {}
        if info:
            r.update(sym=info.get('sym') or r.get('sym'), liq=info.get('liq'), vol24=info.get('vol24'),
                     created=info.get('created') or r.get('created'), pool=info.get('pool') or r.get('pool'))
            if info.get('mc'):
                r['mc'] = info['mc']
                r['ath'] = max(r.get('ath') or 0, info['mc'])
                r['peak_after'] = max(r.get('peak_after') or 0, info['mc']) if r.get('entry_ts') else r.get('peak_after')
        if r.get('created') and NOW - r['created'] > DISC_MAX_AGE:
            disc.pop(key)                              # older than 7 days: not a fresh launch any more
            continue
        liq = r.get('liq')
        if liq is not None and (liq < 10_000 or (r.get('mc') or 0) > 1000 * liq):
            bl, bm = liq_best(disc_view(r, info))
            if not (r.get('liq_ok') or faded(disc_view(r, info))) or (bl and (bm or 0) > 1000 * bl) \
                    or info.get('rug'):
                disc.pop(key)                          # fake market cap: almost nothing behind it, ever
            continue                                   # pumped past $500K and died since: kept (user rule)
        if liq is not None:
            r['liq_ok'] = 1                            # liquidity was real at least once
    order = sorted(disc.values(), key=lambda r: (r.get('checked') or 0, -(r.get('created') or 0)))
    for r in order:
        if left() < 35:
            break
        chain, ca = r['chain'], r['ca']
        firsts = {}
        for m in moves:
            if m['chain'] == chain and m['ca'] == ca and m['side'] == 'buy':
                w = m['wallet']
                if w not in firsts or m['ts'] < firsts[w]['ts']:
                    firsts[w] = dict(wallet=w, ts=m['ts'], usd=m.get('usd'), seen=m.get('new'), src='live')
        if chain in EVM and r.get('created'):
            try:
                bf = evm_backfill(chain, ca, r['created'], [w.lower() for w in watch.get(chain, {})], st)
            except Exception as e:
                bf = {}
                ERRORS.append(f'backfill {chain}: {type(e).__name__}')
            for w, v in (bf.get('first') or {}).items():
                ts = (bf.get('ts') or {}).get(w)
                if ts and (w not in firsts or ts < firsts[w]['ts']):
                    firsts[w] = dict(wallet=w, ts=ts, usd=None, seen=None, src='chain', tx=v[1], raw=v[2])
            r['backfill_done'] = bool(bf.get('done'))
        elif chain == 'Solana' and r.get('pool') and r.get('created') and NOW - r['created'] < 6 * 3600 \
                and NOW - (r.get('trades_at') or 0) > 1200 and left() > 50:
            r['trades_at'] = NOW                       # fresh Solana launch: read its latest trades for our wallets
            t = GT.get(f"/networks/solana/pools/{r['pool']}/trades")
            for tr in (t or {}).get('data', []):
                a = tr.get('attributes') or {}
                w = a.get('tx_from_address') or ''
                if a.get('kind') == 'buy' and w in watch.get('Solana', {}):
                    try:
                        ts = int(dt.datetime.fromisoformat(a['block_timestamp'].replace('Z', '+00:00')).timestamp())
                    except Exception:
                        continue
                    if w not in firsts or ts < firsts[w]['ts']:
                        firsts[w] = dict(wallet=w, ts=ts, usd=_f(a.get('volume_in_usd')), seen=None, src='trades')
        fl = sorted(firsts.values(), key=lambda x: x['ts'])
        for f in fl:
            f['groups'] = watch.get(chain, {}).get(f['wallet'] if chain == 'Solana' else f['wallet'].lower(), [])
        r['first_buys'] = fl[:8]
        r['n_wallets'] = len(fl)
        gs = []
        for f in fl:
            for g in f['groups']:
                if g not in gs:
                    gs.append(g)
        r['groups'] = gs[:12]
        r['watched'] = [f['wallet'] for f in fl]
        r['checked'] = NOW
        if fl and left() > 40:
            try:
                check_entry(r, fl, st, tokens)
            except Exception as e:
                ERRORS.append(f'entry {chain}: {type(e).__name__}')
        r['verdict'] = verdict(r)
    st['bf'] = {k: v for k, v in st.get('bf', {}).items() if k in disc}
    drows = [r for r in disc.values() if r.get('seen', 0) >= cut]
    for r in drows:
        sf = (st.get('safe') or {}).get(f"{r['chain']}|{r['ca']}")
        if r.get('first_buys') and not sf:
            sf = safety(r['chain'], r['ca'], st, budget=20)   # tokens our teams bought get checked first
        bad, why, fate = judge(disc_view(r, tokens.get(f"{r['chain']}|{r['ca']}") or {}), sf, strict=False,
                               key=f"{r['chain']}|{r['ca']}", ref_mc=r.get('ath'))
        r.update(tradable=not bad, risk=why, fate=fate)
    drows.sort(key=lambda r: (-(r.get('created') or 0)))
    st['safe'] = {k: v for k, v in (st.get('safe') or {}).items() if NOW - v.get('at', 0) < 3 * 86400}

    try:
        prune_cand(st)
    except Exception as e:
        ERRORS.append(f'candidates: {type(e).__name__}')
    # trim token cache
    st['tokens'] = {k: v for k, v in tokens.items() if NOW - v.get('at', 0) < 3 * 86400}

    runs = load(os.path.join(OUT, 'meta.json'), {}).get('runs', [])
    runs.insert(0, dict(at=NOW, secs=int(time.time() - T0), new_moves=sum(1 for m in moves if m.get('new') == NOW),
                        gt_calls=GT.calls, errors=ERRORS[:8]))
    meta = dict(updated=NOW, updated_utc=utc(NOW), runs=runs[:48],
                chains={c: dict(({k: v for k, v in st.get('bs', {}).get(c, {}).items() if k != 'last'}
                                 if c in BLOCKSCOUT else st.get('evm', {}).get(c, {})),
                                wallets=len(watch.get(c, {}))) for c in EVM},
                solana=dict({k: v for k, v in st.get('sol', {}).items() if k not in ('last', 'seen')},
                            wallets=len(watch.get('Solana', {}))),
                exchanges=dict(known=len(INFRA), dropped=[dict(group=g, wallet=w, what=x) for g, w, x in INFRA_SKIPPED[:100]]))
    try: __import__('groupbook').update(out_groups, moves + kmoves, tokens, st, OUT)  # noqa: E701
    except Exception as e: ERRORS.append(f'groupbook: {type(e).__name__}')  # noqa: E701
    try:                                             # Dec 30: real peaks on every board row (no API calls here)
        cpk_sample(st, tokens, board_want())
        add_real_peaks(st, frb, alerts, hrows, srows)
        if frb:
            save(os.path.join(OUT, 'fresh.json'), frb)
        wbk = load(os.path.join(OUT, 'watch.json'), {})
        if wbk.get('teams'):
            for t in wbk['teams']:
                for c in t.get('coins') or []:
                    fb = c.get('first_buy') or {}
                    ck = f"{c.get('chain')}|{c.get('ca')}"
                    if fb.get('mc'):                  # Dec 30: the MC at this team's buy, checked against its candle
                        nb = base_mc(st, ck, fb.get('ts'), fb['mc'])
                        if nb and nb != fb['mc']:
                            fb['mc_scan'], fb['mc'] = fb['mc'], nb
                    p = peak_since(st, ck, fb.get('ts') or 0)
                    if p:
                        c['pk'] = round(p)
            save(os.path.join(OUT, 'watch.json'), wbk)
    except Exception as e:
        ERRORS.append(f'real peaks: {type(e).__name__} {str(e)[:80]}')
    save(os.path.join(OUT, 'moves.json'), dict(updated=NOW, rows=moves))
    save(os.path.join(OUT, 'groups.json'), dict(updated=NOW, rows=out_groups))
    save(os.path.join(OUT, 'alerts.json'), dict(updated=NOW, rows=alerts[:500]))
    save(os.path.join(OUT, 'hot.json'), dict(updated=NOW, rows=hrows[:800]))
    save(os.path.join(OUT, 'signals.json'), dict(updated=NOW, rows=srows[:400]))
    save(os.path.join(OUT, 'scorecard.json'), dict(updated=NOW, days=7, chains=scorecard))
    try:
        kol_followups(kmoves, tokens)
        krows = kol_rows(groups, kmoves, tokens, st.get('safe') or {})
    except Exception as e:
        ERRORS.append(f'KOLs: {type(e).__name__} {str(e)[:80]}')
        krows = []
    try:                                              # who bought those young tokens early ($50+)
        prev_auto = list(mine.get('teams') or [])
        # wallets watched only because they are in an auto-found team must stay minable: excluding them made every
        # auto team vanish on the next pass and come back on the one after (on / off every other pass)
        seen_w = {w for c in watch.values() for w, gids in c.items() if any(not str(x).startswith('AUTO:') for x in gids)}
        auto = mine['teams'] = stable_auto_ids(mine_trades(mine, tokens, seen_w), prev_auto)
    except Exception as e:
        auto = mine.get('teams', [])
        ERRORS.append(f'mining: {type(e).__name__} {str(e)[:80]}')
    try:
        save(os.path.join(DATA, 'mine.json'), mine)
        save(os.path.join(OUT, 'auto_teams.json'), dict(updated=NOW, tokens_tracked=len(mine.get('tok', {})),
                                                         wallets_scored=len(mine.get('w', {})), rows=auto))
    except Exception as e:
        ERRORS.append(f'mining: {type(e).__name__} {str(e)[:80]}')
    save(os.path.join(OUT, 'kol_moves.json'), dict(updated=NOW, rows=kmoves))
    save(os.path.join(OUT, 'kols.json'), dict(updated=NOW, rows=krows))
    save(os.path.join(OUT, 'discovery.json'), dict(updated=NOW, rows=drows[:600]))
    meta['discovery'] = dict(DSTATS, cands=len(st.get('cand') or {}), ds_calls=DS.calls, ds_on=DS.ok(),
                             gt_429=GT.n429, gt_calls=GT.calls, mine_tokens=len(mine.get('tok') or {}),
                             gt_cap=GT.cap, gt_worker=GT.worker_calls)
    save(os.path.join(OUT, 'meta.json'), meta)
    st['gt_cap'] = GT.cap
    save(os.path.join(DATA, 'state.json'), st)
    print(f'done in {int(time.time() - T0)}s: {meta["runs"][0]["new_moves"]} new moves, '
          f'{len(alerts)} alerts, {len(drows)} new tokens, {GT.calls} GeckoTerminal calls')
    for e in ERRORS:
        print('  !', e)


if __name__ == '__main__':
    main()
