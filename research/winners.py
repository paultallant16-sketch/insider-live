"""One-off research job (read-only): which coins launched in the last ~30 days ran past $500K on our five chains,
when did they cross it, and which wallets bought them before that. Writes research_out/ for offline analysis.
Nothing here trades, signs or posts anything; it only reads public APIs (GeckoTerminal, public RPC nodes)."""
import json, os, re, sys, time, gzip, threading, urllib.request, urllib.error, datetime as dt
from concurrent.futures import ThreadPoolExecutor

OUT = 'research_out'
os.makedirs(OUT, exist_ok=True)
T0 = time.time()
BUDGET = float(os.environ.get('BUDGET_S', 5 * 3600))
NOW = int(time.time())
DAYS = 32
NETS_ALL = {'Solana': 'solana', 'BSC': 'bsc', 'Base': 'base', 'Ethereum': 'eth', 'Robinhood': 'robinhood',
            'Ink': 'ink', 'XLayer': 'x-layer'}      # Ink + X Layer added 28 Dec (quiet chains with real runners)
ONLY = os.environ.get('CHAIN')
NETS = {k: v for k, v in NETS_ALL.items() if not ONLY or k == ONLY}
DS_CHAIN = {'Solana': 'solana', 'BSC': 'bsc', 'Base': 'base', 'Ethereum': 'ethereum', 'Robinhood': 'robinhood', 'Ink': 'ink'}
EVM = {'BSC': ['https://bsc.drpc.org', 'https://bsc-mainnet.public.blastapi.io', 'https://binance.llamarpc.com', 'https://1rpc.io/bnb'],
       'Base': ['https://base-rpc.publicnode.com', 'https://base.gateway.tenderly.co', 'https://mainnet.base.org'],
       'Ethereum': ['https://ethereum-rpc.publicnode.com', 'https://eth.drpc.org'],
       'Robinhood': ['https://rpc.mainnet.chain.robinhood.com', 'https://rpc.nodeflare.app/robinhood/public'],
       'Ink': ['https://rpc-gel.inkonchain.com', 'https://rpc-qnd.inkonchain.com', 'https://ink.drpc.org'],
       'XLayer': ['https://rpc.xlayer.tech', 'https://xlayerrpc.okx.com', 'https://xlayer.drpc.org']}
SOL = ['https://solana-rpc.publicnode.com', 'https://api.mainnet-beta.solana.com']
SOL_HIST = ['https://api.mainnet-beta.solana.com', 'https://solana-rpc.publicnode.com']   # publicnode keeps ~1 day of history
TRANSFER = '0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef'
SKIP_SYM = {'WETH', 'ETH', 'WBNB', 'BNB', 'USDC', 'USDT', 'DAI', 'BUSD', 'FDUSD', 'USD1', 'USDE', 'SOL', 'WSOL',
            'CBBTC', 'WBTC', 'BTCB', 'JITOSOL', 'MSOL', 'STETH', 'WSTETH', 'CAKE', 'VIRTUAL', 'AERO',
            'WOKB', 'OKB', 'USDT0', 'USD₮0', 'XAUT0', 'KRAKEN'}
DIAG = {'errors': [], 'gt_calls': 0, 'gt_429': 0, 'rpc_calls': 0, 'rpc_err': 0, 'stage': ''}


def left():
    return BUDGET - (time.time() - T0)


def http(url, body=None, timeout=25):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, headers={'Content-Type': 'application/json', 'Accept': 'application/json',
                                                          'User-Agent': 'insider-live-research/1.0'})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def save(name, obj, gz=False):
    p = os.path.join(OUT, name)
    raw = json.dumps(obj, separators=(',', ':'))
    if gz:
        with gzip.open(p + '.tmp', 'wt') as f:
            f.write(raw)
    else:
        with open(p + '.tmp', 'w') as f:
            f.write(raw)
    os.replace(p + '.tmp', p)


def err(msg):
    if len(DIAG['errors']) < 400:
        DIAG['errors'].append(msg[:200])


# ---------------- GeckoTerminal (30 calls/min) ----------------
class GT:
    base = 'https://api.geckoterminal.com/api/v2'
    last = 0.0
    lock = threading.Lock()

    @classmethod
    def get(cls, path):
        for k in range(6):
            with cls.lock:
                w = 2.1 - (time.time() - cls.last)
                if w > 0:
                    time.sleep(w)
                cls.last = time.time()
            DIAG['gt_calls'] += 1
            try:
                return http(cls.base + path)
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    DIAG['gt_429'] += 1
                    time.sleep(15 * (k + 1))
                    continue
                if e.code == 404:
                    return None
                err(f'gt {e.code} {path[:80]}')
                time.sleep(3)
            except Exception as e:
                err(f'gt {type(e).__name__} {path[:80]}')
                time.sleep(3)
        return None


def f(x):
    try:
        return float(x)
    except Exception:
        return None


def ts_of(s):
    try:
        return int(dt.datetime.fromisoformat(s.replace('Z', '+00:00')).timestamp())
    except Exception:
        return None


class DS:
    base = 'https://api.dexscreener.com'
    last = 0.0
    lock = threading.Lock()

    @classmethod
    def get(cls, path):
        for k in range(4):
            with cls.lock:
                w = 0.25 - (time.time() - cls.last)
                if w > 0:
                    time.sleep(w)
                cls.last = time.time()
            DIAG['ds_calls'] = DIAG.get('ds_calls', 0) + 1
            try:
                return http(cls.base + path)
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    time.sleep(10 * (k + 1))
                    continue
                err(f'ds {e.code} {path[:70]}')
                return None
            except Exception as e:
                err(f'ds {type(e).__name__} {path[:70]}')
                time.sleep(2)
        return None


def ds_tokens(chain, cas):
    """Current state of up to thousands of tokens, 30 per call: best pair by liquidity, price, fdv, socials."""
    out = {}
    dch = DS_CHAIN.get(chain)
    if not dch:
        return out                  # X Layer: not on DexScreener; GeckoTerminal covers it
    for i in range(0, len(cas), 30):
        r = DS.get(f'/latest/dex/tokens/{",".join(cas[i:i + 30])}')
        for p in (r or {}).get('pairs') or []:
            if p.get('chainId') != dch:
                continue
            ca = ((p.get('baseToken') or {}).get('address') or '')
            ca = ca if chain == 'Solana' else ca.lower()
            if ca not in cas and ca.lower() not in [c.lower() for c in cas[i:i + 30]]:
                continue
            liq = f((p.get('liquidity') or {}).get('usd')) or 0
            cur = out.get(ca)
            info = p.get('info') or {}
            row = dict(pair=p.get('pairAddress'), dex=p.get('dexId'), price=f(p.get('priceUsd')), fdv=f(p.get('fdv')),
                       mc=f(p.get('marketCap')), liq=liq, vol24=f((p.get('volume') or {}).get('h24')),
                       created=int(p['pairCreatedAt'] / 1000) if p.get('pairCreatedAt') else None,
                       sym=((p.get('baseToken') or {}).get('symbol') or '?')[:24],
                       socials=len(info.get('socials') or []), websites=len(info.get('websites') or []),
                       txns24=sum(((p.get('txns') or {}).get('h24') or {}).values()) if isinstance((p.get('txns') or {}).get('h24'), dict) else None)
            if not cur or liq > (cur.get('liq') or 0):
                if cur:
                    row['created'] = min(x for x in [row.get('created'), cur.get('created')] if x) if (row.get('created') or cur.get('created')) else None
                out[ca] = row
            elif row.get('created') and (not cur.get('created') or row['created'] < cur['created']):
                cur['created'] = row['created']
    return out


# ---------------- stage 1: universe ----------------
def universe(ours):
    DIAG['stage'] = 'universe'
    pools = {}          # (chain, ca) -> list of pool dicts
    lists = []
    for p in range(1, 11):
        lists += [f'pools?sort=h24_volume_usd_desc&page={p}']
    for p in range(1, 4):
        lists += [f'trending_pools?duration=24h&page={p}', f'trending_pools?duration=6h&page={p}',
                  f'pools?sort=h24_tx_count_desc&page={p}', f'new_pools?page={p}']
    for chain, net in NETS.items():
        for path in lists:
            r = GT.get(f'/networks/{net}/{path}')
            for d in (r or {}).get('data', []):
                a = d.get('attributes', {})
                b = ((d.get('relationships', {}).get('base_token', {}) or {}).get('data') or {}).get('id', '')
                ca = b.split('_', 1)[-1]
                if not ca:
                    continue
                if chain != 'Solana':
                    ca = ca.lower()
                sym = (a.get('name') or '?').split(' / ')[0].strip()
                if sym.upper() in SKIP_SYM or 'USD' in sym.upper():
                    continue
                pools.setdefault((chain, ca), []).append(dict(pool=a.get('address'), created=ts_of(a.get('pool_created_at') or ''),
                                                              fdv=f(a.get('fdv_usd')), mc=f(a.get('market_cap_usd')),
                                                              liq=f(a.get('reserve_in_usd')), sym=sym[:24],
                                                              vol24=f((a.get('volume_usd') or {}).get('h24'))))
        DIAG[f'universe_{chain}'] = sum(1 for k in pools if k[0] == chain)
        save('diag.json', DIAG)
    # our own tokens that went past $500K at some point: current state from DexScreener (cheap), not GeckoTerminal
    for chain in NETS:
        cas = [ca for (c, ca) in ours if c == chain and (c, ca) not in pools]
        for ca, m in ds_tokens(chain, cas).items():
            pools[(chain, ca)] = [dict(pool=m.get('pair'), created=m.get('created'), fdv=m.get('fdv'), mc=m.get('mc'),
                                       liq=m.get('liq'), sym=m.get('sym'), vol24=m.get('vol24'), ours=True)]
    # DexScreener boosted / profiled tokens (what traders were being shown)
    for path in ('/token-boosts/top/v1', '/token-boosts/latest/v1', '/token-profiles/latest/v1'):
        try:
            r = DS.get(path)
        except Exception:
            r = None
        for x in r or []:
            ch = next((k for k, v in DS_CHAIN.items() if v == x.get('chainId')), None)
            if ch in NETS:
                ca = x.get('tokenAddress') or ''
                ca = ca if ch == 'Solana' else ca.lower()
                if ca and (ch, ca) not in pools:
                    pools[(ch, ca)] = [dict(pool=None, created=None, fdv=None, mc=None, liq=None, sym='?', vol24=None, ds=True)]
    return pools


# ---------------- stage 2: hourly candles ----------------
def candles(chain, pool):
    r = GT.get(f'/networks/{NETS[chain]}/pools/{pool}/ohlcv/hour?aggregate=1&limit=1000&currency=usd')
    lst = ((r or {}).get('data') or {}).get('attributes', {}).get('ohlcv_list') or []
    return sorted([[int(x[0]), x[1], x[2], x[3], x[4], x[5]] for x in lst])


def token_meta(chain, cas):
    out = {}
    for i in range(0, len(cas), 30):
        r = GT.get(f'/networks/{NETS[chain]}/tokens/multi/{",".join(cas[i:i + 30])}?include=top_pools')
        for t in (r or {}).get('data', []):
            a = t.get('attributes', {})
            ca = a.get('address') or ''
            if chain != 'Solana':
                ca = ca.lower()
            tp = [p['id'].split('_', 1)[1] for p in ((t.get('relationships', {}).get('top_pools') or {}).get('data') or [])]
            out[ca] = dict(price=f(a.get('price_usd')), fdv=f(a.get('fdv_usd')), mc=f(a.get('market_cap_usd')),
                           supply=f(a.get('normalized_total_supply')), liq=f(a.get('total_reserve_in_usd')),
                           vol24=f((a.get('volume_usd') or {}).get('h24')), sym=(a.get('symbol') or '?')[:24],
                           name=(a.get('name') or '')[:40], top_pools=tp[:3],
                           launchpad=a.get('launchpad_details'))
    return out


EX = None


def collect(final=False):
    done = [fu for fu in LIVE if fu.done()]
    for fu in done:
        LIVE.remove(fu)
        try:
            k, v = fu.result()
            BUYERS[k] = v
        except Exception as e:
            err(f'collect {str(e)[:80]}')
    if done:
        DIAG['buyers_done'] = len(BUYERS)
        save('buyers.json.gz', BUYERS, gz=True)


def stage_candles(pools, ours_mc):
    DIAG['stage'] = 'candles'
    cand = []
    for (chain, ca), ps in pools.items():
        cr = [p['created'] for p in ps if p.get('created')]
        young = (min(cr) if cr else None)
        best = max([(p.get('fdv') or p.get('mc') or 0) for p in ps] + [0])
        om = ours_mc.get(f'{chain}|{ca}', 0)
        if young and young < NOW - DAYS * 86400 and not om:
            continue                      # an old token found on the volume lists: not a launch of this month
        score = max(best, om)
        if score < 150_000:
            continue
        cand.append((score, chain, ca))
    cand.sort(reverse=True)
    DIAG['candidates'] = len(cand)
    toks = {}
    by = {}
    for _, chain, ca in cand:
        by.setdefault(chain, []).append(ca)
    for chain, cas in by.items():
        dsm = ds_tokens(chain, cas)
        for ca, m in token_meta(chain, cas).items():
            d = dsm.get(ca) or {}
            if not m.get('top_pools') and d.get('pair'):
                m['top_pools'] = [d['pair']]
            toks[f'{chain}|{ca}'] = dict(chain=chain, ca=ca, ds=d, **m)
        for ca, d in dsm.items():                       # tokens GeckoTerminal did not return
            k = f'{chain}|{ca}'
            if k not in toks and d.get('pair'):
                toks[k] = dict(chain=chain, ca=ca, ds=d, price=d.get('price'), fdv=d.get('fdv'), mc=d.get('mc'),
                               supply=(d['fdv'] / d['price']) if d.get('fdv') and d.get('price') else None,
                               liq=d.get('liq'), vol24=d.get('vol24'), sym=d.get('sym'), top_pools=[d['pair']])
    save('diag.json', DIAG)
    # still past $500K with real liquidity and launched this month: a winner without needing its price history.
    # Their first buyers are read now, while the price history downloads (slow, rate limited) run below.
    nowin = 0
    for _, chain, ca in cand:
        k = f'{chain}|{ca}'
        t = toks.get(k)
        if not t:
            continue
        d = t.get('ds') or {}
        mc = t.get('mc') or t.get('fdv') or d.get('mc') or d.get('fdv') or 0
        liq = max(t.get('liq') or 0, d.get('liq') or 0)
        cr = [p.get('created') for p in pools.get((chain, ca), []) if p.get('created')] + ([d['created']] if d.get('created') else [])
        created = min(cr) if cr else None
        t['created'] = created
        sane = liq > 0 and mc <= 150 * liq                   # $2.8B 'TRON TRC20' on $24K liquidity is a fake, not a winner
        t['sane'] = sane
        if sane and mc >= 500_000 and mc <= 3e9 and liq >= 20_000 and created and created >= NOW - DAYS * 86400:
            t['alive_win'] = True
            TOKS[k] = t
            if EX is not None and k not in SUBMITTED:
                SUBMITTED.add(k)
                LIVE.append(EX.submit(one, ('win_now', k)))
                nowin += 1
    DIAG['alive_winners'] = nowin
    save('diag.json', DIAG)
    n = 0
    cand.sort(key=lambda c: (bool((toks.get(f'{c[1]}|{c[2]}') or {}).get('alive_win')), -c[0]))
    for _, chain, ca in cand:
        if left() < BUDGET * 0.45:
            DIAG['candles_stopped_at'] = n
            break
        k = f'{chain}|{ca}'
        t = toks.get(k)
        if not t or not t.get('top_pools'):
            continue
        cs = candles(chain, t['top_pools'][0])
        if not cs:
            continue
        t['first_candle'] = cs[0][0]
        supply = t.get('supply') or ((t['fdv'] / t['price']) if t.get('fdv') and t.get('price') else None)
        t['supply'] = supply
        if supply:
            t['peak_mc'] = max(x[2] for x in cs) * supply
            t['peak_ts'] = max(cs, key=lambda x: x[2])[0]
            over = [x for x in cs if x[4] * supply >= 500_000]
            t['hours_over_500k'] = len(over)
            hit = next((x for x in cs if x[2] * supply >= 500_000), None)
            t['t_500k'] = hit[0] if hit else None
            t['mc_first_candle'] = cs[0][1] * supply
            t['hours_over_1m'] = sum(1 for x in cs if x[4] * supply >= 1_000_000)
        t['candles'] = cs
        n += 1
        TOKS[k] = t
        kind = classify(t)
        if kind and EX is not None and len(LIVE) < 400 and k not in SUBMITTED:
            SUBMITTED.add(k)
            LIVE.append(EX.submit(one, (kind, k)))
        collect()
        if n % 25 == 0:
            DIAG['candles_done'] = n
            save('tokens.json.gz', toks, gz=True)
            save('diag.json', DIAG)
    DIAG['candles_done'] = n
    save('tokens.json.gz', toks, gz=True)
    return toks


# ---------------- RPC helpers ----------------
class RL:
    def __init__(self, rps):
        self.gap = 1.0 / rps
        self.last = 0.0
        self.lock = threading.Lock()

    def wait(self):
        with self.lock:
            w = self.gap - (time.time() - self.last)
            if w > 0:
                time.sleep(w)
            self.last = time.time()


RLS = {}


def rpc(urls, method, params, rps=12, tries=4):
    for k in range(tries):
        u = urls[k % len(urls)]
        RLS.setdefault(u, RL(rps)).wait()
        DIAG['rpc_calls'] += 1
        try:
            r = http(u, {'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}, timeout=30)
            if 'error' in r:
                raise RuntimeError(str(r['error'])[:160])
            return r.get('result')
        except Exception as e:
            DIAG['rpc_err'] += 1
            last = f'{u.split("/")[2]} {method} {str(e)[:120]}'
            time.sleep(1 + k)
    raise RuntimeError(last)


def rpc_batch(urls, calls, rps=8):
    """[(method, params)] -> results, in one JSON-RPC batch per 40 calls, falling back to single calls."""
    out = []
    for i in range(0, len(calls), 40):
        chunk = calls[i:i + 40]
        u = urls[0]
        RLS.setdefault(u, RL(rps)).wait()
        DIAG['rpc_calls'] += 1
        try:
            r = http(u, [{'jsonrpc': '2.0', 'id': j, 'method': m, 'params': p} for j, (m, p) in enumerate(chunk)], timeout=30)
            if not isinstance(r, list):
                raise RuntimeError('no batch')
            res = {x.get('id'): x.get('result') for x in r}
            if any(res.get(j) is None for j in range(len(chunk))):
                raise RuntimeError('batch gaps')
            out += [res.get(j) for j in range(len(chunk))]
        except Exception:
            for m, p in chunk:
                try:
                    out.append(rpc(urls, m, p))
                except Exception:
                    out.append(None)
    return out


def block_at(urls, ts, head, head_ts):
    lo, hi = 0, head
    lo_ts = None
    # first guess from the average block time over the last ~1M blocks
    probe = max(1, head - 1_000_000)
    pts = int(rpc(urls, 'eth_getBlockByNumber', [hex(probe), False])['timestamp'], 16)
    bt = max(0.05, (head_ts - pts) / (head - probe))
    g = max(1, int(head - (head_ts - ts) / bt))
    lo, hi = max(0, g - int(7200 / bt)), min(head, g + int(7200 / bt))
    lts = int(rpc(urls, 'eth_getBlockByNumber', [hex(lo), False])['timestamp'], 16)
    if lts > ts:
        lo = 0
    for _ in range(40):
        if hi - lo <= 1:
            break
        mid = (lo + hi) // 2
        mt = int(rpc(urls, 'eth_getBlockByNumber', [hex(mid), False])['timestamp'], 16)
        if mt < ts:
            lo = mid
        else:
            hi = mid
    return lo


# ---------------- stage 3: early buyers ----------------
def evm_buyers(t, start_ts, end_ts, cap=400):
    chain, ca = t['chain'], t['ca']
    urls = EVM[chain]
    head = int(rpc(urls, 'eth_blockNumber', []), 16)
    hb = rpc(urls, 'eth_getBlockByNumber', [hex(head), False])
    head_ts = int(hb['timestamp'], 16)
    b0 = block_at(urls, start_ts - 600, head, head_ts)
    b1 = block_at(urls, end_ts, head, head_ts)
    rng = 100 if chain == 'BSC' else 5000
    bcap = 100 if chain == 'BSC' else None            # block range limit (cap is the buyer count)
    b = b0
    logs = []
    while b <= b1 and left() > 300:
        e = min(b1, b + rng - 1)
        try:
            got = rpc(urls, 'eth_getLogs', [{'fromBlock': hex(b), 'toBlock': hex(e), 'address': ca, 'topics': [TRANSFER]}], tries=2)
        except Exception as ex:
            m = re.search(r'(?:over|to 0 - |only|max(?:imum)?[^0-9]{0,20})\s*(\d+)\s*blocks?', str(ex))
            if m and int(m.group(1)) < rng:
                rng = bcap = max(10, int(m.group(1)))
                continue
            if rng > 50:
                rng = max(50, rng // 4)
                continue
            err(f'{chain} logs {ca[:10]} {str(ex)[:80]}')
            break
        logs += got or []
        b = e + 1
        if len(got or []) < 2000:
            rng = min(rng * 2, bcap or 20000)
        if len({('0x' + l['topics'][2][-40:]) for l in logs if len(l.get('topics', [])) == 3}) > cap * 2:
            break
    if not logs:
        return [], dict(b0=b0, b1=b1, logs=0)
    addrs = set()
    for l in logs:
        tp = l.get('topics') or []
        if len(tp) == 3:
            addrs.add('0x' + tp[1][-40:])
            addrs.add('0x' + tp[2][-40:])
    addrs.discard('0x' + '0' * 40)
    al = sorted(addrs)[:3000]
    codes = rpc_batch(urls, [('eth_getCode', [a, 'latest']) for a in al])
    is_c = {a: bool(c and c not in ('0x', '0x0') and not str(c).startswith('0xef0100')) for a, c in zip(al, codes)}   # 0xef0100.. = EIP-7702 delegated wallet
    # transfers grouped by tx: a buy is token leaving a contract (pool / curve / router) and landing on an EOA
    by_tx = {}
    for l in logs:
        tp = l.get('topics') or []
        if len(tp) != 3:
            continue
        by_tx.setdefault(l['transactionHash'], []).append(('0x' + tp[1][-40:], '0x' + tp[2][-40:], int(l['blockNumber'], 16), l.get('data')))
    first = {}
    for tx, trs in by_tx.items():
        recv = [(fr, to, bn, d) for fr, to, bn, d in trs if is_c.get(fr) and not is_c.get(to, True) and fr != ca]
        if len({to for _, to, _, _ in recv}) > 8:
            continue                                   # one tx paying many wallets: a disperse, not a buy
        for fr, to, bn, d in recv:
            if to not in first or bn < first[to][0]:
                try:
                    amt = int(d or '0x0', 16)
                except Exception:
                    amt = 0
                first[to] = [bn, tx, fr, str(amt)]
    order = sorted(first.items(), key=lambda kv: kv[1][0])[:cap]
    # timestamps for the distinct blocks
    blocks = sorted({v[0] for _, v in order})
    bts = {}
    res = rpc_batch(urls, [('eth_getBlockByNumber', [hex(x), False]) for x in blocks[:600]])
    for x, r in zip(blocks[:600], res):
        if r:
            bts[x] = int(r['timestamp'], 16)
    out = [dict(w=w, rank=i + 1, bn=v[0], ts=bts.get(v[0]), tx=v[1], src=v[2], amt=v[3]) for i, (w, v) in enumerate(order)]
    return out, dict(b0=b0, b1=b1, logs=len(logs), txs=len(by_tx))


def sol_buyers(t, end_ts, cap=300, max_pages=2500):
    mint = t['ca']
    before = None
    sigs = []
    pages = 0
    while pages < max_pages and left() > 300:
        p = {'limit': 1000}
        if before:
            p['before'] = before
        r = rpc(SOL_HIST, 'getSignaturesForAddress', [mint, p], rps=4)
        pages += 1
        if not r:
            break
        sigs += [(x.get('blockTime') or 0, x['signature'], x.get('err') is None) for x in r]
        before = r[-1]['signature']
        if len(r) < 1000:
            break
    else:
        return [], dict(pages=pages, incomplete=True)
    sigs = [s for s in sigs if s[2]]
    sigs.sort()
    if not sigs:
        return [], dict(pages=pages)
    launch = sigs[0][0]
    if t.get('created') and launch > t['created'] + 3 * 3600:
        return [], dict(pages=pages, sigs=len(sigs), launch=launch, truncated=True)   # node history does not reach the launch
    win = [s for s in sigs if s[0] <= end_ts][:cap * 2]
    txs = {}

    def get_tx(s):
        try:
            return s, rpc(SOL_HIST if NOW - (t.get('created') or NOW) > 20 * 3600 else SOL, 'getTransaction',
                          [s, {'encoding': 'jsonParsed', 'maxSupportedTransactionVersion': 0}], rps=4)
        except Exception:
            return s, None
    with ThreadPoolExecutor(4) as ex:
        for s, tx in ex.map(get_tx, [x[1] for x in win]):
            txs[s] = tx
    seen_owner = {}
    rows = []
    for bt, s, _ in win:
        tx = txs.get(s)
        if not tx or not tx.get('meta'):
            continue
        m = tx['meta']
        pre = {(b.get('owner'), b.get('mint')): float((b.get('uiTokenAmount') or {}).get('uiAmount') or 0)
               for b in m.get('preTokenBalances') or []}
        post = {(b.get('owner'), b.get('mint')): float((b.get('uiTokenAmount') or {}).get('uiAmount') or 0)
                for b in m.get('postTokenBalances') or []}
        keys = (tx.get('transaction') or {}).get('message', {}).get('accountKeys') or []
        payer = (keys[0].get('pubkey') if keys and isinstance(keys[0], dict) else (keys[0] if keys else None))
        sol_spent = None
        try:
            sol_spent = (m['preBalances'][0] - m['postBalances'][0]) / 1e9
        except Exception:
            pass
        for (own, mi), v in post.items():
            if mi != mint:
                continue
            d = v - pre.get((own, mi), 0)
            if d > 0:
                seen_owner[own] = seen_owner.get(own, 0) + 1
                rows.append(dict(w=own, ts=bt, sig=s, payer=payer, amt=d, sol=sol_spent))
    # the pool / bonding curve shows up as a receiver in most sells: drop owners present in >25% of txs
    n = max(1, len(win))
    pools = {o for o, c in seen_owner.items() if c > max(5, 0.25 * n)}
    first = {}
    for r in rows:
        if r['w'] in pools:
            continue
        if r['w'] not in first:
            first[r['w']] = r
    out = sorted(first.values(), key=lambda r: r['ts'])[:cap]
    for i, r in enumerate(out):
        r['rank'] = i + 1
    return out, dict(pages=pages, sigs=len(sigs), launch=launch, window_txs=len(win), pools=sorted(pools)[:5])


def one(item):
    kind, k = item
    t = TOKS[k]
    start = min([x for x in [t.get('first_candle'), t.get('created')] if x] or [NOW])
    end = t.get('t_500k') or (start + 6 * 3600)
    end = max(end + 3600, start + 2 * 3600)       # through the hour it first touched $500K
    end = min(end, start + 48 * 3600)
    try:
        if t['chain'] == 'Solana':
            b, info = sol_buyers(t, end)
        elif t['chain'] == 'BSC':
            b, info = evm_buyers(t, start - 900, min(end, start + 2 * 3600))   # free BSC history: 100 blocks per call
        else:
            b, info = evm_buyers(t, start - 6 * 3600, end)   # pools can be listed hours after the first trades
        return k, dict(kind=kind, buyers=b, info=info, start=start, end=end)
    except Exception as e:
        err(f'buyers {k[:30]} {str(e)[:100]}')
        return k, dict(kind=kind, buyers=[], info={'error': str(e)[:100]}, start=start, end=end)


TOKS = {}
BUYERS = {}
LIVE = []
SUBMITTED = set()


def classify(t):
    pk = t.get('peak_mc') or 0
    if pk < 500_000 or pk > 3e9 or not t.get('first_candle'):
        return None
    if t['first_candle'] < NOW - DAYS * 86400 - 86400 * 9:
        return None
    h = t.get('hours_over_500k') or 0
    if h >= 6:
        return 'win' if t.get('sane', True) else None
    return 'dump' if h < 3 else None


def stage_buyers(toks):
    DIAG['stage'] = 'buyers'
    wins, dumps = [], []
    for k, t in toks.items():
        pk = t.get('peak_mc') or 0
        if pk < 500_000 or pk > 3e9 or not t.get('first_candle'):
            continue
        if t['first_candle'] < NOW - DAYS * 86400 - 86400 * 9:
            continue                                      # candles reach back past 41 days: an old token
        if (t.get('hours_over_500k') or 0) >= 6:
            wins.append((pk, k))
        elif (t.get('hours_over_500k') or 0) < 3:
            dumps.append((pk, k))
    wins.sort(reverse=True)
    dumps.sort(reverse=True)
    order = []
    # interleave: 3 winners then 1 dump (the dumps are the control set: who buys everything early?)
    wi, di = 0, 0
    while wi < len(wins) or di < len(dumps):
        for _ in range(3):
            if wi < len(wins):
                order.append(('win', wins[wi][1])); wi += 1
        if di < len(dumps):
            order.append(('dump', dumps[di][1])); di += 1
    DIAG['buyer_targets'] = dict(wins=len(wins), dumps=len(dumps))
    TOKS.update(toks)
    while LIVE and left() > 240:                      # buyer jobs started during the candle stage
        time.sleep(5)
        collect()
    res = BUYERS
    n = len(res)

    todo = [x for x in order if x[1] not in res]
    with ThreadPoolExecutor(3) as ex:
        futs = []
        for item in todo:
            futs.append(ex.submit(one, item))
        for fu in futs:
            if left() < 240:
                break
            try:
                k, v = fu.result(timeout=max(10, left() - 200))
            except Exception:
                continue
            res[k] = v
            n += 1
            if n % 10 == 0:
                DIAG['buyers_done'] = n
                save('buyers.json.gz', res, gz=True)
                save('diag.json', DIAG)
        for fu in futs:
            fu.cancel()
    DIAG['buyers_done'] = n
    save('buyers.json.gz', res, gz=True)


def main():
    ours = set()
    ours_mc = {}
    if os.path.exists('research_out/our_history.json'):
        for h in json.load(open('research_out/our_history.json')):
            ch, ca = h['key'].split('|', 1)
            mc = max(h.get('mc') or 0, h.get('ath') or 0)
            if mc >= 500_000 or h['src'] == 'signal':
                ours.add((ch, ca))
                ours_mc[h['key']] = max(ours_mc.get(h['key'], 0), mc)
    DIAG['ours'] = len(ours)
    if os.path.exists(os.path.join(OUT, 'tokens.json.gz')) and os.environ.get('RESUME'):
        toks = json.load(gzip.open(os.path.join(OUT, 'tokens.json.gz'), 'rt'))
    else:
        global EX
        EX = ThreadPoolExecutor(3)
        up = os.path.join(OUT, 'universe.json.gz')
        pools = None
        if os.path.exists(up):
            try:
                pools = {tuple(k.split('|', 1)): v for k, v in json.load(gzip.open(up, 'rt')).items()}
                DIAG['universe_reused'] = len(pools)
            except Exception as e:
                err(f'universe reuse {e}')
                pools = None
        if not pools:
            pools = universe(ours)
            save('universe.json.gz', {f'{c}|{a}': v for (c, a), v in pools.items()}, gz=True)
        toks = stage_candles(pools, ours_mc)
    save('diag.json', DIAG)
    stage_buyers(toks)
    DIAG['stage'] = 'done'
    DIAG['elapsed_s'] = int(time.time() - T0)
    save('diag.json', DIAG)


if __name__ == '__main__':
    try:
        main()
    except Exception as e:
        err(f'fatal {type(e).__name__} {e}')
        DIAG['stage'] = 'crashed'
        save('diag.json', DIAG)
        raise
