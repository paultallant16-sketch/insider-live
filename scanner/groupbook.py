"""Group book: a persistent per-group ledger of every token each group bought, for the group pages.

moves.json only keeps a few hours of buys, so this keeps its own ledger in state (st['gb']) and writes a compact
docs/data/groupbook.json. Pure stdlib, fast, and it never raises: on any error it returns quietly.

Call once per scan, after the moves / groups / tokens of this pass are final and before the state is saved:
    groupbook.update(out_groups, moves + kmoves, tokens, st, OUT)

Ledger (st['gb']):
  {'v': 1, 'at': last processed move 'new' stamp,
   'g': {group_id: {
       'e': {"Chain|ca": [first_ts, last_ts, entry_mc, peak_mc, now_mc, sell_mc, usd_in, usd_out, n_buys, sym, [wallets]]},
       'd': {day_number: [buys, usd]},          # daily buys, 60 days
       'h': {hour_number: buys},                # hourly buys, 7 days (for 24h / 7d counts)
       'lb': [ts, "Chain|ca", sym, usd, mc],    # last buy
       'wk': ts,                                # woke up: first buy after 5+ quiet days
       'w': {wallet: [ts, sym]},                # last buy per wallet (capped)
       'x': {day_number: [tokens, judged, x2, x3, usd_in, usd_out, buys, held, unsold, bad]},
                                                # totals of the tokens the per-group cap dropped from 'e',
                                                # by first-buy day, so the group's stats still count them
       'xk': {key_hash: [day_number, held, unsold(, legacy)]},  # tokens dropped: later buys / sells go to 'x'
       'xs': ts,                                # before the rollup existed the cap dropped tokens for good; a
                                                # capped group's record is only complete for first buys after this
   }},
   'xv': 1}                                     # the one-time 'xs' marking was done
"""
import hashlib
import json
import os
import time

KEEP_DAYS = 60          # forget tokens first bought longer ago than this
PER_GROUP = 80          # tokens kept per group: the best ones plus the latest ones
KEEP_BEST = 30          # of those, this many are the best by peak multiple
TOTAL_MAX = 9000        # hard cap on ledger entries across all groups
WALLETS_PER_TOKEN = 6   # wallets remembered per group per token
WALLETS_PER_GROUP = 80  # wallets remembered per group (last buy)
WAKE_GAP = 5 * 86400    # a buy after this long a silence counts as "woke up"
MIN_JUDGE = 1800        # tokens bought less than 30 min ago are too fresh to judge
XK_MAX = 2500           # dropped tokens remembered per group (so a later buy / sell is not lost or double counted)
MAX_X = 500             # a peak above 500x the entry is a bad market-cap reading (fake supply / honeypot)

# entry columns
F, L, E, P, N, S, UI, UO, NB, SY, WS = range(11)
# rollup ('x') columns
XT, XJ, X2, X3, XI, XO, XB, XH, XU, XBAD = range(10)


def _kh(key):
    return hashlib.sha1(key.encode('utf-8', 'replace')).hexdigest()[:12]


def _roll(g, key, e, now):
    """add one ledger entry that is about to be dropped to the group's rollup totals"""
    try:
        if e[F] <= (_n(g.get('xs')) or 0):           # from before the rollup: its siblings are long gone, so it
            xk = g.get('xk')                           # is left out of the totals (as in totals()); remember it
            if not isinstance(xk, dict):               # only so that a later buy does not bring it back
                xk = g['xk'] = {}
            xk[_kh(key)] = [int(e[F]) // 86400, 0, 0, 1]
            return
        x = g.get('x')
        if not isinstance(x, dict):
            x = g['x'] = {}
        dk = str(int(e[F]) // 86400)
        v = x.get(dk)
        if not isinstance(v, list) or len(v) < 10:
            v = x[dk] = (list(v) + [0] * 10)[:10] if isinstance(v, list) else [0] * 10
        ui, uo = _n(e[UI]) or 0, _n(e[UO]) or 0
        ent, pk, nw = _n(e[E]) or 0, _n(e[P]) or 0, _n(e[N]) or 0
        v[XT] += 1
        v[XI] = round(v[XI] + ui)
        v[XO] = round(v[XO] + uo)
        v[XB] += int(_n(e[NB]) or 0)
        if ent > 0 and pk > 0 and now - e[F] >= MIN_JUDGE:
            m = pk / ent
            v[XJ] += 1
            if m > MAX_X:
                v[XBAD] += 1
            elif m >= 3:
                v[X2] += 1
                v[X3] += 1
            elif m >= 2:
                v[X2] += 1
        held, unsold = 0, 0
        if ui > 0 and uo == 0:
            unsold = 1
            if ent > 0 and nw > 0:
                held = round(ui * min(nw / ent, MAX_X))   # unsold: marked at the last market cap we had
        v[XH] = round(v[XH] + held)
        v[XU] += unsold
        xk = g.get('xk')
        if not isinstance(xk, dict):
            xk = g['xk'] = {}
        xk[_kh(key)] = [int(dk), held, unsold]
    except Exception:
        return


def _x_late(g, key, side, usd):
    """a buy / sell of a token the cap already dropped: count it in the rollup, not as a new token"""
    xk = g.get('xk')
    if not isinstance(xk, dict):
        return False
    r = xk.get(_kh(key))
    if not isinstance(r, list) or len(r) < 3:
        return False
    if len(r) > 3 and r[3]:
        return True                      # dropped before the rollup existed: not counted anywhere
    v = (g.get('x') or {}).get(str(r[0]))
    if not isinstance(v, list) or len(v) < 10:
        return True                      # dropped and already aged out of the window: ignore, never re-add
    if side == 'buy':
        v[XI] = round(v[XI] + usd)
        v[XB] += 1
    else:
        v[XO] = round(v[XO] + usd)
        if r[2]:                         # first sell seen: it is no longer an unsold position
            v[XH] = round(v[XH] - (r[1] or 0))
            v[XU] = max(0, v[XU] - 1)
            r[1], r[2] = 0, 0
    return True


def _n(x):
    try:
        if x is None or isinstance(x, bool):
            return None
        v = float(x)
        return v if v == v and abs(v) != float('inf') else None
    except Exception:
        return None


def _r(x):
    """round a market cap / dollar figure to ~3 significant digits to keep the files small"""
    v = _n(x)
    if v is None or v <= 0:
        return 0
    if v < 100:
        return round(v, 2)
    p = 10 ** max(0, len(str(int(v))) - 3)
    return int(round(v / p) * p)


def _seed_from_pk(gb, st, now, covered=None):
    """first run: take the scanner's 7-day first-buy ledger (st['pk']) so the pages are not empty on day one.
    covered: group id -> oldest move ts we are about to process for it; daily / hourly buy counts for first buys
    from then on come from those moves, so the seed does not count them a second time."""
    pk = st.get('pk') or {}
    covered = covered or {}
    for kk, row in pk.items():
        try:
            gid, key = kk.split('|', 1)
            e, ts, top, sym, out, last, chain = row[:7]
            if not ts or now - ts > KEEP_DAYS * 86400:
                continue
            g = gb.setdefault(gid, {})
            ents = g.setdefault('e', {})
            if key in ents:
                continue
            ents[key] = [int(ts), int(ts), _r(e), _r(max(_n(top) or 0, _n(e) or 0, _n(last) or 0)), _r(last),
                         _r(out), 0, 0, 0, str(sym or '?')[:24], []]
            lb = g.get('lb')
            if not lb or ts > lb[0]:
                g['lb'] = [int(ts), key, str(sym or '?')[:24], 0, _r(e)]
            if gid in covered and ts >= covered[gid]:
                continue                                # the moves of this pass count this buy
            dv = g.setdefault('d', {}).setdefault(str(int(ts) // 86400), [0, 0])
            dv[0] += 1                                  # at least one $50+ buy that day
            if now - ts < 7 * 86400:
                hk = str(int(ts) // 3600)
                h = g.setdefault('h', {})
                h[hk] = h.get(hk, 0) + 1
        except Exception:
            continue


def _add_move(g, m, now):
    ts = int(_n(m.get('ts')) or 0)
    side = m.get('side')
    if not ts or side not in ('buy', 'sell') or not m.get('ca'):
        return
    key = f"{m.get('chain')}|{m.get('ca')}"
    sym = str(m.get('sym') or '?')[:24]
    usd = _n(m.get('usd')) or 0.0
    mc = _n(m.get('mc'))
    ents = g.setdefault('e', {})
    e = ents.get(key)
    late = e is None and g.get('xk') and _x_late(g, key, side, usd)
    if side == 'buy':
        if late:
            pass                     # token already rolled up: money counted there, activity below still counts
        elif e is None:
            e = ents[key] = [ts, ts, _r(mc), _r(mc), _r(mc), 0, 0, 0, 0, sym, []]
        w = m.get('wallet')
        if e is not None:
            if ts < e[F]:
                e[F] = ts
                if mc:
                    e[E] = _r(mc)
            elif not e[E] and mc:
                e[E] = _r(mc)
            e[L] = max(e[L], ts)
            e[UI] = round(e[UI] + usd)
            e[NB] += 1
            e[SY] = sym if sym != '?' else e[SY]
            if mc:
                e[P] = max(e[P] or 0, _r(mc))
            if w and w not in e[WS] and len(e[WS]) < WALLETS_PER_TOKEN:
                e[WS].append(w)
        # activity counters
        lb = g.get('lb')
        if lb and ts - lb[0] >= WAKE_GAP:
            g['wk'] = ts
        if not lb or ts >= lb[0]:
            g['lb'] = [ts, key, sym, round(usd), _r(mc)]
        d = g.setdefault('d', {})
        dk = str(ts // 86400)
        dv = d.setdefault(dk, [0, 0])
        dv[0] += 1
        dv[1] = round(dv[1] + usd)
        if now - ts < 7 * 86400:
            h = g.setdefault('h', {})
            hk = str(ts // 3600)
            h[hk] = h.get(hk, 0) + 1
        if w:
            wl = g.setdefault('w', {})
            if w not in wl or ts >= wl[w][0]:
                wl[w] = [ts, sym]
    else:
        if late or e is None or ts < e[F]:
            return
        e[UO] = round(e[UO] + usd)
        if not e[S] and mc:
            e[S] = _r(mc)            # market cap at the group's first sell after its first buy
        if mc:
            e[P] = max(e[P] or 0, _r(mc))


def _trim(gb, now):
    cut = now - KEEP_DAYS * 86400
    total = []
    for gid, g in list(gb.items()):
        ents = g.get('e') or {}
        for k in [k for k, e in ents.items() if e[F] < cut]:
            ents.pop(k)
        if len(ents) > PER_GROUP:
            def mult(e):
                return (e[P] / e[E]) if e[E] else 0
            best = sorted(ents, key=lambda k: -mult(ents[k]))[:KEEP_BEST]
            late = sorted(ents, key=lambda k: -ents[k][L])
            keep = set(best)
            for k in late:
                if len(keep) >= PER_GROUP:
                    break
                keep.add(k)
            for k in [k for k in ents if k not in keep]:
                _roll(g, k, ents[k], now)        # keep its money and its result in the group's totals
            g['e'] = ents = {k: ents[k] for k in keep}
        d = g.get('d') or {}
        g['d'] = {k: v for k, v in d.items() if int(k) >= cut // 86400}
        h = g.get('h') or {}
        g['h'] = {k: v for k, v in h.items() if int(k) >= (now - 7 * 86400) // 3600}
        wl = g.get('w') or {}
        if len(wl) > WALLETS_PER_GROUP:
            g['w'] = dict(sorted(wl.items(), key=lambda kv: -kv[1][0])[:WALLETS_PER_GROUP])
        if g.get('wk') and now - g['wk'] > KEEP_DAYS * 86400:
            g.pop('wk')
        _trim_x(g, cut)
        if not ents and not g.get('d'):
            gb.pop(gid)
            continue
        total.extend((e[L], gid, k) for k, e in ents.items())
    if len(total) > TOTAL_MAX:                    # drop the stalest entries across all groups
        total.sort()
        for _, gid, k in total[:len(total) - TOTAL_MAX]:
            e = gb[gid]['e'].pop(k, None)
            if e is not None:
                _roll(gb[gid], k, e, now)
        for g in gb.values():
            _trim_x(g, cut)


def _trim_x(g, cut):
    """rollup buckets follow the same 60-day window as the ledger itself; the dropped-token index is capped"""
    x = g.get('x')
    if isinstance(x, dict):
        x = {k: v for k, v in x.items() if str(k).lstrip('-').isdigit() and int(k) >= cut // 86400}
        if x:
            g['x'] = x
        else:
            g.pop('x', None)
    if g.get('xs') and (_n(g.get('xs')) or 0) < cut:
        g.pop('xs', None)                # everything from before the rollup has aged out of the window
    xk = g.get('xk')
    if isinstance(xk, dict):
        xk = {k: v for k, v in xk.items() if isinstance(v, list) and len(v) >= 3 and v[0] >= cut // 86400}
        if len(xk) > XK_MAX:
            xk = dict(sorted(xk.items(), key=lambda kv: -kv[1][0])[:XK_MAX])
        if xk:
            g['xk'] = xk
        else:
            g.pop('xk', None)


def totals(g, now=None):
    """the whole record of one group in the ledger window: kept tokens plus the tokens the cap rolled up.
    [tokens, judged, x2, x3, usd_in, usd_out, buys, held, unsold, bad] (held: unsold positions marked at the last
    market cap seen; bad: judged tokens whose peak reading is over 500x, which callers should leave out)"""
    now = int(now or time.time())
    t = [0] * 10
    for v in (g.get('x') or {}).values():
        if isinstance(v, list) and len(v) >= 10:
            for i in range(10):
                t[i] += v[i] or 0
    xs = _n(g.get('xs')) or 0
    for e in (g.get('e') or {}).values():
        if e[F] <= xs:
            continue                     # kept only for being among the best: counting it would bias the record
        ui, uo = _n(e[UI]) or 0, _n(e[UO]) or 0
        ent, pk, nw = _n(e[E]) or 0, _n(e[P]) or 0, _n(e[N]) or 0
        t[XT] += 1
        t[XI] += ui
        t[XO] += uo
        t[XB] += int(_n(e[NB]) or 0)
        if ent > 0 and pk > 0 and now - e[F] >= MIN_JUDGE:
            m = pk / ent
            t[XJ] += 1
            if m > MAX_X:
                t[XBAD] += 1
            else:
                t[X2] += m >= 2
                t[X3] += m >= 3
        if ui > 0 and uo == 0:
            t[XU] += 1
            if ent > 0 and nw > 0:
                t[XH] += ui * min(nw / ent, MAX_X)
    return [round(v) for v in t]


def _refresh(gb, tokens, st, now):
    """latest / peak market cap after the group's buy, from the token cache and the scanner's peak ledger"""
    pk = st.get('pk') or {}
    for gid, g in gb.items():
        for key, e in (g.get('e') or {}).items():
            info = tokens.get(key) if isinstance(tokens, dict) else None
            if isinstance(info, dict):
                mc, at = _n(info.get('mc')), _n(info.get('at')) or 0
                if mc and at >= e[F]:
                    e[N] = _r(mc)
                    e[P] = max(e[P] or 0, _r(mc))
                    if not e[E] and now - e[F] < 900:
                        e[E] = _r(mc)
                s = str(info.get('sym') or '')
                if s and e[SY] == '?':
                    e[SY] = s[:24]
            row = pk.get(f'{gid}|{key}')
            if row and len(row) >= 7 and abs((row[1] or 0) - e[F]) < 7 * 86400:
                top, last = _n(row[2]) or 0, _n(row[5]) or 0
                e[P] = max(e[P] or 0, _r(top))
                if last and not e[N]:
                    e[N] = _r(last)
                if row[4] and not e[S]:
                    e[S] = _r(row[4])
            for t, m in (((st.get('cpk') or {}).get(key) or {}).get('stair') or []):
                if t >= e[F] - 60:                   # Dec 30: real peak from candles since this group's first buy
                    e[P] = max(e[P] or 0, _r(m))
                    break
            if e[E] and e[P] and e[P] < e[E]:
                e[P] = e[E]


def _export(gb, groups, now, out_dir):
    names = {}
    for g in groups or []:
        try:
            names[g['id']] = g
        except Exception:
            continue
    t_index, t_rows = {}, []

    def ti(key, sym):
        i = t_index.get(key)
        if i is None:
            chain, ca = key.split('|', 1)
            i = t_index[key] = len(t_rows)
            t_rows.append([chain, ca, sym])
        elif t_rows[i][2] == '?' and sym != '?':
            t_rows[i][2] = sym
        return i

    out = {}
    h24, h7 = (now - 86400) // 3600, (now - 7 * 86400) // 3600
    for gid, g in gb.items():
        if names and gid not in names:
            continue
        ents = g.get('e') or {}
        rows = []
        for key, e in sorted(ents.items(), key=lambda kv: -kv[1][F]):
            rows.append([ti(key, e[SY]), e[F], e[L], e[E], e[P], e[N], e[S], e[UI], e[UO], len(e[WS]), e[NB]])
        hh = g.get('h') or {}
        lb = g.get('lb')
        r = dict(e=rows,
                 d={k: v for k, v in sorted((g.get('d') or {}).items())},
                 b24=sum(v for k, v in hh.items() if int(k) >= h24),
                 b7=sum(v for k, v in hh.items() if int(k) >= h7))
        if lb:
            r['lb'] = [lb[0], ti(lb[1], lb[2]), lb[3], lb[4]]
        if g.get('wk'):
            r['wk'] = g['wk']
        if g.get('w'):
            r['w'] = {w: [v[0], v[1]] for w, v in g['w'].items()}
        if g.get('x'):                   # tokens the cap dropped from 'e': [tokens, judged, x2, x3, usd_in,
            xt = [0] * 10                # usd_out, buys, held, unsold, bad] (see cols_x)
            for v in g['x'].values():
                if isinstance(v, list) and len(v) >= 10:
                    xt = [a + (b or 0) for a, b in zip(xt, v[:10])]
            r['x'] = xt
        if g.get('xs'):
            r['xs'] = g['xs']            # record complete only for first buys after this (see _mark_legacy)
        out[gid] = r
    doc = dict(updated=now, days=KEEP_DAYS, links=os.path.exists(os.path.join(out_dir, 'links.json')),
               cols=['token', 'first_buy', 'last_buy', 'entry_mc', 'peak_mc', 'now_mc', 'sell_mc', 'usd_in',
                     'usd_out', 'wallets', 'buys'],
               cols_x=['tokens', 'judged', 'x2', 'x3', 'usd_in', 'usd_out', 'buys', 'held', 'unsold', 'bad'],
               t=t_rows, g=out)
    path = os.path.join(out_dir, 'groupbook.json')
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(doc, f, ensure_ascii=False, separators=(',', ':'))
    os.replace(tmp, path)


def _mark_legacy(g):
    """one time, for a group the old cap already trimmed: the tokens kept for being among its 30 best have lost
    their non-winning siblings for good, so the group's record can only be trusted for first buys after the
    trim line. Every token the cap ever dropped was last bought before the oldest of the 'latest' tokens it kept,
    so every token first bought after that point is still complete."""
    ents = g.get('e') or {}
    if len(ents) < PER_GROUP or g.get('xs'):
        return
    buys = sum(v[0] for v in (g.get('d') or {}).values() if isinstance(v, list) and v)
    if buys <= 1.05 * sum(int(_n(e[NB]) or 0) for e in ents.values()) + 2:
        return                                   # the daily counts match the ledger: nothing was dropped

    def mult(e):
        return (e[P] / e[E]) if e[E] else 0
    best = set(sorted(ents, key=lambda k: -mult(ents[k]))[:KEEP_BEST])
    late = [ents[k][L] for k in ents if k not in best]
    if late:
        g['xs'] = int(min(late))


def update(groups, moves, tokens, st, out_dir, now=None):
    """update the ledger in st['gb'] from this pass's moves and write docs/data/groupbook.json; never raises"""
    try:
        now = int(now or time.time())
        book = st.get('gb')
        if not isinstance(book, dict) or book.get('v') != 1:
            book = {'v': 1, 'at': 0, 'g': {}, 'xv': 1}     # a new ledger has nothing dropped to mark
            st['gb'] = book
            covered = {}
            for m in moves or ():
                try:
                    ts = _n(m.get('ts')) or 0
                    for gid in m.get('groups') or ():
                        if ts and ts < covered.get(gid, float('inf')):
                            covered[gid] = ts
                except Exception:
                    continue
            _seed_from_pk(book['g'], st, now, covered)
        gb = book['g']
        if not book.get('xv'):
            for g in gb.values():
                try:
                    _mark_legacy(g)
                except Exception:
                    continue
            book['xv'] = 1
        mark = _n(book.get('at')) or 0
        top = mark
        new = []
        for m in moves or ():
            try:
                stamp = _n(m.get('new')) or _n(m.get('ts')) or 0
                if stamp > mark:
                    new.append(m)
                    top = max(top, stamp)
            except Exception:
                continue
        new.sort(key=lambda m: _n(m.get('ts')) or 0)
        for m in new:
            try:
                for gid in m.get('groups') or ():
                    _add_move(gb.setdefault(gid, {}), m, now)
            except Exception:
                continue
        book['at'] = top
        _refresh(gb, tokens or {}, st, now)
        _trim(gb, now)
        _export(gb, groups, now, out_dir)
    except Exception:
        return
