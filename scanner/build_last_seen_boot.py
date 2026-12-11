"""Build data/last_seen_boot.json from the repo's git history (one-off)."""
import json, subprocess, sys, time
repo = sys.argv[1]
step = int(sys.argv[2]) if len(sys.argv) > 2 else 4
def revs(path):
    return subprocess.run(['git', '-C', repo, 'log', '--reverse', '--format=%H %ct', '--', path],
                          capture_output=True, text=True).stdout.split('\n')
cat = subprocess.Popen(['git', '-C', repo, 'cat-file', '--batch'], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
def blob(rev, path):
    cat.stdin.write(f'{rev}:{path}\n'.encode()); cat.stdin.flush()
    hdr = cat.stdout.readline().split()
    if hdr[-1] == b'missing':
        return None
    n = int(hdr[2]); data = cat.stdout.read(n); cat.stdout.read(1)
    return data
last = {}
first_ts = None
gaps = []
for path in ('docs/data/moves.json', 'docs/data/kol_moves.json'):
    rs = [r.split() for r in revs(path) if r]
    idx = list(range(0, len(rs), step))
    if idx[-1] != len(rs) - 1:
        idx.append(len(rs) - 1)
    prev_max = None
    for i in idx:
        h, ct = rs[i]
        try:
            rows = json.loads(blob(h, path)).get('rows', [])
        except Exception:
            continue
        if not rows:
            continue
        lo = min(m['ts'] for m in rows); hi = max(m['ts'] for m in rows)
        if prev_max is not None and lo > prev_max + 60:
            gaps.append((path, prev_max, lo))
        prev_max = max(prev_max or 0, hi)
        first_ts = min(first_ts or lo, lo)
        for m in rows:
            w = m['wallet']
            if m['ts'] > last.get(w, 0):
                last[w] = m['ts']
# when each wallet was first watched: first commit of seed.txt / flags.txt that names it
watch_from = {}
for path in ('data/seed.txt', 'data/flags.txt'):
    for r in revs(path):
        if not r: continue
        h, ct = r.split()
        txt = (blob(h, path) or b'').decode('utf-8', 'replace')
        for line in txt.split('\n'):
            p = line.split('|')
            ws = []
            if path.endswith('seed.txt') and len(p) >= 10 and not p[0].startswith('#'):
                ws = [(t.partition(':')[0], p[1]) for t in p[9].split()]
            elif p[0] == 'ring' and len(p) >= 6:
                ws = [(p[2], p[1])]
            elif p[0] == 'kol' and len(p) >= 8:
                ws = [(x, p[1]) for x in p[2].split(';') if x]
            for w, ch in ws:
                w = w if ch == 'Solana' else w.lower()
                watch_from.setdefault(w, int(ct))
out = {}
for w, t in watch_from.items():
    out[w] = max(last.get(w, 0), t)
for w, t in last.items():
    out.setdefault(w, t)
print('wallets', len(out), 'with moves', len(last), 'history from', time.strftime('%Y-%m-%d %H:%M', time.gmtime(first_ts)),
      'gaps', len(gaps), gaps[:5], file=sys.stderr)
quiet = sorted(((time.time() - t) / 86400 for t in out.values()), reverse=True)
print('quiet 30d+:', sum(q >= 30 for q in quiet), 'max', round(quiet[0], 1), file=sys.stderr)
json.dump(dict(note='per-wallet last seen activity (or the time we started watching it), built once from git history '
                    'of docs/data/moves.json + kol_moves.json + data/seed.txt + data/flags.txt; scan.py merges it into '
                    'data/state.json last_seen on its first run', built=int(time.time()), since=first_ts, w=out),
          sys.stdout, separators=(',', ':'))
