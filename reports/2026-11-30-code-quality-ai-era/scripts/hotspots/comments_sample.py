#!/usr/bin/env python3
"""Item 4: sample of `//` comment blocks ADDED since 2026-06-01 in main sources that directly precede (<=2 lines) an added
line matching a workaround-ish construct. Deterministic sample (seed 42) for manual classification."""
import json, os, random, re, subprocess, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib, scan
REPO = scan.REPO
S = sys.argv[1]
N = int(sys.argv[2]) if len(sys.argv) > 2 else 80
KEYS = ['sync_block', 'is_done', 'is_completed_exc', 'get_now', 'async_hop', 'exec_lambda', 'schedule', 'delayed_executor', 'catch_throwable',
        'catch_named_ignore', 'atomic_boolean', 'join', 'get_timeout', 'thread_sleep']
EXTRA = {'volatile_field': re.compile(r'\bvolatile\b'), 'bool_flag': re.compile(r'^\s*(?:private|protected)?\s*(?:volatile\s+)?boolean\s+\w+\s*(?:=\s*(?:true|false))?;'),
         'catch_any': re.compile(r'catch\s*\(\s*(?:Exception|Throwable|RuntimeException)\b'), 'retry': re.compile(r'(?i)\bretry\w*\(|reschedul\w*\(')}
RX = {k: scan.NC_C[k] for k in KEYS}
RX.update(EXTRA)
raw = subprocess.run(['/usr/bin/git', '-C', REPO, 'log', '-p', '-U0', '--first-parent', '--no-renames', '--since', '2026-06-01',
                      '--format=@@@%h%x09%cs%x09%s', '--', ':(glob)**/src/main/java/**/*.java'], capture_output=True).stdout.decode('utf-8', 'replace')
items = []
total_cmt_lines = 0
h = d = s = path = None
hunk = []
def flush():
    global total_cmt_lines
    if not path or path.startswith('pulsar-io/'):
        return
    i = 0
    while i < len(hunk):
        if re.match(r'\s*//', hunk[i][1]):
            j = i
            while j < len(hunk) and re.match(r'\s*//', hunk[j][1]):
                j += 1
            total_cmt_lines += j - i
            nxt = [x[1] for x in hunk[j:j + 2]]
            hit = [k for k, rx in RX.items() if any(rx.search(l) for l in nxt)]
            if hit:
                items.append(dict(commit=h, date=d, subject=s, path=path, line=hunk[i][0], comment=' '.join(re.sub(r'^\s*//\s?', '', x[1]).strip() for x in hunk[i:j]),
                                  code=nxt[0].strip() if nxt else '', hit=hit))
            i = j
        else:
            i += 1
for ln in raw.split('\n'):
    if ln.startswith('@@@'):
        flush(); hunk = []
        h, d, s = ln[3:].split('\t', 2); path = None
    elif ln.startswith('+++ '):
        flush(); hunk = []
        path = ln[6:] if ln.startswith('+++ b/') else None
    elif ln.startswith('@@ '):
        flush(); hunk = []
        m = re.match(r'@@ -\d+(?:,\d+)? \+(\d+)', ln)
        cur = int(m.group(1))
    elif ln.startswith('+') and not ln.startswith('+++'):
        hunk.append((cur, ln[1:])); cur += 1
flush()
print('added // comment lines in main since 2026-06-01:', total_cmt_lines, '; comment blocks directly preceding a workaround-ish construct:', len(items), file=sys.stderr)
random.seed(42)
sample = random.sample(items, min(N, len(items)))
# locate at HEAD
for it in sample:
    try:
        cur = open(os.path.join(REPO, it['path'])).read().split('\n')
    except OSError:
        it['head_line'] = None; continue
    first = it['comment'][:60]
    it['head_line'] = next((i + 1 for i, l in enumerate(cur) if re.sub(r'^\s*//\s?', '', l).strip().startswith(first[:50]) and first), None)
json.dump({'total_added_comment_lines': total_cmt_lines, 'candidates': len(items), 'sample': sample}, open(os.path.join(S, 'data/hs/comments-sample.json'), 'w'), indent=1)
for n, it in enumerate(sample):
    print('%02d %s:%s [%s %s] hit=%s\n    // %s\n    >> %s' % (n, os.path.basename(it['path']), it['head_line'], it['commit'], it['date'], ','.join(it['hit']), it['comment'][:330], it['code'][:110]))
