#!/usr/bin/env python3
"""SZZ-style attribution for every merged [fix] PR (both periods) that modifies non-test main sources.
For each fix commit C: diff C^..C (-U0, -M) restricted to 'main' category files that exist in C^; for every hunk that
deletes/changes old lines, git blame those lines at C^ (-w -M, optionally --ignore-revs-file for mechanical mass
commits). Pure-insertion hunks are recorded separately by blaming the two lines enclosing the insertion point ('ctx').
Trivial lines (blank, comment-only, import/package, lone braces/parens, annotations-only) are dropped.
Output: data/prstats/szz[-noignore].json  {pr: {files: n, del: {sha: nlines}, ctx: {sha: nlines}, perfile: {path: {sha: n}}}}
Usage: 05_szz.py [--no-ignore] [--control]   (--control = same procedure for non-fix PRs: improve/feat/cleanup/refactor, as a churn baseline)
"""
import subprocess, json, re, os, sys, collections
from multiprocessing import Pool
S = os.environ['S']; R = os.environ['R']
NOIGN = '--no-ignore' in sys.argv
IGN = f'{S}/data/prstats/ignore-revs-curated.txt'
TRIV = re.compile(r'^\s*($|//|/\*|\*|import\s|package\s|[{}()\[\];,]+\s*$|@\w+\s*$|\}\s*else\s*\{\s*$|#)')

def git(*a):
    return subprocess.run(['/usr/bin/git', '-C', R] + list(a), capture_output=True, text=True, errors='replace').stdout

def blame(parent, path, ranges):
    if not ranges: return []
    args = ['blame', '-w', '-M', '--line-porcelain']
    if not NOIGN: args += ['--ignore-revs-file', IGN]
    for a, b in ranges: args += ['-L', f'{a},{b}']
    out = git(*args, parent, '--', path)
    res = []; sha = None; lineno = None
    for line in out.split('\n'):
        m = re.match(r'^([0-9a-f]{40}) (\d+) (\d+)', line)
        if m: sha = m.group(1); lineno = int(m.group(2)); continue
        if line.startswith('\t'):
            res.append((sha, line[1:]))
    return res

def work(p):
    sha = p['sha']; parent = sha + '^'
    files = [f[2] for f in p['files'] if f[3] == 'main' and f[0] is not None]
    if not files: return p['number'], None
    diff = git('diff', '-U0', '-M', '--no-color', parent, sha, '--', *files)
    # also need old paths for renames: parse '--- a/x'
    cur = None; hunks = collections.defaultdict(lambda: ([], []))
    for line in diff.split('\n'):
        if line.startswith('--- '):
            cur = None if line == '--- /dev/null' else line[6:]
        elif line.startswith('+++ ') and line == '+++ /dev/null':
            cur = None  # deleted file: skip (not a repair of lines)
        elif line.startswith('@@') and cur:
            m = re.match(r'^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@', line)
            a = int(m.group(1)); b = int(m.group(2)) if m.group(2) is not None else 1
            if b > 0: hunks[cur][0].append((a, a + b - 1))
            elif a > 0: hunks[cur][1].append((a, a + 1))
    dele = collections.Counter(); ctx = collections.Counter(); perfile = {}
    nfiles = 0
    for path, (dr, cr) in hunks.items():
        if not path.endswith(('.java', '.go', '.py', '.proto', '.kt')): continue
        nfiles += 1
        pf = collections.Counter()
        for s, content in blame(parent, path, dr):
            if not TRIV.match(content): dele[s] += 1; pf[s] += 1
        if cr:
            # clamp end to file length handled by git (error -> empty)
            for s, content in blame(parent, path, cr):
                if not TRIV.match(content): ctx[s] += 1
        if pf: perfile[path] = dict(pf)
    return p['number'], dict(files=nfiles, **{'del': dict(dele), 'ctx': dict(ctx), 'perfile': perfile})

if __name__ == '__main__':
    P = json.load(open(f'{S}/data/prstats/prs.json'))
    TYPES = ('improve', 'feat', 'cleanup', 'refactor') if '--control' in sys.argv else ('fix',)
    todo = [p for p in P if p['period'] in ('cur', 'prev') and p['type'] in TYPES and p['sha']
            and any(f[3] == 'main' for f in p['files'])]
    if '--limit' in sys.argv: todo = todo[-int(sys.argv[sys.argv.index('--limit') + 1]):]
    print(len(todo), 'fix PRs with main-source changes', flush=True)
    res = {}
    with Pool(8) as pool:
        for i, (n, r) in enumerate(pool.imap_unordered(work, todo, chunksize=4)):
            if r is not None: res[n] = r
            if i % 200 == 0: print(i, flush=True)
    json.dump(res, open(f'{S}/data/prstats/szz{"-control" if "--control" in sys.argv else ""}{"-noignore" if NOIGN else ""}.json', 'w'))
    print('done', len(res), 'with del lines:', sum(1 for r in res.values() if r['del']), 'ctx only:', sum(1 for r in res.values() if not r['del'] and r['ctx']))
