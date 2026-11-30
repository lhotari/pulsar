#!/usr/bin/env python3
"""Build unified PR dataset data/prstats/prs.json from gh JSON + git log.
Periods: cur = mergedAt in [2025-11-30, 2026-11-30); prev = [2024-11-30, 2025-11-30).
Month bucket 'ym': calendar month of mergedAt (UTC), except the single day Nov 30 is folded into December
so each period has 12 buckets Dec..Nov.
"""
import json, os, re, glob, collections
S = os.environ['S']
D = f'{S}/data'
raw = {}
for f in sorted(glob.glob(f'{D}/prstats/prev-*.json')):
    for p in json.load(open(f)):
        raw[p['number']] = p
for p in json.load(open(f'{D}/merged-all.json')):
    raw[p['number']] = p
p = json.load(open(f'{D}/prstats/extra-27194.json')); raw[p['number']] = p
git = json.load(open(f'{D}/prstats/gitlog.json'))
bysha = {c['sha']: c for c in git}
bypr = {c['pr']: c for c in git}

TEST_PREFIX = ('tests/', 'testmocks/', 'microbench/', 'pulsar-client-tools-test/', 'buildtools/')
BUILD_PREFIX = ('gradle/', '.github/', 'build-logic/', 'pulsar-build/', 'build/', 'docker/', 'distribution/', 'src/',
                '.mvn/', 'jetty-upgrade/', 'pulsar-bom/', 'buildSrc/')
def fcat(path):
    path = re.sub(r'\{[^}]* => ([^}]*)\}', r'\1', path)
    path = path.split(' => ')[-1]
    base = path.rsplit('/', 1)[-1]
    if '/src/test/' in path or '/src/testFixtures/' in path or path.startswith(TEST_PREFIX) or base.endswith('_test.go') \
            or '/src/integrationTest/' in path:
        return 'test'
    if base.endswith('.md') or path.startswith(('pip/', 'spec/', 'site2/', 'wiki/')):
        return 'docs'
    if base in ('build.gradle.kts', 'settings.gradle.kts', 'pom.xml', 'gradle.properties', 'gradlew', 'gradlew.bat',
                'build.gradle', '.gitignore', '.asf.yaml', 'mvnw', 'mvnw.cmd', '.gitattributes') \
            or path.startswith(BUILD_PREFIX) or base.startswith(('LICENSE', 'NOTICE')):
        return 'build'
    if path.startswith(('conf/', 'bin/', 'deployment/')):
        return 'conf'
    if '/src/main/' in path or path.startswith('pulsar-function-go/'):
        return 'main'
    return 'other'

def norm_path(path):
    path = re.sub(r'\{[^}]* => ([^}]*)\}', r'\1', path)
    return path.split(' => ')[-1].replace('//', '/')

def parse_title(t):
    t = t.strip()
    if re.match(r'^\[?revert\]?\b|^Revert\b', t, re.I):
        typ = 'revert'
    else:
        m = re.match(r'^\[\s*(\w+)\s*\]', t)
        typ = m.group(1).lower() if m else 'untagged'
    tags = re.findall(r'\[\s*([^\]]+?)\s*\]', re.match(r'^(\s*\[[^\]]*\])*', t).group(0))
    scopes = [s.lower().strip() for s in tags[1:]] if tags and typ != 'untagged' else []
    if typ == 'revert':
        scopes = [s.lower() for s in tags if s.lower() != 'revert']
    return typ, scopes

def bucket(ts):
    ym = ts[:7]
    if ts[5:10] == '11-30':
        ym = f'{int(ts[:4]) + 1 if False else ts[:4]}-12'
    return ym

out = []
for n, p in sorted(raw.items()):
    m = p['mergedAt']
    if m >= '2025-11-30': per = 'cur'
    elif m >= '2024-11-30': per = 'prev'
    else: per = 'older'
    if p.get('baseRefName', 'master') != 'master':
        continue
    c = bysha.get(p['mergeCommit']['oid']) if p.get('mergeCommit') else None
    c = c or bypr.get(n)
    files = [[a, d, norm_path(f), fcat(f)] for a, d, f in c['files']] if c else None
    typ, scopes = parse_title(p['title'])
    out.append(dict(number=n, title=p['title'], author=p['author']['login'], is_bot=p['author'].get('is_bot', False),
                    mergedAt=m, createdAt=p['createdAt'], additions=p['additions'], deletions=p['deletions'],
                    changedFiles=p['changedFiles'], labels=[l['name'] for l in p['labels']], body=p.get('body') or '',
                    mergedBy=(p.get('mergedBy') or {}).get('login'), sha=c['sha'] if c else None,
                    cbody=c['body'] if c else '', files=files, type=typ, scopes=scopes, period=per, ym=bucket(m)))
json.dump(out, open(f'{D}/prstats/prs.json', 'w'))
cnt = collections.Counter(p['period'] for p in out)
print(cnt, 'no git commit:', [p['number'] for p in out if p['sha'] is None][:20])
print(collections.Counter(p['type'] for p in out if p['period'] == 'cur').most_common())
print(collections.Counter(p['type'] for p in out if p['period'] == 'prev').most_common())
# git commits in periods without a PR record
prs = {p['number'] for p in out}
for c in git:
    if c['cdate'] >= '2024-11-30' and c['pr'] not in prs:
        print('commit w/o PR record:', c['sha'][:10], c['cdate'], c['subject'][:90])
oc = collections.Counter(f[3] for p in out if p['period'] == 'cur' for f in p['files'] or [])
print(oc)
oth = collections.Counter(f[2] for p in out if p['period'] == 'cur' for f in p['files'] or [] if f[3] == 'other')
print(oth.most_common(40))
