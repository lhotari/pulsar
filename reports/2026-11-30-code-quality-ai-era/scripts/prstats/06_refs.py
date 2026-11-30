#!/usr/bin/env python3
"""Extract references from PR title+body to EARLIER merged master PRs and classify the sentence context.
Classes (per mention; a (source,target) pair takes the strongest class seen):
  causal     - target introduced / caused / regressed / broke the thing being fixed
  incomplete - source is a follow-up to / completes / fixes a gap left by target
  other      - any other mention (similar to, see, depends on, builds on, test added in ...)
Output data/prstats/refs.json: list of {src, tgt, cls, ctx, src_merged, tgt_merged, age_days}
"""
import sys, os; sys.path.insert(0, os.path.dirname(__file__))
from common import *
P = load()
H = json.load(open(f'{S}/data/prstats/history.json'))['bypr']
H = {int(k): v for k, v in H.items()}
MENT = re.compile(r'(?:(?P<repo>[\w.-]+/[\w.-]+)#(?P<n1>\d{3,5}))|(?:github\.com/(?P<repo2>[\w.-]+/[\w.-]+)/(?:pull|issues)/(?P<n2>\d{3,5}))|(?:(?<![\w/&])#(?P<n3>\d{3,5})\b)')
CAUSAL = re.compile(r'''introduc|regress|caused\s+by|\bcause[sd]?\b|\bbroke\b|\bbroken\b|\bbreaks?\b|\bsince\s+(?:PR\s*)?\[?\#|\bafter\s+(?:PR\s*)?\[?\#|
    \bafter\s+(?:the\s+)?(?:change|refactor|fix|merge|migration)|side[\s-]effect|\bbug\s+in\b|culprit|\brevert|root\s+cause|
    \#\d+\]?(?:\([^)]*\))?\s+(?:\([^)]*\)\s+)?(?:has\s+|had\s+|have\s+|accidentally\s+|inadvertently\s+|unintentionally\s+|mistakenly\s+|also\s+|only\s+|then\s+)?
      (?:added|changed|removed|made|replaced|moved|switched|refactored|started|stopped|dropped|rewrote|reworked|converted|migrated|renamed|enabled|disabled|turned|exposed|left|missed|forgot|deleted|inlined|swapped|altered|modified|updated|set|bumped|upgraded)|
    (?:added|changed|removed|introduced|refactored|modified|merged|landed|reworked|converted|migrated|replaced|enabled|exposed)\s+(?:in|by|with|via)\s+(?:PR\s*)?\[?(?:https://github\.com/apache/pulsar/pull/|apache/pulsar)?\#?\d|
    \bdue\s+to\s+(?:PR\s*)?\[?\#|\bas\s+of\s+\[?\#|accident|inadvertent|unintentional|unintended|mistake|\bwrong(?:ly)?\b|\bincorrect(?:ly)?\b|overs(?:ight|aw)|slipped|
    \bfrom\s+(?:PR\s*)?\[?\#\d+\]?(?:\([^)]*\))?\s*[,.:)]''', re.I | re.X)
INCOMPL = re.compile(r'''follow[\s-]?up|followup|incomplet|\bmissed\b|\bmissing\b|left\s+(?:out|behind|over|unfixed|open|untouched|unchanged|in\s+place)|leftover|
    (?:did\s+not|didn'?t|does\s+not|doesn'?t|never|not)\s+(?:fully\s+|completely\s+|entirely\s+)?(?:fix|cover|handle|address|update|include|appl|protect|touch|chang|remov|migrat|convert|close)|
    \bonly\s+(?:fixed|covered|handled|addressed|updated|applied|protected|changed|partially)|partial|\bstill\b|not\s+fully|overlooked|\bgap\b|remaining|\brest\s+of\b|
    same\s+(?:bug|issue|problem|race|leak|pattern|fix|class\s+of|kind|root\s+cause|flaw|mistake)|complet(?:es|ing)\s|complements|\bsibling\b|counterpart|
    continu(?:es|ation|ing)|\bpart\s+\d|another\s+(?:instance|case|occurrence|place|path|variant)|same\s+as\b|\banalog|like\s+\[?\#|mirrors?\b|\bextends?\b''', re.I | re.X)
def clean(body):
    body = re.sub(r'<!--.*?-->', ' ', body, flags=re.S)
    body = re.sub(r'```.*?```', ' ', body, flags=re.S)
    # drop links that point to other repositories (dependabot changelogs, upstream issues), keep apache/pulsar ones
    def mdlink(m):
        return m.group(0) if re.search(r'github\.com/apache/pulsar/(pull|issues)/', m.group(2)) else ' '
    body = re.sub(r'\[([^\]]*)\]\((https?://[^)\s]*)\)', mdlink, body)
    def alink(m):
        return m.group(0) if re.search(r'github\.com/apache/pulsar/(pull|issues)/', m.group(1)) else ' '
    body = re.sub(r'<a\s+href="([^"]*)"[^>]*>.*?</a>', alink, body, flags=re.S)
    body = re.sub(r'<[^>]+>', ' ', body)
    # drop the PR template tail (documentation / matching PR checkboxes)
    body = re.split(r'###\s*Does this pull request potentially affect', body)[0]
    body = re.split(r'###\s*Documentation', body)[0]
    return body
def sentences(text):
    # split to lines/bullets then sentences, keep reasonably short contexts
    out = []
    for para in re.split(r'\n\s*\n|\n(?=\s*[-*]\s)|\n(?=#+\s)', text):
        para = ' '.join(para.split())
        for s in re.split(r'(?<=[.!?])\s+(?=[A-Z`\[#*-])', para):
            if s.strip(): out.append(s.strip())
    return out
rank = {'other': 0, 'incomplete': 1, 'causal': 2}
refs = {}
closes = re.compile(r'\b(?:fix(?:es|ed)?|close[sd]?|resolve[sd]?)\s*:?\s*(?:https://github\.com/apache/pulsar/(?:issues|pull)/|apache/pulsar)?#?\s*$', re.I)
for p in P:
    if p['period'] not in ('cur', 'prev'): continue
    text = p['title'] + '.\n\n' + clean(p['body'])
    for s in sentences(text):
        for m in MENT.finditer(s):
            repo = m.group('repo') or m.group('repo2')
            if repo and repo.lower() != 'apache/pulsar': continue
            n = int(m.group('n1') or m.group('n2') or m.group('n3'))
            if n == p['number'] or n not in H: continue
            t = H[n]
            if ts(t['cdate']) >= ts(p['mergedAt']): continue
            cls = 'causal' if CAUSAL.search(s) else ('incomplete' if INCOMPL.search(s) else 'other')
            pre = s[:m.start()]
            key = (p['number'], n)
            r = refs.get(key)
            if r is None or rank[cls] > rank[r['cls']]:
                ctx = s if len(s) < 420 else s[max(0, m.start() - 200):m.end() + 200]
                refs[key] = dict(src=p['number'], tgt=n, cls=cls, ctx=ctx, src_merged=p['mergedAt'], tgt_merged=t['cdate'],
                                 age_days=round((ts(p['mergedAt']) - ts(t['cdate'])).total_seconds() / 86400, 2),
                                 src_type=p['type'], period=p['period'], tgt_subject=t['subject'])
out = sorted(refs.values(), key=lambda r: (r['src'], r['tgt']))
json.dump(out, open(f'{S}/data/prstats/refs.json', 'w'), indent=0)
for per in ('prev', 'cur'):
    rs = [r for r in out if r['period'] == per]
    print(per, 'pairs', len(rs), collections.Counter(r['cls'] for r in rs), 'from fix PRs:', collections.Counter(r['cls'] for r in rs if r['src_type'] == 'fix'),
          'distinct fix src:', len({r['src'] for r in rs if r['src_type'] == 'fix'}))
