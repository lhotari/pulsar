#!/usr/bin/env python3
"""Item 5: simple clone detection on main sources (no external tool).
Normalisation: comments removed, whitespace collapsed, blank / import / package / annotation-only / brace-only lines dropped.
A clone = a window of K consecutive normalised lines (exact text match, Type-1) occurring in >= 2 places.
usage: clones.py S label=rev [label=rev...]   (the LAST one gets the detailed pair report)
"""
import collections
import hashlib
import json
import os
import re
import subprocess
import sys
import tarfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402

REPO = '<repo>'
S = sys.argv[1]
K = 10
MINCHARS = 250  # a window must carry at least this many characters
TRIVIAL = re.compile(r'^(?:[{}()\[\];,]+|@\w+(?:\([^)]*\))?|import\b.*|package\b.*|else\s*\{?|\}\s*else\s*\{|try\s*\{|return;|break;|continue;)$')


def norm_lines(text):
    nc, _, _ = javalib.strip(text)
    out = []
    for i, ln in enumerate(nc.split('\n')):
        s = ' '.join(ln.split())
        if not s or TRIVIAL.match(s):
            continue
        out.append((i + 1, s))
    return out


def load(rev):
    p = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'archive', rev, '--', '*.java'], stdout=subprocess.PIPE)
    files = {}
    tf = tarfile.open(fileobj=p.stdout, mode='r|')
    for ti in tf:
        if ti.isfile() and ti.name.endswith('.java') and javalib.srcset(ti.name) == 'main' and not ti.name.startswith('pulsar-io/'):
            files[ti.name] = norm_lines(tf.extractfile(ti).read().decode('utf-8', 'replace'))
    p.wait()
    return files


def analyse(files, detail=False):
    index = collections.defaultdict(list)
    for f, lines in files.items():
        txt = [s for _, s in lines]
        for i in range(len(txt) - K + 1):
            w = '\n'.join(txt[i:i + K])
            if len(w) < MINCHARS:
                continue
            index[hashlib.md5(w.encode()).digest()].append((f, i))
    dup_any = collections.defaultdict(set)    # file -> set of line idx duplicated anywhere (incl. same file)
    dup_cross = collections.defaultdict(set)  # duplicated in another file
    pair = collections.defaultdict(lambda: (set(), set()))
    for h, locs in index.items():
        if len(locs) < 2:
            continue
        fs = set(f for f, _ in locs)
        for f, i in locs:
            dup_any[f].update(range(i, i + K))
            if len(fs) > 1:
                dup_cross[f].update(range(i, i + K))
        if detail and 1 < len(fs) and len(locs) <= 12:
            for a_i in range(len(locs)):
                for b_i in range(a_i + 1, len(locs)):
                    (fa, ia), (fb, ib) = locs[a_i], locs[b_i]
                    if fa == fb:
                        continue
                    if fa > fb:
                        fa, ia, fb, ib = fb, ib, fa, ia
                    pa, pb = pair[(fa, fb)]
                    pa.update(range(ia, ia + K))
                    pb.update(range(ib, ib + K))
    total = sum(len(v) for v in files.values())
    res = dict(files=len(files), sig_lines=total, dup_any=sum(len(v) for v in dup_any.values()),
               dup_cross=sum(len(v) for v in dup_cross.values()))
    return res, pair, dup_cross


def overlap(files, a, b):
    """share of A's normalised lines (>= 25 chars) that also occur in B (multiset)."""
    fa = [f for f in files if f.endswith('/' + a + '.java')]
    fb = [f for f in files if f.endswith('/' + b + '.java')]
    if not fa or not fb:
        return None
    la = collections.Counter(s for _, s in files[fa[0]] if len(s) >= 25)
    lb = collections.Counter(s for _, s in files[fb[0]] if len(s) >= 25)
    common = sum((la & lb).values())
    return dict(a=a, b=b, a_lines=sum(la.values()), b_lines=sum(lb.values()), common=common,
                share_a=round(100.0 * common / max(1, sum(la.values())), 1), share_b=round(100.0 * common / max(1, sum(lb.values())), 1))


out = []
trend = []
args = sys.argv[2:]
for n, a in enumerate(args):
    label, rev = a.split('=')
    files = load(rev)
    last = n == len(args) - 1
    res, pair, dup_cross = analyse(files, detail=last)
    res['label'] = label
    trend.append(res)
out.append('Clone window: %d consecutive normalised lines, >= %d chars, exact match after comment/whitespace normalisation.' % (K, MINCHARS))
out.append('')
out.append('| snapshot | main files | significant lines | lines in any clone | share | lines cloned across files | share |')
out.append('|---|---:|---:|---:|---:|---:|---:|')
for r in trend:
    out.append('| %s | %d | %d | %d | %.1f%% | %d | %.1f%% |' % (r['label'], r['files'], r['sig_lines'], r['dup_any'], 100.0 * r['dup_any'] / r['sig_lines'],
                                                           r['dup_cross'], 100.0 * r['dup_cross'] / r['sig_lines']))
out.append('')
out.append('Largest cross-file clone pairs at %s (lines of A covered by windows also present in B):' % trend[-1]['label'])
out.append('')
out.append('| # | file A | file B | cloned lines in A | A size (sig. lines) | cloned lines in B | B size |')
out.append('|---:|---|---|---:|---:|---:|---:|')
top = sorted(pair.items(), key=lambda kv: -min(len(kv[1][0]), len(kv[1][1])))[:40]
for i, ((fa, fb), (pa, pb)) in enumerate(top):
    out.append('| %d | %s | %s | %d | %d | %d | %d |' % (i + 1, os.path.basename(fa)[:-5], os.path.basename(fb)[:-5], len(pa), len(files[fa]), len(pb), len(files[fb])))
# by module of cloned lines
bymod = collections.Counter()
for f, s in dup_cross.items():
    bymod[f.split('/')[0]] += len(s)
out.append('')
out.append('Cross-file cloned lines by module: ' + ', '.join('%s %d' % kv for kv in bymod.most_common(12)))
out.append('')
out.append('Line-set overlap for sibling pairs asked about (share of A lines >= 25 chars that also occur verbatim in B):')
out.append('')
out.append('| A | B | A lines | B lines | common | % of A | % of B |')
out.append('|---|---|---:|---:|---:|---:|---:|')
for a, b in [('PersistentDispatcherMultipleConsumers', 'PersistentDispatcherMultipleConsumersClassic'),
             ('PersistentStickyKeyDispatcherMultipleConsumers', 'PersistentStickyKeyDispatcherMultipleConsumersClassic'),
             ('PersistentDispatcherSingleActiveConsumer', 'NonPersistentDispatcherSingleActiveConsumer'),
             ('PersistentDispatcherMultipleConsumers', 'NonPersistentDispatcherMultipleConsumers'),
             ('PersistentTopic', 'NonPersistentTopic'), ('PersistentSubscription', 'NonPersistentSubscription'),
             ('PersistentReplicator', 'NonPersistentReplicator'),
             ('ConsumerImpl', 'MultiTopicsConsumerImpl'), ('ConsumerImpl', 'ZeroQueueConsumerImpl'),
             ('ProducerImpl', 'PartitionedProducerImpl'), ('ModularLoadManagerImpl', 'ExtensibleLoadManagerImpl'),
             ('PersistentTopics', 'NonPersistentTopics'), ('BucketDelayedDeliveryTracker', 'InMemoryDelayedDeliveryTracker'),
             ('MLPendingAckStore', 'MetadataPendingAckStore'), ('TopicTransactionBuffer', 'MetadataTransactionBuffer'),
             ('ScalableTopicProducer', 'ProducerImpl'), ('ScalableQueueConsumer', 'ConsumerImpl'),
             ('ScalableStreamConsumer', 'ScalableQueueConsumer'), ('ScalableCheckpointConsumer', 'ScalableStreamConsumer')]:
    o = overlap(files, a, b)
    if o:
        out.append('| %s | %s | %d | %d | %d | %s | %s |' % (a, b, o['a_lines'], o['b_lines'], o['common'], o['share_a'], o['share_b']))
open(os.path.join(S, 'findings/hs-clones.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
