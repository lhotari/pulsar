#!/usr/bin/env python3
"""Item 5: do sibling/fork classes receive the same fixes? Counts commits (and [fix] commits) touching A only, B only, both."""
import subprocess, sys, os, re
REPO = '<repo>'
S = sys.argv[1]
def commits(name, since, until):
    out = subprocess.run(['/usr/bin/git', '-C', REPO, 'log', '--first-parent', '--since', since, '--until', until, '--format=%h\t%cs\t%s', '--', ':(glob)**/src/main/**/' + name + '.java'], capture_output=True, text=True).stdout
    return {l.split('\t')[0]: l.split('\t') for l in out.strip().split('\n') if l}
MASSRX = re.compile(r'PIP-467|PIP-472|Checkstyle|Xlint|compile warnings|Remove support for V1|PIP-465|Jetty 12')
PAIRS = [('PersistentDispatcherMultipleConsumers', 'PersistentDispatcherMultipleConsumersClassic', '2024-10-10', '2026-09-21'),
         ('PersistentStickyKeyDispatcherMultipleConsumers', 'PersistentStickyKeyDispatcherMultipleConsumersClassic', '2024-10-10', '2026-09-21'),
         ('PersistentTopic', 'NonPersistentTopic', '2025-11-30', '2026-11-30'),
         ('PersistentSubscription', 'NonPersistentSubscription', '2025-11-30', '2026-11-30'),
         ('PersistentDispatcherMultipleConsumers', 'PersistentDispatcherSingleActiveConsumer', '2025-11-30', '2026-11-30'),
         ('PersistentDispatcherMultipleConsumers', 'PersistentStickyKeyDispatcherMultipleConsumers', '2025-11-30', '2026-11-30'),
         ('ConsumerImpl', 'MultiTopicsConsumerImpl', '2025-11-30', '2026-11-30'),
         ('ProducerImpl', 'PartitionedProducerImpl', '2025-11-30', '2026-11-30'),
         ('ModularLoadManagerImpl', 'ExtensibleLoadManagerImpl', '2025-11-30', '2026-11-30'),
         ('GeoPersistentReplicator', 'ShadowReplicator', '2025-11-30', '2026-11-30'),
         ('TopicPoliciesImpl', 'TopicsImpl', '2025-11-30', '2026-11-30'),
         ('MultiTopicQueueConsumer', 'MultiTopicStreamConsumer', '2026-04-01', '2026-11-30'),
         ('ScalableQueueConsumer', 'ScalableStreamConsumer', '2026-04-01', '2026-11-30')]
out = ['| A | B | window | commits A only (fix) | commits B only (fix) | both (fix) | share of A-fixes that also touched B |', '|---|---|---|---:|---:|---:|---:|']
detail = []
for a, b, s, u in PAIRS:
    ca = {h: v for h, v in commits(a, s, u).items() if not MASSRX.search(v[2])}
    cb = {h: v for h, v in commits(b, s, u).items() if not MASSRX.search(v[2])}
    fx = lambda d, hs: sum(1 for h in hs if re.match(r'\s*\[fix\]', d[h][2], re.I))
    ao, bo, both = set(ca) - set(cb), set(cb) - set(ca), set(ca) & set(cb)
    fa = fx(ca, ao) + fx(ca, both)
    out.append('| %s | %s | %s..%s | %d (%d) | %d (%d) | %d (%d) | %s |' % (a, b, s, u, len(ao), fx(ca, ao), len(bo), fx(cb, bo), len(both), fx(ca, both),
               ('%d%%' % round(100.0 * fx(ca, both) / fa)) if fa else 'n/a'))
    if 'Classic' in b:
        for h in sorted(ao, key=lambda h: ca[h][1]):
            if re.match(r'\s*\[fix\]', ca[h][2], re.I): detail.append('A-only fix: %s %s %s' % tuple(ca[h]))
        for h in sorted(bo, key=lambda h: cb[h][1]):
            detail.append('Classic-only: %s %s %s' % tuple(cb[h]))
open(os.path.join(S, 'findings/hs-siblings.md'), 'w').write('\n'.join(out) + '\n\n' + '\n'.join(detail) + '\n')
print('\n'.join(out)); print('\n'.join(detail))
