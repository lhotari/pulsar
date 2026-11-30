#!/usr/bin/env python3
"""Item 6: classify test classes by root base class (broker-starting vs unit-level)."""
import json, os, sys, collections, re
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib
S = sys.argv[1]
BROKER = re.compile(r'^(MockedPulsarServiceBaseTest|MockedPulsarStandalone|SharedPulsarBaseTest|SharedPulsarCluster|MultiBrokerBaseTest|MultiBrokerTestZKBaseTest|BkEnsemblesTestBase|CanReconnectZKClientPulsarServiceBaseTest|TestPulsarService|ReplicatorTestBase|OneWayReplicatorTestBase|GeoReplicationWithConfigurationSyncTestBase|TransactionTestBase|TransactionMetaStoreTestBase|BrokerTestBase|ProducerConsumerBase|TlsProducerConsumerBase|V5ClientBaseTest|ExtensibleLoadManagerImplBaseTest|AbstractWebSocketHandlerTest|PulsarFunctionTlsTest|SimpleProxyExtensionTestBase|AuthenticatedProducerConsumerTest|MetadataStoreBatchingTest_NONE)$')
CONTAINER = re.compile(r'^(PulsarTestSuite|PulsarClusterTestBase|PulsarTestBase|TopicMessagingBase|MessagingBase|PulsarStandaloneTestSuite|PulsarStandaloneTestBase|PulsarFunctionsTestBase|PulsarTieredStorageTestSuite|TestRetrySupport.*Container|PulsarIOTestBase|FunctionsCLITest|.*TestSuite|PulsarContainer.*|.*ClusterTest.*Base)$')
STORAGE = re.compile(r'^(MockedBookKeeperTestCase|BookKeeperClusterTestCase|BaseMetadataStoreTest|MetadataStoreTest|TestZKServer.*|BookkeeperClusterTestCase|OpportunisticStripedTestBase)$')
def run(label):
    files = json.load(open(os.path.join(S, 'data/hs/snap-%s.json' % label)))['files']
    ext = {}
    for p, m in files.items():
        if javalib.srcset(p) == 'test' and '_extends' in m:
            ext[m['_extends'][0]] = m['_extends'][1].split('.')[-1]
    def root(c):
        seen = [c]
        while c in ext and ext[c] not in seen:
            c = ext[c]; seen.append(c)
        return c, seen
    cat = collections.Counter(); tests = collections.Counter(); roots = collections.Counter(); loc = collections.Counter()
    for p, m in files.items():
        if javalib.srcset(p) != 'test' or not m.get('test_annot') or p.startswith('pulsar-io/'):
            continue
        cls = os.path.basename(p)[:-5]
        r, chain = root(cls)
        top = p.split('/')[0]
        if top == 'tests' or any(CONTAINER.match(c) for c in chain[1:]):
            k = 'container/integration (tests/ module, Docker)'
        elif any(BROKER.match(c) for c in chain[1:]):
            k = 'in-JVM broker via base class'
        elif any(STORAGE.match(c) for c in chain[1:]):
            k = 'mocked BookKeeper / metadata-store base'
        elif m.get('ext_mocked_base') or m.get('ext_shared_base'):
            k = 'in-JVM broker via base class'
        else:
            k = 'no infrastructure base class (unit-level or self-wired)'
        cat[k] += 1; tests[k] += m['test_annot']; loc[k] += m['code_lines']
        roots[chain[-1] if len(chain) > 1 else '(none)'] += 1
    return cat, tests, roots, loc
out = []
for label in ('2024-12-01', '2026-03-01', '2026-11-30'):
    cat, tests, roots, loc = run(label)
    n = sum(cat.values()); t = sum(tests.values())
    out.append('\n**%s** — %d test classes with @Test, %d @Test annotations\n' % (label, n, t))
    out.append('| category | classes | share | @Test | share | code lines |')
    out.append('|---|---:|---:|---:|---:|---:|')
    for k, v in cat.most_common():
        out.append('| %s | %d | %d%% | %d | %d%% | %d |' % (k, v, round(100.0 * v / n), tests[k], round(100.0 * tests[k] / t), loc[k]))
    if label == '2026-11-30':
        out.append('\nTop root base classes: ' + ', '.join('%s %d' % kv for kv in roots.most_common(30)))
open(os.path.join(S, 'findings/hs-testbases.md'), 'w').write('\n'.join(out) + '\n')
print('\n'.join(out))
