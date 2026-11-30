#!/usr/bin/env python3
"""Scan *.java of git revisions (via `git archive | tar`) and write per-file pattern counts.

usage: scan.py OUTDIR label=rev [label=rev ...]
Output: OUTDIR/snap-<label>.json  {path: {metric: count}}
"""
import io
import json
import multiprocessing
import os
import re
import subprocess
import sys
import tarfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402

REPO = '<repo>'

# patterns evaluated on comment-stripped text with strings kept (nc)
NC = {
    'thread_sleep': r'Thread\.sleep\(',
    'awaitility': r'\bAwaitility\s*\.|\bawait\(\)',
    'aw_ignore_exc': r'\.ignoreExceptions?\w*\(',
    'test_annot': r'@Test\b',
    'test_timeout': r'@Test\s*\([^)]*\btimeOut\b',
    'test_invocation_count': r'@Test\s*\([^)]*\binvocationCount\b',
    'test_retry_analyzer': r'@Test\s*\([^)]*\bretryAnalyzer\b',
    'test_disabled': r'@Test\s*\([^)]*\benabled\s*=\s*false',
    'test_flaky_group': r'groups\s*=\s*\{?[^)}]*"(?:flaky|quarantine)"',
    'whitebox': r'\bWhitebox(?:Impl)?\s*\.',
    'fieldutils': r'FieldUtils\s*\.\s*(?:read|write)\w*Field\(',
    'set_accessible': r'setAccessible\(\s*true\s*\)',
    'get_declared': r'getDeclared(?:Field|Method)\(',
    'spy': r'\bspy\(|\bspyWith\w+\(|\.spy\w*\(',
    'do_return': r'\bdoReturn\(',
    'do_answer': r'\bdoAnswer\(',
    'mock': r'\bmock\(',
    'retry_strategically': r'retryStrategically\(',
    'join': r'\.join\(\s*\)',
    'get_timeout': r'\.get\(\s*[^()\n;]{1,60},\s*(?:TimeUnit\s*\.\s*\w+|SECONDS|MILLISECONDS|MINUTES)\s*\)',
    'get_noarg': r'\.get\(\s*\)',
    'sync_block': r'\bsynchronized\s*\(',
    'sync_kw': r'\bsynchronized\b',
    'async_hop': r'\.(?:thenAccept|thenApply|thenCompose|whenComplete|thenRun|handle|thenCombine|exceptionally'
                 r'|thenAcceptBoth|runAfterBoth|applyToEither|acceptEither|exceptionallyCompose)Async\(',
    'exec_lambda': r'\.execute\(\s*(?:\(\s*\)\s*->|\w+::|this::)',
    'submit_lambda': r'\.submit\(\s*(?:\(\s*\)\s*->|\w+::|this::)',
    'run_async': r'\b(?:runAsync|supplyAsync)\(',
    'is_done': r'\.isDone\(\s*\)',
    'get_now': r'\.getNow\(',
    'is_completed_exc': r'\.isCompletedExceptionally\(\s*\)',
    'schedule': r'\.schedule\(',
    'schedule_fixed': r'\.schedule(?:AtFixedRate|WithFixedDelay)\w*\(',
    'delayed_executor': r'delayedExecutor\(',
    'new_cf': r'new\s+CompletableFuture\s*<',
    'suppress': r'@SuppressWarnings',
    'visible_for_testing': r'@VisibleForTesting',
    'slf4j_logger': r'LoggerFactory\s*\.\s*getLogger\(|@Slf4j\b',
    'slog_logger': r'@CustomLog\b|\bLogger\s*\.\s*get\(',
    'is_level_enabled': r'\.is(?:Debug|Trace)Enabled\(\s*\)',
    'log_info': r'\b(?:log|LOG|logger|LOGGER)\s*\.\s*info\(',
    'log_debug': r'\b(?:log|LOG|logger|LOGGER)\s*\.\s*(?:debug|trace)\(',
    'recycler': r'new\s+Recycler\s*<',
    'sysout': r'System\s*\.\s*(?:out|err)\s*\.\s*print',
    'volatile_kw': r'\bvolatile\b',
    'field_updater': r'Atomic\w+FieldUpdater\s*\.\s*newUpdater\(',
    'atomic_boolean': r'new\s+AtomicBoolean\(',
    'cf_throw_wrap': r'completeExceptionally\(\s*new\s+RuntimeException\(',
    'string_format': r'String\s*\.\s*format\(',
    'pair_type': r'\bPair\s*<',
    'instanceof_completion': r'instanceof\s+(?:CompletionException|ExecutionException)',
    'get_cause': r'\.getCause\(\s*\)',
    'unwrap_helper': r'unwrapCompletionException\(',
    'ext_mocked_base': r'extends\s+(?:MockedPulsarServiceBaseTest|MockedPulsarStandalone|BrokerTestBase|ProducerConsumerBase|TransactionTestBase|OneWayReplicatorTestBase|ReplicatorTestBase|MultiBrokerBaseTest|ExtensibleLoadManagerImplBaseTest|TcpProxy\w*|MockedBookKeeperTestCase|BookKeeperClusterTestCase)\b',
    'ext_shared_base': r'extends\s+(?:SharedPulsarBaseTest|V5ClientBaseTest)\b',
    'empty_catch': r'catch\s*\((?:[^()]|\([^()]*\))*\)\s*\{\s*\}',
    'catch_named_ignore': r'catch\s*\([^()]*\b(?:ignored?\w*|expected\w*|ign|swallow\w*)\s*\)',
    'catch_throwable': r'catch\s*\(\s*(?:final\s+)?Throwable\b',
    'catch_exception': r'catch\s*\(\s*(?:final\s+)?Exception\b',
}
# patterns on comment+string stripped text (ncs)
NCS = {
    'fqcn_inline': r'(?<![\w.@])(?:java|javax|org|com|io|net)\.(?:[a-z_][a-z0-9_]*\.)+[A-Z]\w*',
}
# patterns on comment text (license excluded)
CM = {
    'todo': r'\b(?:TODO|FIXME|HACK|XXX)\b',
    'workaround_cmt': r'(?i)\bwork[- ]?arounds?\b',
    'ignore_cmt': r'(?i)//\s*(?:ignore|ignored|do nothing|nothing to do|no-?op|expected|swallow)\b',
    'race_cmt': r'(?i)\brace\b|\brace condition|\bracy\b',
    'avoid_cmt': r'(?i)\bto avoid\b|\bto prevent\b|\bin case\b|\bjust in case\b',
    'should_cmt': r'(?i)\bshould (?:not|never) happen\b|\bshould be (?:fine|safe|ok)\b|\bis (?:fine|safe|ok|acceptable|harmless|benign)\b|\bbest[- ]effort\b|\bdefensive',
    'issue_ref_cmt': r'(?:issues|pull)/\d+|#\d{4,5}\b|PIP-\d+',
}
NC_C = {k: re.compile(v) for k, v in NC.items()}
NCS_C = {k: re.compile(v) for k, v in NCS.items()}
CM_C = {k: re.compile(v) for k, v in CM.items()}
TODO_LINE = re.compile(r'[^\n]*\b(?:TODO|FIXME)\b[^\n]*')
ISSUE = re.compile(r'issues/\d+|pull/\d+|#\d{3,5}\b')
IMPORT_LINE = re.compile(r'^\s*(?:import|package)\b[^\n]*$', re.M)
CLASS_DECL = re.compile(r'\bclass\s+(\w+)(?:\s*<[^{]*?>)?\s+extends\s+([\w.]+)')


def scan_text(text):
    nc, ncs, comments = javalib.strip(text)
    d = {}
    d['loc'] = text.count('\n')
    d['code_lines'] = sum(1 for ln in nc.split('\n') if ln.strip())
    cl = {'line': 0, 'block': 0, 'javadoc': 0, 'license': 0}
    ctext = []
    for kind, s, pos in comments:
        cl[kind] += s.count('\n') + 1
        if kind != 'license':
            ctext.append(s)
    d['cmt_line'] = cl['line']
    d['cmt_block'] = cl['block']
    d['cmt_javadoc'] = cl['javadoc']
    d['cmt_license'] = cl['license']
    for k, rx in NC_C.items():
        n = len(rx.findall(nc))
        if n:
            d[k] = n
    ncs_noimp = IMPORT_LINE.sub('', ncs)
    for k, rx in NCS_C.items():
        n = len(rx.findall(ncs_noimp))
        if n:
            d[k] = n
    call = '\n'.join(ctext)
    for k, rx in CM_C.items():
        n = len(rx.findall(call))
        if n:
            d[k] = n
    n = sum(1 for m in TODO_LINE.finditer(call) if not ISSUE.search(m.group(0)))
    if n:
        d['todo_no_issue'] = n
    d['branches'] = len(javalib.BRANCH.findall(ncs))
    m = CLASS_DECL.search(nc)
    if m:
        d['_extends'] = [m.group(1), m.group(2)]
    return d


def scan_rev(args):
    outdir, label, rev = args
    out = os.path.join(outdir, 'snap-%s.json' % label)
    if os.path.exists(out):
        return label, 'cached'
    p = subprocess.Popen(['/usr/bin/git', '-C', REPO, 'archive', rev, '--', '*.java'], stdout=subprocess.PIPE)
    res = {}
    tf = tarfile.open(fileobj=p.stdout, mode='r|')
    for ti in tf:
        if not ti.isfile() or not ti.name.endswith('.java'):
            continue
        data = tf.extractfile(ti).read().decode('utf-8', 'replace')
        res[ti.name] = scan_text(data)
    p.wait()
    with open(out + '.tmp', 'w') as f:
        json.dump({'rev': rev, 'label': label, 'files': res}, f)
    os.rename(out + '.tmp', out)
    return label, len(res)


if __name__ == '__main__':
    outdir = sys.argv[1]
    os.makedirs(outdir, exist_ok=True)
    jobs = [(outdir,) + tuple(a.split('=', 1)) for a in sys.argv[2:]]
    with multiprocessing.Pool(min(10, len(jobs))) as pool:
        for r in pool.imap_unordered(scan_rev, jobs):
            print(r, flush=True)
