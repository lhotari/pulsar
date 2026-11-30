#!/usr/bin/env python3
"""Item 3/4/6: aggregate per-snapshot pattern counts into monthly series (main / test, pulsar-io excluded).
Outputs findings/hs-series-main.tsv, hs-series-test.tsv and findings/hs-series-summary.md"""
import collections
import glob
import json
import os
import subprocess
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import javalib  # noqa: E402

REPO = '<repo>'
S = sys.argv[1]
snaps = {}
for f in sorted(glob.glob(os.path.join(S, 'data/hs/snap-*.json'))):
    j = json.load(open(f))
    snaps[j['label']] = j
labels = [l for l in sorted(snaps) if l >= '2024-12-01']
EXCL = ('pulsar-io/',)
agg = {}
for l in sorted(snaps):
    a = {'main': collections.Counter(), 'test': collections.Counter()}
    for p, m in snaps[l]['files'].items():
        if p.startswith(EXCL):
            continue
        ss = javalib.srcset(p)
        if ss not in a:
            continue
        c = a[ss]
        c['files'] += 1
        for k, v in m.items():
            if k.startswith('_'):
                continue
            c[k] += v
            if k in ('slf4j_logger', 'slog_logger', 'thread_sleep', 'whitebox', 'todo') and v:
                c['files_' + k] += 1
    agg[l] = a
json.dump({l: {s: dict(c) for s, c in a.items()} for l, a in agg.items()}, open(os.path.join(S, 'data/hs/series.json'), 'w'))
metrics = sorted(set(k for l in labels for s in ('main', 'test') for k in agg[l][s]))
for s in ('main', 'test'):
    with open(os.path.join(S, 'findings/hs-series-%s.tsv' % s), 'w') as f:
        f.write('metric\t' + '\t'.join(labels) + '\n')
        for k in metrics:
            f.write(k + '\t' + '\t'.join(str(agg[l][s][k]) for l in labels) + '\n')


def ncommits(a, b):
    out = subprocess.run(['/usr/bin/git', '-C', REPO, 'rev-list', '--count', '--first-parent',
                          snaps[a]['rev'] + '..' + snaps[b]['rev']], capture_output=True, text=True).stdout
    return int(out)


T0, T1, T2, T3 = '2024-12-01', '2026-03-01', '2026-09-01', '2026-11-30'
periods = [(T0, T1, 15.0), (T1, T2, 6.0), (T2, T3, 3.0)]
pc = [ncommits(a, b) for a, b, _ in periods]

SHOW = {
    'test': ['code_lines', 'test_annot', 'thread_sleep', 'awaitility', 'aw_ignore_exc', 'retry_strategically', 'test_timeout',
             'test_invocation_count', 'test_retry_analyzer', 'test_disabled', 'test_flaky_group', 'whitebox', 'fieldutils',
             'set_accessible', 'get_declared', 'spy', 'do_return', 'do_answer', 'mock', 'join', 'get_timeout', 'empty_catch',
             'catch_named_ignore', 'todo', 'todo_no_issue', 'suppress', 'fqcn_inline', 'slf4j_logger', 'slog_logger',
             'ext_mocked_base', 'ext_shared_base', 'sysout'],
    'main': ['code_lines', 'join', 'get_timeout', 'get_noarg', 'thread_sleep', 'sync_kw', 'sync_block', 'volatile_kw',
             'field_updater', 'atomic_boolean', 'async_hop', 'exec_lambda', 'submit_lambda', 'run_async', 'is_done', 'get_now',
             'is_completed_exc', 'schedule', 'schedule_fixed', 'delayed_executor', 'new_cf', 'empty_catch', 'catch_named_ignore',
             'catch_throwable', 'catch_exception', 'todo', 'todo_no_issue', 'workaround_cmt', 'race_cmt', 'avoid_cmt',
             'should_cmt', 'suppress', 'visible_for_testing', 'fqcn_inline', 'slf4j_logger', 'slog_logger', 'is_level_enabled',
             'log_info', 'log_debug', 'recycler', 'sysout', 'cf_throw_wrap', 'get_cause', 'unwrap_helper', 'string_format',
             'pair_type', 'branches', 'cmt_line', 'cmt_block', 'cmt_javadoc'],
}
with open(os.path.join(S, 'findings/hs-series-summary.md'), 'w') as f:
    f.write('Periods: P0 %s..%s (%d commits, 15 mo), P1 %s..%s (%d commits, 6 mo), P2 %s..%s (%d commits, 3 mo). '
            'pulsar-io excluded.\n' % (T0, T1, pc[0], T1, T2, pc[1], T2, T3, pc[2]))
    for s in ('main', 'test'):
        f.write('\n#### %s sources\n\n' % s)
        f.write('| pattern | %s | %s | %s | %s | 24-mo change | per kLOC %s | per kLOC %s | per kLOC %s | net/mo P0 | net/mo P1 | net/mo P2 '
                '| net/100 commits P0 | P1 | P2 |\n' % (T0[:7], T1[:7], T2[:7], T3[:7], T0[:7], T2[:7], T3[:7]))
        f.write('|---|' + '---:|' * 14 + '\n')
        for k in SHOW[s]:
            v = [agg[t][s][k] for t in (T0, T1, T2, T3)]
            kl = [agg[t][s]['code_lines'] / 1000.0 for t in (T0, T1, T2, T3)]
            ch = '%+d%%' % round(100.0 * (v[3] - v[0]) / v[0]) if v[0] else 'n/a'
            net = [(v[i + 1] - v[i]) / periods[i][2] for i in range(3)]
            per = [100.0 * (v[i + 1] - v[i]) / pc[i] for i in range(3)]
            f.write('| %s | %d | %d | %d | %d | %s | %.2f | %.2f | %.2f | %+.1f | %+.1f | %+.1f | %+.1f | %+.1f | %+.1f |\n' % (
                k, v[0], v[1], v[2], v[3], ch, v[0] / kl[0], v[2] / kl[2], v[3] / kl[3], net[0], net[1], net[2], per[0], per[1], per[2]))
print(open(os.path.join(S, 'findings/hs-series-summary.md')).read())
