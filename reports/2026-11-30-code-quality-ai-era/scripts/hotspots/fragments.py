#!/usr/bin/env python3
"""Generate markdown fragments for the report from the data files."""
import csv, json, os, sys
S = sys.argv[1]
F = os.path.join(S, 'findings')
hs = json.load(open(os.path.join(S, 'data/hs/hotspots.json')))
main = sorted([r for r in hs['rows'] if r['set'] == 'main'], key=lambda r: -r['score'])
out = ['| # | class | LOC | commits 12mo | [fix] 12mo | churn 12mo | commits prior 12mo | [fix] prior | churn prior | branch tokens | max nesting | methods | fields | non-final | volatile | bool/AtomicBoolean flags | FieldUpdaters | lock fields | `synchronized` |',
       '|---:|---|' + '---:|' * 17]
for i, r in enumerate(main[:30]):
    out.append('| %d | %s | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %d |' % (
        i + 1, os.path.basename(r['path'])[:-5], r['loc'], r['cur_commits'], r['cur_fix'], r['cur_churn'], r['prev_commits'], r['prev_fix'],
        r['prev_churn'], r['branches'], r['maxdepth'], r['methods'], r['fields'], r['mutable'], r['volatile'],
        r['bool_mutable'] + r['atomic_bool'], r['updaters'], r['locks'], r['synchronized']))
open(os.path.join(F, 'hs-frag-top30.md'), 'w').write('\n'.join(out) + '\n')

ev = json.load(open(os.path.join(S, 'data/hs/evolution.json')))['res']
D = ['2021-11-30', '2022-11-30', '2023-11-30', '2024-11-30', '2025-11-30', '2026-11-30']
out = ['| class | LOC 2021 | 2022 | 2023 | 2024 | 2025 | 2026 | LOC added 2021-25 (4 y) | LOC added 2025-26 (1 y) | fields 2021 / 2025 / 2026 | non-final fields 2021 / 2025 / 2026 | mutable booleans 2021 / 2025 / 2026 | `synchronized` 2021 / 2025 / 2026 | any year-over-year LOC decrease? |',
       '|---|' + '---:|' * 8 + '---|---|---|---|---|']
tot = [0, 0]
for cls, v in ev.items():
    loc = [v[d]['loc'] if v[d] else None for d in D]
    first = next(i for i, x in enumerate(loc) if x is not None)
    def tri(k):
        return ' / '.join(str(v[d][k]) if v[d] else '-' for d in (D[first] if first else D[0], D[4], D[5]))
    dec = [D[i + 1][:4] for i in range(first, 5) if loc[i + 1] < loc[i]]
    a, b = loc[4] - loc[first], loc[5] - loc[4]
    if first == 0:
        tot[0] += a; tot[1] += b
    out.append('| %s | %s | %+d | %+d | %s | %s | %s | %s | %s |' % (cls, ' | '.join('-' if x is None else str(x) for x in loc), a, b, tri('fields'),
               tri('mutable'), tri('bool_mutable'), tri('synchronized'), ', '.join(dec) if dec else 'no'))
out.append('')
out.append('Sum over the 18 classes that existed in 2021: +%d LOC in the four years 2021-11 -> 2025-11, +%d LOC in the single year 2025-11 -> 2026-11.' % tuple(tot))
open(os.path.join(F, 'hs-frag-evolution.md'), 'w').write('\n'.join(out) + '\n')

ser = json.load(open(os.path.join(S, 'data/hs/series.json')))
T = ['2024-12-01', '2026-03-01', '2026-09-01', '2026-11-30']
PC = [869, 696, 1098]
def table(ss, keys):
    o = ['| pattern | 2024-12 | 2026-03 | 2026-09 | 2026-11-30 | 24-mo change | per kLOC 2024-12 | per kLOC 2026-03 | per kLOC 2026-11 | density trend | net per 100 commits P0 | P1 | P2 |',
         '|---|' + '---:|' * 8 + '---|---:|---:|---:|']
    for k, label in keys:
        v = [ser[t][ss].get(k, 0) for t in T]
        kl = [ser[t][ss]['code_lines'] / 1000.0 for t in T]
        d0, d1, d3 = v[0] / kl[0], v[1] / kl[1], v[3] / kl[3]
        if d0 == 0:
            trend = 'new'
        else:
            ch = (d3 - d0) / d0
            trend = 'GROWING' if ch > 0.15 else ('shrinking' if ch < -0.15 else 'flat')
            trend += ' (%+d%%)' % round(100 * ch)
        per = [100.0 * (v[i + 1] - v[i]) / PC[i] for i in range(3)]
        o.append('| %s | %d | %d | %d | %d | %s | %.2f | %.2f | %.2f | %s | %+.1f | %+.1f | %+.1f |' % (
            label, v[0], v[1], v[2], v[3], ('%+d%%' % round(100.0 * (v[3] - v[0]) / v[0])) if v[0] else 'n/a', d0, d1, d3, trend, per[0], per[1], per[2]))
    return '\n'.join(o) + '\n'
MAIN = [('code_lines', 'code lines (non-blank, non-comment)'), ('branches', 'branch tokens (complexity proxy)'), ('sync_block', '`synchronized (` blocks'), ('sync_kw', '`synchronized` keyword (blocks + methods)'),
        ('volatile_kw', '`volatile`'), ('atomic_boolean', '`new AtomicBoolean(`'), ('field_updater', '`Atomic*FieldUpdater.newUpdater`'),
        ('is_done', '`.isDone()`'), ('is_completed_exc', '`.isCompletedExceptionally()`'), ('get_now', '`.getNow(`'),
        ('join', '`.join()`'), ('get_timeout', '`.get(n, TimeUnit)`'), ('thread_sleep', '`Thread.sleep(`'),
        ('async_hop', '`*Async(` stage (thread hop)'), ('exec_lambda', '`.execute(() ->` / `.execute(x::y)`'), ('schedule', '`.schedule(` (one-shot timer)'),
        ('delayed_executor', '`delayedExecutor(`'), ('new_cf', '`new CompletableFuture<`'),
        ('catch_throwable', '`catch (Throwable`'), ('catch_exception', '`catch (Exception`'), ('empty_catch', 'empty catch block'), ('catch_named_ignore', 'catch variable named ignore*/expected*'),
        ('todo', 'TODO/FIXME/HACK/XXX comments'), ('todo_no_issue', '... of which TODO/FIXME without an issue link'), ('workaround_cmt', 'comments saying "workaround"'),
        ('suppress', '`@SuppressWarnings`'), ('fqcn_inline', 'inline fully-qualified class names'), ('slf4j_logger', 'SLF4J logger declarations'), ('slog_logger', 'slog `@CustomLog` / `Logger.get(`'),
        ('is_level_enabled', '`isDebugEnabled()/isTraceEnabled()` guards'), ('log_info', '`log.info(`'), ('recycler', '`new Recycler<`'),
        ('get_cause', '`.getCause()`'), ('unwrap_helper', '`unwrapCompletionException(`'), ('cf_throw_wrap', '`completeExceptionally(new RuntimeException(`'), ('string_format', '`String.format(`'), ('pair_type', '`Pair<`'),
        ('visible_for_testing', '`@VisibleForTesting`')]
TEST = [('code_lines', 'code lines'), ('test_annot', '`@Test`'), ('thread_sleep', '`Thread.sleep(`'), ('retry_strategically', '`retryStrategically(`'),
        ('awaitility', 'Awaitility calls'), ('aw_ignore_exc', 'Awaitility `.ignoreExceptions()`'), ('test_timeout', '`@Test(timeOut = ...)`'),
        ('test_invocation_count', '`@Test(invocationCount...)`'), ('test_retry_analyzer', '`@Test(retryAnalyzer...)`'), ('test_disabled', '`@Test(enabled = false)`'),
        ('test_flaky_group', 'groups = "flaky"/"quarantine"'), ('whitebox', '`Whitebox(Impl).`'), ('fieldutils', '`FieldUtils.read/writeField`'),
        ('set_accessible', '`setAccessible(true)`'), ('spy', 'Mockito `spy(`/`spyWith...(`'), ('do_return', '`doReturn(`'), ('do_answer', '`doAnswer(`'), ('mock', '`mock(`'),
        ('join', '`.join()`'), ('get_timeout', '`.get(n, TimeUnit)`'), ('empty_catch', 'empty catch block'), ('catch_named_ignore', 'catch variable named ignore*/expected*'),
        ('todo', 'TODO/FIXME/HACK/XXX'), ('suppress', '`@SuppressWarnings`'), ('fqcn_inline', 'inline fully-qualified class names'), ('slf4j_logger', 'SLF4J logger declarations'),
        ('ext_mocked_base', 'direct `extends MockedPulsarServiceBaseTest/BrokerTestBase/ProducerConsumerBase/...`'), ('ext_shared_base', 'direct `extends SharedPulsarBaseTest`'), ('sysout', '`System.out/err.print`')]
open(os.path.join(F, 'hs-frag-series-main.md'), 'w').write(table('main', MAIN))
open(os.path.join(F, 'hs-frag-series-test.md'), 'w').write(table('test', TEST))

def monthly(ss, keys):
    rows = {r[0]: r[1:] for r in csv.reader(open(os.path.join(F, 'hs-series-%s.tsv' % ss)), delimiter='\t')}
    labs = rows['metric']
    idx = [i for i, l in enumerate(labs) if l >= '2025-12-01']
    o = ['| pattern | ' + ' | '.join(labs[i][2:7] if labs[i] != '2026-11-30' else '11-30' for i in idx) + ' |', '|---|' + '---:|' * len(idx)]
    for k, label in keys:
        o.append('| %s | %s |' % (label, ' | '.join(rows[k][i] for i in idx)))
    return '\n'.join(o) + '\n'
open(os.path.join(F, 'hs-frag-monthly-main.md'), 'w').write(monthly('main', [('code_lines', 'code lines'), ('sync_block', '`synchronized (`'), ('volatile_kw', '`volatile`'), ('atomic_boolean', '`new AtomicBoolean(`'), ('is_done', '`.isDone()`'), ('catch_throwable', '`catch (Throwable`'), ('async_hop', '`*Async(` hop'), ('exec_lambda', '`.execute(() ->`'), ('schedule', '`.schedule(`'), ('fqcn_inline', 'inline FQCN'), ('slf4j_logger', 'SLF4J loggers'), ('todo', 'TODO/FIXME'), ('cmt_line', '`//` comment lines')]))
open(os.path.join(F, 'hs-frag-monthly-test.md'), 'w').write(monthly('test', [('code_lines', 'code lines'), ('test_annot', '`@Test`'), ('get_timeout', '`.get(n, TimeUnit)`'), ('test_timeout', '`@Test(timeOut`'), ('do_answer', '`doAnswer(`'), ('mock', '`mock(`'), ('spy', '`spy(`'), ('thread_sleep', '`Thread.sleep(`'), ('retry_strategically', '`retryStrategically(`'), ('whitebox', 'Whitebox'), ('set_accessible', '`setAccessible(true)`'), ('test_disabled', '`enabled = false`'), ('ext_mocked_base', 'extends Mocked*/Broker* base'), ('ext_shared_base', 'extends SharedPulsarBaseTest')]))
# comment density
o = ['| snapshot | main code lines | `//` comment lines | per kLOC | Javadoc lines | per kLOC | block comment lines | "why it is OK" phrases (should not happen / is safe / best effort / defensive...) | "race" in comments | test code lines | test `//` lines per kLOC |', '|---|' + '---:|' * 10]
for t in ['2024-12-01', '2025-06-01', '2025-12-01', '2026-03-01', '2026-06-01', '2026-09-01', '2026-11-30']:
    m, te = ser[t]['main'], ser[t]['test']
    o.append('| %s | %d | %d | %.1f | %d | %.1f | %d | %d | %d | %d | %.1f |' % (t, m['code_lines'], m['cmt_line'], 1000.0 * m['cmt_line'] / m['code_lines'], m['cmt_javadoc'],
             1000.0 * m['cmt_javadoc'] / m['code_lines'], m['cmt_block'], m.get('should_cmt', 0), m.get('race_cmt', 0), te['code_lines'], 1000.0 * te['cmt_line'] / te['code_lines']))
open(os.path.join(F, 'hs-frag-comments.md'), 'w').write('\n'.join(o) + '\n')
# size series
o = ['| snapshot | main files | main code lines | test files | test code lines | test:main | `@Test` |', '|---|' + '---:|' * 6]
for t in ['2021-11-30', '2022-11-30', '2023-11-30', '2024-12-01', '2025-06-01', '2025-12-01', '2026-03-01', '2026-06-01', '2026-09-01', '2026-10-01', '2026-11-01', '2026-11-30']:
    m, te = ser[t]['main'], ser[t]['test']
    o.append('| %s | %d | %d | %d | %d | %.2f | %d |' % (t, m['files'], m['code_lines'], te['files'], te['code_lines'], te['code_lines'] / m['code_lines'], te.get('test_annot', 0)))
open(os.path.join(F, 'hs-frag-size.md'), 'w').write('\n'.join(o) + '\n')
for f in ('hs-frag-evolution.md', 'hs-frag-comments.md', 'hs-frag-size.md'):
    print(open(os.path.join(F, f)).read())
