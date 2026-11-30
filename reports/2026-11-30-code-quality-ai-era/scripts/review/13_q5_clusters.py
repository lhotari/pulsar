#!/usr/bin/env python3
"""Q5: keyword clusters over reviewer comments (humans other than the PR author; comment dated in window).
Output findings/review-tables/q5.md and data/review/digests/q5-samples.txt (random snippets per cluster for precision checks)."""
import json, sys, os, re, collections, random
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
S = sys.argv[1]
rows = {r["number"]: r for r in json.load(open(f"{S}/data/review/prs.json"))}
prs = load_details(S); committers = load_committers(S)
I = re.I
C = collections.OrderedDict([
 ("missing / insufficient test", r"(please |could you |can you |should |need to |needs? |would be (good|nice|useful) to |worth |consider )?(add|adding|write|include|have) (a |an |some |more |the |any )?(new |unit |regression |integration |deterministic |focused |small )*(test|tests|test case|test coverage|coverage)\b|(no|without|missing|lacks?|lacking) (a |any )?(unit |regression )?tests?\b|not covered by (a |any )?test|test coverage|is there a test|(case|path|branch) (is|are|isn't|is not) (not )?(covered|tested)|untested"),
 ("test does not pin the fix (passes without it / never reaches the path)", r"pass(es|ed)? (even |also |too )?(without|before|on master|with the (fix|change) reverted|on the unpatched|unchanged)|(does(n't| not)|would(n't| not)|never|cannot|can't) (really |actually )?(fail|reach|exercise|trigger|reproduce|pin|cover)[^.]{0,40}(without|fix|path|branch|race|bug|change|code)|fails? on (the )?(unpatched|master|old code)|(does(n't| not)|do not|don't) pin|not (pinned|exercised|reached)|tautolog|vacuous"),
 ("Thread.sleep / timing in tests -> Awaitility, latches", r"Thread\.sleep|\bsleep\(|fixed (sleep|delay)|Awaitility|untilAsserted|timing[- ](dependent|sensitive|based)|flaky (on|under|in) (slow|CI)|race(s|d)? (with|against) the (executor|test)|arbitrary (sleep|timeout|delay)"),
 ("assertion style (AssertJ over TestNG asserts, assertion messages)", r"AssertJ|assertThat\b|TestNG assert|assert(Equals|True|False)\(.*(swap|order|expected, actual)|expected and actual|assertion (message|description)|\.as\(|describedAs"),
 ("reflection into private state in tests (-> @VisibleForTesting)", r"reflection|Whitebox|setAccessible|getDeclaredField|getDeclaredMethod|@?VisibleForTesting|FieldUtils|package[- ]private accessor"),
 ("ByteBuf / ref-counted buffer release & leaks", r"\brelease\(\)|not released|never released|leak(s|ed|ing)? (the |a )?(buffer|ByteBuf|payload|entry|entries)|(buffer|ByteBuf|payload|entry) (is |are )?(leak|not released|never released)|refCnt|ReferenceCount|double[- ]release|use[- ]after[- ](free|release)|\bretain(ed|s|\(\))|IllegalReferenceCount"),
 ("resource lifecycle: close/shutdown executors, clients, readers; thread leaks", r"(never|not|isn't|is not|aren't) (closed|shut ?down|cancelled|canceled|stopped|removed|unregistered)|@Cleanup|try-with-resources|shut ?down the (executor|scheduler|pool)|(thread|executor|listener|timer|task|handle|connection|client|reader|producer|consumer) leak|leaks? (a |the )?(thread|executor|listener|timer|task|handle|client|reader|future)|stays? (alive|registered|scheduled) (after|forever)|left (open|registered|running|behind)"),
 ("blocking on event-loop / async threads (join/get/sleep, sync IO)", r"block(s|ed|ing)? (the |on |a |an |in )?[^.]{0,40}(thread|event[- ]loop|io thread|executor|callback|dispatcher)|\.join\(\)|\.get\(\) (call|blocks|on)|blocking (call|wait|operation|io|read|get)|synchronous(ly)? (call|wait|read|invoke)[^.]{0,30}(thread|callback|loop)|deadlock"),
 ("synchronous throw from a CompletableFuture-returning method / failed future", r"throw(s|n|ing)? (an? exception )?(synchronously|directly|before returning)|synchronous(ly)? (throw|fail|exception)|failedFuture|return(s|ing)? a failed future|escape(s|d)? the (returned )?future|never complete(s|d)?|future (is|stays|remains|would be) (never|not) completed|leaves? the (returned |caller's )?future (pending|incomplete|uncompleted|hanging)|hangs? forever|completeExceptionally"),
 ("exception wrapping/unwrapping (CompletionException, getCause, FutureUtil.unwrap)", r"unwrapCompletionException|wrapToCompletionException|CompletionException|ExecutionException|getCause\(\)|unwrap(ped|ping)? (the )?(exception|cause|error)|wrapp?(ed|ing)? (in|with|into|by) (a |an )?\w*Exception|double[- ]wrap|instanceof .*Exception"),
 ("future composition (thenCompose vs thenApply, nested futures, FutureUtil helpers, executor hop)", r"thenCompose|thenApply|nested future|CompletableFuture<CompletableFuture|FutureUtil\.|whenComplete(Async)?|thenAccept|\bhandle\(|runs? (inline|on the (caller|completing|calling) thread)|which thread (runs|completes)|\*Async variant|executor hop"),
 ("race / thread-safety / atomicity / ordering", r"\brace\b|race condition|thread[- ]safe|not atomic|atomically|check[- ]then[- ]act|TOCTOU|concurrent(ly)? (modif|access|call|updat|writ)|ConcurrentModification|\bvolatile\b|synchroni[sz]ed|interleav|out of order|ordering (guarantee|is not|isn't)|memory visibility|happens-before|lost update|stale (read|value|state)"),
 ("locking (holding locks during callbacks/IO, lock ordering)", r"(hold|holds|holding|held|under|inside|while holding|outside) (the |a |this )?[\w.`]*\s?(lock|monitor|mutex|synchronized block)|lock (order|ordering|inversion|contention)|re-?entran|bin lock|callback[^.]{0,30}(lock|synchronized)"),
 ("logging (level, slog / structured attributes, noisy logs, stack traces)", r"log(ging)? level|\bslog\b|@CustomLog|\.attr\(|structured (log|attribute)|isDebugEnabled|log\.(info|warn|error|debug)\b|(noisy|flood|spam)[^.]{0,20}log|log (noise|spam|flood)|stack ?trace|should be (debug|trace|warn|info)|at (INFO|DEBUG|WARN|ERROR|TRACE) level|slf4j"),
 ("backward compatibility / public API / plugin SPI / wire & metadata formats", r"backwards?[- ]compat|compatib(le|ility)|public (API|interface|method)|breaking change|breaks? (third[- ]party|existing|plugin|custom|older|clients?|implementations?)|binary (compat|break)|InterfaceStability|default (method|implementation)[^.]{0,40}(interface|compat|existing)|SPI\b|plugin interface|older (client|broker)s?|wire (format|protocol)|protocol version|mixed[- ]version|rolling upgrade"),
 ("needs a PIP / dev@ discussion first", r"(need|needs|require|requires|required|should|must|has to|have to|warrants?|worth|goes? through|go through|without|create|start|open|bring|raise|discuss(ed)?)[^.\n]{0,50}(\\bPIP\\b(?!-\\d)|dev@|mailing list|\\[DISCUSS\\])|(\\bPIP\\b(?!-\\d)|dev@pulsar|mailing list)[^.\n]{0,40}(needed|required|first|before|discussion|process|vote)"),
 ("configuration (defaults, broker.conf, naming, docs for new options)", r"broker\.conf|standalone\.conf|default (value|setting|config)|@FieldContext|ServiceConfiguration|config(uration)? (option|key|setting|name|flag|property)|opt[- ]in|feature flag|disabled by default|enabled by default|dynamic config"),
 ("checkstyle / imports / license header / formatting / FQCN", r"checkstyle|import ?order|unused import|license header|spotless|\brat\b|line (length|is too long|exceeds)|120 char|fully[- ]qualified|FQCN|wildcard import|static import|blank line|indent(ation)?|whitespace|quickCheck|sanityCheck|trailing (space|whitespace)"),
 ("PR hygiene (description/template/title, Fixes #, scope, unrelated changes, split PR)", r"PR (description|title|template)|pull request template|description (says|still|should|needs|doesn't|does not|mentions|lists)|Motivation|Modifications|Fixes #|Closes #|semantic title|unrelated (change|refactor|file|format|diff)|out of scope|separate PR|split (this|the|it)|follow[- ]up PR|drive-by|keep (this|the) PR"),
 ("asked to validate before pushing (Personal CI, run tests/quickCheck locally)", r"Personal CI|personal-ci|(run|ran|running|execute) (the |these |those |that |all |it |this )?(tests?|class|checks?|build|suite)[^.\n]{0,30}(locally|in your fork|yourself|before push)|before pushing|quickCheck|sanityCheck|waste[^.\n]{0,20}(CI|quota)"),
 ("branch workflow (merge master, resolve conflicts, don't rebase/force-push, rerun flaky CI)", r"merge (the )?(latest |current )?(upstream/|origin/|apache/)?master|resolve (the )?conflicts?|merge conflict|\\brebase\\b|force[- ]push|pulsarbot|re-?run (the )?(failed|failure|CI|checks?|tests?)|flaky test|unrelated (CI |test )?failure"),
 ("naming / readability / javadoc / stale comments / typos", r"\brename\b|renam(e|ed|ing) (it|this|the|to)|naming|method name|variable name|misleading (name|comment)|typo|javadoc|comment (is|says|still|above|here)[^.]{0,30}(stale|wrong|outdated|inaccurate|out of date|no longer)|readab|\bnit\b|\[NIT\]|magic number|extract (a |this |the )?(method|constant|helper)"),
 ("performance: hot path, allocation, benchmarks (JMH), Recycler", r"hot path|allocat(e|es|ion|ions|ing)|String\.format|benchmark|\bJMH\b|Recycler|\bGC\b|garbage|per[- ]message|per[- ]entry|O\(n|quadratic|linear scan|boxing|autobox|throughput|latency|CPU"),
 ("metrics / OpenTelemetry (names, labels, cardinality, registration)", r"\bmetric(s)?\b|OpenTelemetry|\bOTel\b|Prometheus|cardinality|\blabel(s)?\b[^.]{0,30}(series|metric)|counter|gauge|histogram"),
 ("null handling / NPE / Optional", r"\bNPE\b|NullPointerException|null check|can be null|could be null|may be null|might be null|is null (here|when|if)|returns? null|@Nullable|requireNonNull|Optional\."),
 ("error handling: swallowed/ignored exceptions, wrong exception type, missing failure path", r"swallow(s|ed|ing)?|(exception|error|failure) (is|gets|would be|are) (ignored|lost|dropped|silently|discarded|not (propagated|handled|logged))|silently (ignore|drop|fail|discard|skip)|catch (Throwable|Exception)\b|failure path|error path|not (propagat|handl)ed|wrong exception|exception type"),
 ("test infrastructure choice (heavy mocking/spies; MockedPulsarServiceBaseTest/SharedPulsar; unique topics)", r"\bmock(s|ed|ing|ito)?\b|\bspy\b|\bspied\b|MockedPulsarServiceBaseTest|SharedPulsar|pulsarTestContext|newTopicName|getNamespace\(\)|unique (topic|namespace|name)|hard[- ]?coded (topic|namespace|name|port)|shared (cluster|broker) (state|test)|test isolation|TestLogAppender|invocationCount"),
 ("dependencies / LICENSE & NOTICE / shading", r"\bLICENSE\b|\bNOTICE\b|checkBinaryLicense|dependenc(y|ies)|\bshad(e|ed|ing)\b|version catalog|libs\.versions|transitive|\bCVE-"),
 ("unnecessary / redundant / dead code; simpler alternative exists", r"unnecessary|not needed|isn't needed|no longer needed|redundant|unused (field|method|variable|parameter|code|class)|dead code|can be (removed|dropped|simplified|inlined)|simplif(y|ied|ication)|overkill|already (handles|handled|does|done|covered|exists|available)|duplicat(e|es|ed|ion) (code|logic|of)|reuse (the )?existing|existing (helper|utility|method) "),
 ("AI use / human verification (AGENTS.md, generative-tooling policy, 'did you run this')", r"AGENTS\.md|generative[- ]tooling|human (is |must be )?in the loop|AI[- ](generated|agent|policy|slop|tool|coding)|coding agent|are you a (bot|human)|\bLLM\b|(did|have) you (actually |really )?(run|ran|tested|verified|reproduc)|validate (the|your) (change|PR)|ai-coding-agents"),
 ("duplicate / overlapping work (existing PR or already fixed)", r"duplicate(s)? (of )?#|similar PR|overlap(s|ping)? with #|already (been )?(fixed|addressed|handled|merged|covered|implemented) (in|by|with|on) (#|master)|same (fix|change|issue) (as|in) #|supersed|in favou?r of #|assigned|willing to submit"),
])
RX = {k: re.compile(v, I) for k, v in C.items()}
random.seed(7)
cnt = {k: collections.Counter() for k in C}; prsets = {k: {"nc": collections.Counter(), "c": collections.Counter()} for k in C}; samples = {k: [] for k in C}
tot = collections.Counter(); totprs = {"nc": set(), "c": set()}
for n, p in prs.items():
    r = rows[n]; a = r["author"]
    if r["cls"] == "bot": continue
    side = "c" if r["cls"] == "committer" else "nc"
    items = [(c["createdAt"], login(c["author"]), c["body"], is_bot(c["author"])) for t in p["reviewThreads"]["nodes"] for c in t["comments"]["nodes"]]
    items += [(c["createdAt"], login(c["author"]), c["body"], is_bot(c["author"])) for c in p["comments"]["nodes"]]
    items += [(rv["submittedAt"], login(rv["author"]), rv["body"], is_bot(rv["author"])) for rv in p["reviews"]["nodes"] if rv["submittedAt"]]
    for d, l, b, bot in items:
        if bot or l == a or not substantive(b) or not ("2025-11-30" <= d < "2026-12-01"): continue
        tot[side] += 1; totprs[side].add(n)
        for k, rx in RX.items():
            m = rx.search(b)
            if m:
                cnt[k][side] += 1; prsets[k][side][n] += 1
                if random.random() < 0.02 and len(samples[k]) < 6:
                    samples[k].append(f"#{n}: …{' '.join(b[max(0,m.start()-110):m.end()+110].split())}…")
out = open(f"{S}/findings/review-tables/q5.md","w")
def P(*a): print(*a, file=out)
P(f"Corpus: {tot['nc']+tot['c']} substantive reviewer comments (humans other than the PR author, 2025-11-30..2026-11-30) on {len(totprs['nc'])+len(totprs['c'])} PRs; {tot['nc']} on {len(totprs['nc'])} non-committer PRs, {tot['c']} on {len(totprs['c'])} committer PRs. A comment can fall in several clusters.\n")
P("| # | cluster | comments | share of comments | PRs | PRs (non-committer author) | share of reviewed non-committer PRs | PRs (committer author) | share of reviewed committer PRs | example PRs (most matching comments; non-committer / committer) |"); P("|"+"---|"*10)
order = sorted(C, key=lambda k: -(len(prsets[k]["nc"])+len(prsets[k]["c"])))
for i, k in enumerate(order, 1):
    nc, c = prsets[k]["nc"], prsets[k]["c"]
    ex = ", ".join(f"#{n}" for n,_ in nc.most_common(3)) + " / " + ", ".join(f"#{n}" for n,_ in c.most_common(2))
    P(f"| {i} | {k} | {cnt[k]['nc']+cnt[k]['c']} | {100*(cnt[k]['nc']+cnt[k]['c'])/(tot['nc']+tot['c']):.1f}% | {len(nc)+len(c)} | {len(nc)} | {100*len(nc)/len(totprs['nc']):.0f}% | {len(c)} | {100*len(c)/len(totprs['c']):.0f}% | {ex} |")
out.close()
with open(f"{S}/data/review/digests/q5-samples.txt","w") as f:
    for k in order:
        f.write(f"\n## {k}\n"); [f.write(s[:330]+"\n") for s in samples[k][:4]]
print(open(f"{S}/findings/review-tables/q5.md").read())
