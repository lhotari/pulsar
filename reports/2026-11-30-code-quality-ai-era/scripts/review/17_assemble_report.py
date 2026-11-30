#!/usr/bin/env python3
"""Assemble findings/02-review-process.md from the narrative template (report_template.txt, next to this script)
and the generated tables in findings/review-tables/. Placeholders: @@T:<file>:<heading prefix>@@ and @@Q5@@."""
import sys, os, re
S = sys.argv[1]; T = f"{S}/findings/review-tables"
def section(fn, prefix):
    lines = open(f"{T}/{fn}").read().splitlines(); out = []; on = False
    for l in lines:
        if l.startswith("### "):
            if on: break
            on = l[4:].startswith(prefix); continue
        if on: out.append(l)
    assert out, (fn, prefix)
    return "\n".join(out).strip()
AUTO = {  # cluster-name prefix -> (regex precision judged from sampled matches, deterministic check plausible?)
 "naming / readability": ("low-medium (matches any 'nit', 'javadoc', 'rename')", "Partly: spell-check of comments/identifiers (typos); stale comments and naming need a reader"),
 "race / thread-safety": ("medium (topic is discussed, not always a correction)", "Mostly no. Partly: `@GuardedBy` checking, jcstress/lincheck-style tests for a few core classes"),
 "PR hygiene": ("medium", "Yes for the mechanical part: PR-body check (non-empty Motivation/Modifications, `Fixes #`), bot that flags files outside the title's scope"),
 "needs a PIP": ("medium-high", "Partly: API-diff job (japicmp/revapi on client/admin API and plugin SPI modules, `conf/*.conf` defaults) that requires a `PIP:` link when it fires"),
 "missing / insufficient test": ("medium-high", "Partly: CI rule for `[fix]` PRs with `src/main` changes and no `src/test` changes; patch-coverage gate (Codecov already comments)"),
 "performance": ("low-medium (topic)", "Partly: ban list for hot-path packages (`String.format`, `Enum.values()`, new `Recycler`); evidence (JMH) cannot be checked mechanically"),
 "metrics / OpenTelemetry": ("low (topic)", "Partly: tests for metric naming/duplicate registration; cardinality needs review"),
 "unnecessary / redundant": ("medium", "Partly: unused-code checks (Error Prone `UnusedVariable`/`UnusedMethod`); 'a simpler helper exists' needs a reader"),
 "backward compatibility": ("medium", "Yes, largely: binary/source API diff on public API + SPI modules; ArchUnit rule against third-party types in public signatures"),
 "ByteBuf / ref-counted": ("medium (also matches 'now released' confirmations)", "Runtime only: pooled-allocator leak detection in tests (documented in CONTRIBUTING.md); no reliable static check"),
 "test infrastructure choice": ("medium", "Partly: rule that new test classes extend `SharedPulsarBaseTest`, regexp ban on hard-coded topic/namespace names in such classes"),
 "future composition": ("medium", "Partly: type-based check for `thenApply` lambdas returning a `CompletableFuture` (nested future), `FutureReturnValueIgnored`"),
 "error handling": ("medium", "Partly: empty-catch / catch-and-ignore checks; 'wrong exception type' needs review"),
 "test does not pin the fix": ("high", "Yes, plausible as a CI job for `[fix]` PRs: run the PR's new/changed tests against the base revision's main sources and require a failure. Reviewers currently do this by hand"),
 "null handling": ("medium", "Partly: NullAway/JSpecify on selected modules (high adoption cost)"),
 "duplicate / overlapping work": ("medium-high", "Partly: bot at PR open listing other open/merged PRs that reference the same issue, the issue assignee and the 'willing to submit a PR' box"),
 "locking": ("medium", "Mostly no. Partly `@GuardedBy`; 'callback invoked under lock' needs review"),
 "logging": ("medium", "Yes for the mechanical part: ban new `org.slf4j` / `System.out` usage, flag string concatenation in log calls; the right level needs review"),
 "synchronous throw": ("medium (also matches 'future never completes')", "Yes, plausible: static check for a top-level `throw` / `checkArgument` / `requireNonNull` in a method whose return type is `CompletableFuture` (heuristic, with a baseline)"),
 "dependencies / LICENSE": ("low-medium (matches 'dependency' in any sense)", "Yes, exists: `checkBinaryLicense`; could add a dependency-diff comment bot"),
 "configuration": ("medium", "Partly: unit test that every `ServiceConfiguration` field is in `conf/broker.conf` with the same default"),
 "resource lifecycle": ("medium", "Partly: `@MustBeClosed`-style checks; thread-leak detection exists but is documented as unreliable"),
 "checkstyle / imports": ("high", "Yes, exists (checkstyle, spotless, rat) — the comments are about not running it before pushing; fully-qualified names could be added as a check (Error Prone `UnnecessarilyFullyQualified` or a checkstyle regexp)"),
 "asked to validate before pushing": ("medium (also matches reviewers reporting their own validation run)", "Process: require a green fork/Personal-CI run or `quickCheck` evidence before review is requested; a bot can post the instructions on first-time PRs"),
 "branch workflow": ("high", "Partly: bot that reacts to a force-push after the first review and to merge conflicts"),
 "blocking on event-loop": ("medium (also matches 'deadlock' in general)", "Partly: BlockHound in tests (runtime, only for exercised paths); a static ban on `join()`/`get()` is noisy"),
 "exception wrapping/unwrapping": ("medium", "Yes, plausible: static check for `instanceof`/`getCause()` on the throwable inside `exceptionally`/`handle`/`whenComplete` without `FutureUtil.unwrapCompletionException`"),
 "Thread.sleep / timing": ("high", "Yes: regexp/Error Prone ban on `Thread.sleep` in `src/test` with a baseline for existing uses"),
 "reflection into private state": ("high", "Yes: ban `WhiteboxImpl`, `setAccessible`, `FieldUtils.readField/writeField` in `src/test` with a baseline"),
 "assertion style": ("high", "Yes: ban new `org.testng.Assert` imports in new test files (baseline) or an automated rewrite recipe"),
 "AI use / human verification": ("high", "Partly: PR-template checkbox 'tests run locally: <command>' and a bot that flags PR bodies saying the tests were not run; truthfulness cannot be checked"),
}
def q5():
    lines = open(f"{T}/q5.md").read().splitlines(); out = []
    for l in lines:
        if l.startswith("| # |"): out.append(l + " regex precision (judged from sampled matches) | could a deterministic check catch it? |")
        elif l.startswith("|---"): out.append(l + "---|---|")
        elif l.startswith("| ") and l.split("|")[1].strip().isdigit():
            name = l.split("|")[2].strip(); k = next((k for k in AUTO if name.startswith(k)), None)
            assert k, name
            out.append(l + f" {AUTO[k][0]} | {AUTO[k][1]} |")
        else: out.append(l)
    return "\n".join(out)
tpl = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "report_template.txt")).read()
tpl = re.sub(r"@@T:([\w.-]+):([^@]+)@@", lambda m: section(m.group(1), m.group(2)), tpl)
tpl = tpl.replace("@@Q5@@", q5())
assert "@@" not in tpl
open(f"{S}/findings/02-review-process.md","w").write(tpl)
print(len(tpl), "chars written")
