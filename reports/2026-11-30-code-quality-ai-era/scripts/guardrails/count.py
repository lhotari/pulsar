#!/usr/bin/env python3
"""Count candidate-guardrail violations in Pulsar main vs test Java sources (regex level).

Usage: python3 -I count.py <repo-root> [--list KEY]
Read-only. Skips build/ output and generated sources. Comment lines (//, *, /*) are skipped
unless the pattern is flagged `comments=True`.
"""
import os
import re
import sys
from collections import defaultdict

ROOT = sys.argv[1]
LIST_KEY = sys.argv[sys.argv.index("--list") + 1] if "--list" in sys.argv else None

SKIP_DIRS = {"build", ".git", ".gradle", "node_modules", "generated", "generated-sources",
             "generated-lightproto", ".claude", "pulsar-client-cpp"}

# (key, regex, comments?)
P = [
    ("thread_sleep", r"\bThread\.sleep\(", False),
    ("timeunit_sleep", r"TimeUnit\.\w+\.sleep\(", False),
    ("join_noarg", r"\.join\(\)", False),
    ("future_get_timed", r"\.get\(\s*[\w.]+\s*,\s*(?:TimeUnit\.|\w*[Tt]ime\w*Unit)", False),
    ("sync_method_returns_cf", r"\bsynchronized\s+(?:[\w<>\[\],?\s]+\s)?CompletableFuture<", False),
    ("completeExc_new_wrapper",
     r"completeExceptionally\(\s*new\s+(?:RuntimeException|CompletionException|ExecutionException)\(", False),
    ("failedFuture_new_wrapper",
     r"failedFuture\(\s*new\s+(?:RuntimeException|CompletionException|ExecutionException)\(\s*\w+\s*\)", False),
    ("new_CompletionException", r"new\s+CompletionException\(", False),
    ("getCause_instanceof", r"\.getCause\(\)\s+instanceof\b", False),
    ("unwrapCompletionException", r"unwrapCompletionException\(", False),
    ("nested_cf_type", r"CompletableFuture<\s*CompletableFuture<", False),
    ("thenApply_async_lambda", r"\.thenApply\(\s*\(?\w*\)?\s*->\s*[\w.]*\w+Async\(", False),
    ("supplyAsync_any", r"CompletableFuture\.(?:supplyAsync|runAsync)\(", False),
    ("delayedExecutor", r"CompletableFuture\.delayedExecutor\(", False),
    ("new_CompletableFuture", r"new\s+CompletableFuture<", False),
    ("import_slf4j", r"^import\s+org\.slf4j\.", False),
    ("lombok_Slf4j", r"^\s*@Slf4j\b", False),
    ("lombok_CustomLog", r"^\s*@CustomLog\b", False),
    ("LoggerFactory_getLogger", r"LoggerFactory\.getLogger\(", False),
    ("system_out_err", r"\bSystem\.(?:out|err)\.print", False),
    ("printStackTrace", r"\.printStackTrace\(\)", False),
    ("isDebugOrTraceEnabled", r"\.is(?:Debug|Trace)Enabled\(\)", False),
    ("log_string_concat", r"\blog\.(?:trace|debug|info|warn|error)\([^;]*\"\s*\+", False),
    ("log_slf4j_placeholder", r"\b(?:log|LOG|logger)\.(?:trace|debug|info|warn|error)\(\s*\"[^\"]*\{\}", False),
    ("log_info_call", r"\b(?:log|LOG|logger)\.info\(", False),
    ("log_debug_call", r"\b(?:log|LOG|logger)\.debug\(", False),
    ("reflection_whitebox", r"\bWhitebox(?:Impl)?\.(?:get|set)InternalState\(", False),
    ("reflection_setAccessible", r"\.setAccessible\(\s*true\s*\)", False),
    ("reflection_fieldutils", r"\bFieldUtils\.(?:read|write)\w*Field\(", False),
    ("reflection_getDeclared", r"\.getDeclared(?:Field|Method)\(", False),
    ("test_enabled_false", r"@Test\([^)]*enabled\s*=\s*false", False),
    ("test_invocationCount", r"@Test\([^)]*invocationCount", False),
    ("test_timeOut", r"@Test\([^)]*timeOut", False),
    ("todo_without_link", r"\bTODO\b(?!.*https?://)", True),
    ("todo_any", r"\bTODO\b", True),
    ("new_Recycler", r"new\s+Recycler<", False),
    ("string_format", r"\bString\.format\(", False),
    ("import_tuple_pair", r"^import\s+org\.apache\.commons\.lang3\.tuple\.", False),
    ("method_returns_pair",
     r"^\s*(?:(?:public|protected|private|static|final|synchronized|abstract)\s+)*"
     r"(?:CompletableFuture<)?(?:Mutable|Immutable)?(?:Pair|Triple)<.*>\s+\w+\s*\(", False),
    ("executors_no_factory", r"\bExecutors\.new\w+\(\s*\d*\s*\)", False),
    ("new_Thread", r"\bnew\s+Thread\(", False),
    ("catch_throwable", r"catch\s*\(\s*(?:final\s+)?Throwable\b", False),
    ("ListenableFuture", r"\bListenableFuture\b", False),
    ("ann_GuardedBy", r"@GuardedBy\b", False),
    ("ann_ThreadSafe", r"@ThreadSafe\b", False),
    ("ann_NotThreadSafe", r"@NotThreadSafe\b", False),
    ("ann_VisibleForTesting", r"@VisibleForTesting\b", False),
    ("ann_NullMarked", r"@NullMarked\b", False),
    ("ann_Nullable", r"@Nullable\b", False),
    ("synchronized_kw", r"\bsynchronized\b", False),
    ("ReentrantLock", r"\bReentrant(?:ReadWrite)?Lock\b", False),
    ("StampedLock", r"\bStampedLock\b", False),
    ("system_exit", r"\bSystem\.exit\(|\.halt\(", False),
    ("extends_MockedPulsarServiceBaseTest", r"extends\s+MockedPulsarServiceBaseTest\b", False),
    ("extends_SharedPulsarBaseTest", r"extends\s+SharedPulsarBaseTest\b", False),
    ("awaitility", r"\bAwaitility\.", False),
    ("exceptionally_returns_null", r"\.exceptionally\(\s*\(?\w+\)?\s*->\s*(?:\{\s*return\s+)?null\b", False),
    ("lombok_Builder", r"^\s*@(?:Super)?Builder\b", False),
    ("testng_Assert_import", r"^import\s+(?:static\s+)?org\.testng\.Assert\b", False),
    ("assertj_import", r"^import\s+(?:static\s+)?org\.assertj\.", False),
    ("mockito_spy", r"\b(?:spy|spyWithClassAndConstructorArgs|spyWithoutRecordingInvocations)\(", False),
    ("fqn_inline",
     r"(?<![\w.\"@/])(?:java|javax|jakarta|org|com|io|net)\.(?:[a-z][a-z0-9_]*\.)+[A-Z]\w*", False),
    ("hardcoded_public_default", r"\"(?:persistent|non-persistent)://public/default/", False),
    ("Thread_currentThread_interrupt", r"Thread\.currentThread\(\)\.interrupt\(\)", False),
    ("catch_InterruptedException", r"catch\s*\(\s*(?:final\s+)?InterruptedException\b", False),
    ("suppress_checkstyle_off", r"CHECKSTYLE\.OFF", True),
    ("SuppressWarnings", r"@SuppressWarnings\(", False),
    ("SuppressFBWarnings", r"@SuppressFBWarnings\b", False),
    ("Deprecated_ann", r"^\s*@Deprecated\b", False),
    ("object_wait_notify", r"\b(?:wait|notify|notifyAll)\(\)\s*;", False),
    ("thenAcceptAsync_noexec",
     r"\.(?:thenApplyAsync|thenAcceptAsync|thenRunAsync|thenComposeAsync|whenCompleteAsync|handleAsync)"
     r"\(\s*(?:\(?[\w,\s]*\)?\s*->[^,]*|\w+::\w+)\)\s*[;.)]", False),
    ("ByteBuf_retain", r"\.retain(?:edDuplicate|edSlice)?\(", False),
    ("ByteBuf_release", r"\.release\(\)|ReferenceCountUtil\.(?:safeR|r)elease\(", False),
    ("Enum_values_call", r"\b[A-Z]\w+\.values\(\)", False),
    ("scheduleAtFixedRate", r"\.scheduleAtFixedRate\(", False),
    ("mock_static", r"\bmockStatic\(", False),
]
COMPILED = [(k, re.compile(r), c) for k, r, c in P]

counts = {k: {"main": [0, 0], "test": [0, 0]} for k, _, _ in P}  # [hits, files]
per_module = defaultdict(lambda: defaultdict(int))
file_counts = {"main": 0, "test": 0}
line_counts = {"main": 0, "test": 0}
listing = []

for dirpath, dirnames, filenames in os.walk(ROOT):
    dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
    rel = os.path.relpath(dirpath, ROOT)
    if "/src/main/java" in "/" + rel + "/" or rel.endswith("src/main/java"):
        kind = "main"
    elif "/src/test/java" in "/" + rel + "/" or rel.endswith("src/test/java"):
        kind = "test"
    else:
        continue
    module = rel.split("/src/")[0]
    for fn in filenames:
        if not fn.endswith(".java"):
            continue
        path = os.path.join(dirpath, fn)
        try:
            with open(path, encoding="utf-8", errors="replace") as f:
                lines = f.readlines()
        except OSError:
            continue
        file_counts[kind] += 1
        line_counts[kind] += len(lines)
        seen = set()
        in_block = False
        for ln, line in enumerate(lines, 1):
            s = line.strip()
            is_comment = False
            if in_block:
                is_comment = True
                if "*/" in s:
                    in_block = False
            elif s.startswith("/*"):
                is_comment = True
                if "*/" not in s:
                    in_block = True
            elif s.startswith("//") or s.startswith("*"):
                is_comment = True
            for k, rx, comments in COMPILED:
                if is_comment and not comments:
                    continue
                if k == "fqn_inline" and (s.startswith("import ") or s.startswith("package ")):
                    continue
                m = rx.findall(line)
                if m:
                    counts[k][kind][0] += len(m)
                    if k not in seen:
                        counts[k][kind][1] += 1
                        seen.add(k)
                    per_module[k][(kind, module)] += len(m)
                    if LIST_KEY == k:
                        listing.append(f"{os.path.relpath(path, ROOT)}:{ln}: {s[:200]}")

if LIST_KEY:
    print("\n".join(listing))
    sys.exit(0)

print(f"files main={file_counts['main']} test={file_counts['test']}; "
      f"lines main={line_counts['main']} test={line_counts['test']}")
print(f"{'key':40} {'main hits':>9} {'main files':>10} {'test hits':>9} {'test files':>10}")
for k, _, _ in P:
    c = counts[k]
    print(f"{k:40} {c['main'][0]:>9} {c['main'][1]:>10} {c['test'][0]:>9} {c['test'][1]:>10}")
if "--modules" in sys.argv:
    for k in sys.argv[sys.argv.index("--modules") + 1].split(","):
        print(f"\n== top modules for {k}")
        for (kind, mod), n in sorted(per_module[k].items(), key=lambda x: -x[1])[:12]:
            print(f"  {n:6} {kind:5} {mod}")
