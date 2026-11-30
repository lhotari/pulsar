"""Manually validated labels (from reading thread digests in data/review/digests/). PR numbers only."""
# PR description or author comment states the tests/build were NOT run locally (regex + read)
SELF_UNVERIFIED = {25656, 25876, 25877, 25893, 25901, 25907, 25994, 26071, 26078, 26449, 27743, 27744, 27745}
# reviewer reports that the submitted head does not compile (main or test sources)
COMPILE_FAIL = {25939, 26919, 27325, 27679, 27727, 27745}
# reviewer reports checkstyle / license-header / import-order failure that a local `./gradlew quickCheck` would catch
CHECKSTYLE_FAIL = {25158, 25210, 26602, 26658, 26729, 26941, 26969, 27509, 27679, 27745}
# reviewer verified that a new test passes without the fix / does not exercise the change
TEST_NOT_PINNING = {25158, 26651, 26729, 27375, 27700, 27727, 27735, 27743, 27744}
# maintainer explicitly reminded the author of the human-verification policy (AGENTS.md / ASF generative tooling) or asked "are you a bot"
POLICY_CITED = {25210, 25893, 26107, 26124, 26426, 26428, 26658, 26729, 26914, 26918, 26919, 26934, 26977, 27727, 27743, 27744, 27745}
# agent artifacts leaked into PR text / replies
AGENT_ARTIFACT = {26107, 26729}
WEAK_VERIFICATION = SELF_UNVERIFIED | COMPILE_FAIL | CHECKSTYLE_FAIL | TEST_NOT_PINNING | POLICY_CITED | AGENT_ARTIFACT
# ---- close reasons for non-committer PRs created in the window and closed unmerged (119)
CLOSE = {
 "superseded by a committer's own PR / direct push": {25049, 25072, 25237, 25295, 25349, 25709, 25795, 25893, 26147, 26148, 26209, 26210, 26260, 26341, 26729, 26899, 26977},
 "duplicate of / superseded by another contributor's PR": {25076, 25120, 25582, 25931, 26286, 26292, 26318, 26417, 26796, 26914, 26918, 26934, 26942, 26951, 27362, 27794},
 "closed with AI-policy / human-in-the-loop pointer (primary reason)": {26107, 26426, 26428},
 "backlog triage Oct 2026: obsolete, unmaintained branch, PIP not voted, no reviewer, analysis showed not a bug": {25035, 25042, 25144, 25156, 25158, 25205, 25210, 25236, 25239, 25242, 25248, 25263, 25283, 25299, 25309, 25501, 25549, 25550, 25722, 25911, 26024, 26041, 26102, 26124, 26263, 26731},
 "withdrawn / rejected after review feedback": {25310, 25576, 25834, 25874, 26056, 26094, 26259, 26262, 26402, 26662, 27335, 27607},
 "author housekeeping: replaced by own new PR, split, wrong repo/branch, test PR": {25090, 25115, 25176, 25222, 25268, 25292, 25297, 25368, 25452, 26028, 26029, 26211, 26215, 26254, 26702, 26703, 27626, 27675, 27765},
 "author auto-closed as 'stale after 15 days' (no maintainer decision)": {25876, 25877, 25994, 26035, 26071, 26078},
}
