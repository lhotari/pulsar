# Proposal: a written lifecycle and state model as input for changes and reviews, piloted on one protocol

This is the main proposal that follows from the report. The build and CI housekeeping in
[`guardrail-rollout-plan.md`](guardrail-rollout-plan.md) is separate and smaller.

Evidence is in [README.md](README.md) sections 2.3, 4 and 7. Nothing here changes behaviour, a public API, the
wire protocol or configuration. It is documentation, review practice and tests.

The proposal is a pilot on one protocol with a stated test of whether it helped. Expanding it to other
components is a later decision, taken on the pilot's results.

## What the report found

- Across eight subsystems over 24 months, 276 of 403 selected state-related fixes (68%) were classified as
  local patches: a guard, flag, lock, thread hop, timer or other special case at the place where the symptom
  showed. The classification is judgment-based, consolidated from six readers with spot checks (A4).
- Several protocols lack a consolidated account of their states and of who owns them: the dispatcher read
  protocol, the managed-ledger and cursor states, the topic lifecycle, and which client thread owns which
  field. `ARCHITECTURE.md` says Pulsar has no clearly established, documented concurrency model. PIPs, source
  comments, `CODING.md` and `AGENTS.md` supply some rules; they are not collected per protocol.
- Nine root-cause categories account for the 403 fixes (README section 4), and review comments repeatedly
  raise whether a regression test fails without the fix.
- Merges to master rose from 725 to 1,936 a year, while 15 to 20 people submitted reviews in any month.

The study cannot establish what caused the repair patterns, or how the share of AI-assisted authoring and
review changed. The proposal rests on a narrower observation: an author, a reviewer or an agent who wants to
make a fix consistent with the intended design currently has to reconstruct that design from the code, and the
code is where the local patches are.

## The pilot

**Scope.** One protocol: initialization and reader replacement of the system-topic policy cache, per namespace,
in `SystemTopicBasedTopicPoliciesService`. Recent fixes coordinate generation-owned cache mutations under
`policyCacheInitMap.compute(namespace, …)`; bundle ownership, listener notification and shutdown have separate
coordination and are named as neighbours, not covered. README section 7.4 and A4 list the candidate evidence
for this component.

**People and budget.** A maintainer who knows the component co-owns the document, a second reviewer checks it,
and a time budget is agreed before starting. Maintainer time is recorded.

**Deliverables.**

1. The lifecycle document for that protocol (format below), merged as a documentation PR.
2. Each invariant linked to the Java symbols it constrains and to a test, or to an explicit coverage gap.
3. One historical race replayed with the component's existing reader and writer test seams: the same
   assertion fails before the fix and passes after it.
4. A source-path and symbol map from the component to the document, and a route to it in `AGENTS.md`.
5. The review procedure below, applied to the next three in-scope pull requests.

**Test of the workflow.** For each of those three reviews, record: the outcome per rule (see below), any
finding that was verified as real, any false alarm, and the review time. Bring the results to dev@ before
proposing a second component. A finished document or a lower fix count does not show that the document
improved a review; a verified finding, or three reviews with a recorded clean outcome at acceptable cost, does.

## The document format

A Markdown file in the repository, written for people and for coding and review agents. Suggested location:
`docs/lifecycle/<protocol>.md`. The location is open; what matters is one predictable place and a route to it.

| Section | Content |
|---|---|
| Scope | One protocol, by key and participants. What is deliberately outside, and which neighbouring protocols it touches |
| State and ownership | State grouped by owner (a lock, a compare-and-set field, an executor). Independent lifecycles get separate tables instead of one product table |
| Events | For each relevant event: the guard, the point of mutation, the callback or executor it runs on, the ordered effects, and how resources and futures are settled. Where they apply: inline completion, a rejected hand-off, and failure after hand-off |
| Failure events | Timeout, exception, close or delete during an operation, a late callback from a superseded operation, session loss, restart |
| Stale work | How a superseded operation is recognised (epoch, generation, identity), where that is checked, and what happens to its result |
| Constraints | Cross-component contracts the protocol relies on, and hot-path constraints (no added hop, allocation or lock on a named path) |
| Rules | Numbered, so that a review can cite them. Each is labelled as current behaviour, intended invariant or unresolved gap, with its test and its assumptions |
| Links | The few PRs that established a rule |

Three things the format is meant to prevent, each from a finding in the report:

- **A table that looks complete and misses the environment.** Six of the eight generation or identity
  mechanisms catalogued across scalable-topic broker and client code arrived in fix PRs. PIP-468 covered
  leader failover and restart, and left recovery between sealing and publishing the layout unspecified; other
  fixes addressed stale sessions, readers, retries and topic incarnations (A4). The later client specification
  was cited by several fixes, which supports using a written specification in review. Whether one prevents
  defects is unproven.
- **A description of the intended design as if the code had it.** Current behaviour, intended invariants and
  unresolved gaps are labelled separately, and "not decided" is a valid entry. The first version describes what
  the code does today.
- **An exhaustive class-wide matrix.** For the dispatcher, for example, the useful scope is read, replay,
  dispatch hand-off and rewind, with entry release and pending-byte accounting tracked across the hand-off.
  A table over every field of the class would bury that.

## How the document gets written

1. An agent extracts a first version: the fields that carry state, the methods that write them, the threads
   they run on and the fix history. This is the exercise described at the end of README section 4.
2. The maintainer corrects it. A6 reports a recent case (#27699) where a model written from the code missed
   guards that the code has; an extracted document can be wrong in the same way.
3. It merges as a documentation PR after the second reviewer has checked it.

## How it is used in a review

A route in `AGENTS.md` helps tools that follow it. A tool that sees only the diff can miss the document, an
indirect change can bypass a file match, and a PR can weaken the rule it claims to satisfy. So the procedure
is explicit:

1. Load the document at the PR's revision, and look at any change to the document itself against the base.
2. Follow the affected callers, callees and callbacks, not only the changed lines.
3. For each rule the change touches, record one of `conforms`, `document update needed`, `code diverges` or
   `unknown`, with the evidence. `unknown` is a legitimate and expected result.
4. Each finding cites a rule number, a Java location, and the event sequence or the missing evidence.
5. A person validates the result. An assisted review supplements a reviewer.

A `[fix]` PR in the documented protocol additionally says whether the document was wrong, silent or not
followed, and updates it in the first two cases. That is what gives the next fix something to be consistent
with.

## The rules are also the input for other verification tooling

README section 7.7 lists the categories of verification tooling: deterministic replay, schedule exploration,
whole-system deterministic simulation, comparison against an oracle, model checking and proof. Each needs a
statement of what correct means. The whole-cluster run behind issue #27749 had to take Pulsar's promises from
the documentation, and marks each as unconfirmed by the project. The document's numbered rules are that
statement, written once and owned by a maintainer: a review reads them, a replay asserts them, a simulation
checks them as promises, and a model formalises them. The pilot only uses the first two.

## A root-cause checklist for state changes

A short checklist for `CODING.md`, next to the existing review checklist. It covers eight of the nine
root-cause categories. Start from the diff and inspect the affected contracts, call paths and tests; a diff
can expose a new write or an executor hop, and generally cannot establish what all callers guarantee.

| Root cause (share of 403 fixes) | Question |
|---|---|
| Check-then-act: state read at one time or on one thread, acted on later (17%) | Where is the state re-checked at the point of action? |
| Unstated contract between components (15%) | Does the change rely on what a caller or callee guarantees? Where is that written? |
| Flag, future or state not reset on an error or alternate path (15%) | For every flag set or future created: what clears or completes it on failure, timeout, cancellation and each early return? |
| Close, terminate, delete or disconnect racing an in-flight operation (11%) | What happens to each in-flight operation if close or delete arrives now? |
| Accounting drift: permits, counters, sizes, buffers (8%) | For everything taken: where is it given back on each path? |
| Missing epoch or generation (7%) | Can a callback from an earlier incarnation arrive here? How is it recognised, and what is done with its result? |
| Executor or thread-hop ordering assumption; blocking on the wrong thread (7%) | Does correctness depend on the order of two tasks or on which thread completes a future? Can this block a thread that must not block? |
| Re-entrancy, lock order, deadlock (3%) | Can a callback re-enter, can locks be acquired in a different order, or can a wait block the thread that must complete it? |

For the ninth category, plain sequential logic errors (15%), use the normal regression-test review and record
any coverage gap.

The checklist is general and can be adopted independently of the pilot. The lifecycle document makes it
specific to one protocol.

## Verification evidence

The PR template asks every author for the command and result, a CI link, or the reason the change could not be
run, and, for a fix, whether the new test fails without the fix.

## Keeping the document current

Whether the document stays current is something the pilot has to check, not something the design guarantees.
Two cases in A6 show specifications falling behind: ZooKeeper's in-tree Zab specification targets 3.7.0 and
has not followed later releases, and an Oxia specification needed a manual correction. README section 3.2
found only weak evidence that prose rules change behaviour. What the pilot does about it:

1. The document lives in the repository and changes in the same PR as the code.
2. The review procedure looks at the document on every in-scope PR and records `document update needed`.
3. Rules link to Java symbols and tests, so a renamed or removed symbol is visible.

Later options, each a separate decision: a validator backed by a transition table, as `ServiceUnitState` has,
when a protocol fits one; consolidating state ownership and defining effects in code, which is what the
separate draft [`pip/pip-X.md`](../../pip/pip-X.md) proposes for this component; and an executable model
(README section 7) for the few protocols that warrant one.

## Limits

- There is no evidence yet, in Pulsar or in the sources the report read, that a review assisted by a written
  lifecycle document catches more than one without. The pilot is the test.
- The 59 state-like fields less than a year old in 16 hotspot classes, 37 of them introduced in `[fix]`
  commits, are counts of fields present at the snapshot. They are background, not a baseline the pilot can be
  measured against.
- Replicator, compaction and the metadata store were outside the fix-chain audit (A4).
- The root-cause shares and the local/principled split are judgment-based classifications.
