# Round 4: review of the first dev list email

Codex `gpt-6.2-astra`, high reasoning, read-only, 2026-11-30. Line numbers refer to the draft as it was before
the corrections.

**Verdict.** I’d send a shorter version built around the managed-ledger example and the closing question. The numbers support a concern worth taking to dev@: merge volume rose sharply, monthly reviewer headcount stayed fairly steady, and reviewers have more state to reason about in several heavily changed classes. The draft overreaches without the removed qualification, especially where “The managed ledger shows how this accumulates” turns a personal observation about AI-assisted PRs into an apparent explanation for measured field growth. A sceptical PMC member can dispute that inference, and an outside contributor can reasonably hear an accusation, even though the opening credits committers with most of the volume. The sender’s strongest ground is first-hand: *I write and review these changes, and here is a case where I struggle to tell whether we preserved a guarantee.*

## MUST-FIX

Line numbers below refer to the fenced email. Each replacement can stand on its own.

| Draft | Exact current text | Replacement and reason |
|---|---|---|
| 19, 21 | “Much of it is written with AI assistance.” “Several people have recently described what this does to a project:” | “I use AI assistance in my own work. Several accounts helped me put my concern about verification into words.” The sender notes explain the first claim as personal knowledge. In the email it reads as a project-wide estimate followed by a claim about effects. Only 99 of 1,936 merged PRs explicitly disclosed assistance, and disclosure was inconsistent. [README.md:148](reports/2026-11-30-code-quality-ai-era/README.md:148) |
| 49–50, 74–76 | “We now write code much faster than a year ago. How we verify it has not changed much in the Apache Pulsar project.” “To me this says that verification, not writing code, is now what limits how much we can safely merge, and that we have invested far less in it than in producing changes.” | “We merge far more changes than a year ago. In my own reviews, the part I struggle to keep up with is checking what happens when operations overlap or fail.” The study measures merges and visible review activity. It does not measure writing speed, hours invested, or safe merge capacity. Verification practice also evolved, including deterministic interleaving tests. [README.md:773](reports/2026-11-30-code-quality-ai-era/README.md:773), [appendix/04-fix-chains.md:238](reports/2026-11-30-code-quality-ai-era/appendix/04-fix-chains.md:238) |
| 83–87 | “Many of the AI-assisted PRs I see match what Lauren Tan describes in her talk: an agent patches the local symptom and leaves the underlying architectural problem in place, and the next agent copies the workaround as if it were the established pattern. The managed ledger shows how this accumulates.” | “I sometimes see a fix that handles the reported case and still leaves me unsure which other cases the design allows. I run into that when I review managed-ledger changes.” This is the most important edit. No Pulsar individual is singled out, but the original singles out assisted work and describes two successive authors’ behaviour as known. Field history establishes neither copying nor authorship by an agent. [README.md:238](reports/2026-11-30-code-quality-ai-era/README.md:238) |
| 55–64 | “Two thirds of merged PRs had exactly one approval.” “Of about 45 rules in CODING.md and AGENTS.md, about 11 are checked by a tool. The rules about asynchronous code and concurrency are not among them.” | “Two thirds of the merged PRs in the review data had one human approver.” “Of about 45 rules in CODING.md and AGENTS.md, about 11 are fully enforced by tools and six more are partly enforced. Most async and concurrency rules are prose only.” One person can approve more than once. The inventory explicitly lists partial type checking for nested futures. [appendix/02-review-process.md:195](reports/2026-11-30-code-quality-ai-era/appendix/02-review-process.md:195), [appendix/05-guardrails.md:131](reports/2026-11-30-code-quality-ai-era/appendix/05-guardrails.md:131), [appendix/05-guardrails.md:169](reports/2026-11-30-code-quality-ai-era/appendix/05-guardrails.md:169) |
| 66–72 | “For several core parts of the broker and the client (message dispatch, managed ledger writes, topic loading and unloading, topic policies) nothing states what correct means: the states, who owns them, and the invariants. A PIP records the design as it was first proposed and is hardly ever kept up to date. A reviewer, or an AI agent assisting one, has to reconstruct the intended design from the code.” | “A Pulsar Improvement Proposal lets the community discuss and agree on a design. For some internal protocols I still have to piece together the current rules from PIPs, tests and code. Topic policies are one example: the PIPs describe update consistency, but leave reader ownership during initialization and cleanup unclear.” PIPs change during discussion. Their subsequent update frequency was never measured. The original examples also give the reader no clear client-side case. [pip/README.md:75](pip/README.md:75), [appendix/04-fix-chains.md:915](reports/2026-11-30-code-quality-ai-era/appendix/04-fix-chains.md:915), [appendix/04-fix-chains.md:1071](reports/2026-11-30-code-quality-ai-era/appendix/04-fix-chains.md:1071) |
| 95–96, 101–106 | “Even before AI agents, it bothered me that we have no proper models of the end-to-end flows in Pulsar.” “These should be modelled and documented, together with the main components they pass through and how state is handled in each of them. AI agents can help here: they can reverse-engineer a first version of such models from the code, as documents that both people and AI agents can read, for maintainers to correct.” | “Even before I used AI tools, I found it hard to follow some guarantees from the client through the broker to storage and back. A description inferred from the code can show what it does today. The part I need help with in review is deciding what it must continue to do.” “No proper models” invites an immediate counterexample from the scalable-topics client spec, which includes sequence diagrams. “These should be modelled” proposes a project and invites debate about its cost before anyone answers the intended question. [spec/scalable-topics/README.md:30](spec/scalable-topics/README.md:30) |
| 127–128 | “Scalable topics are an example of the latter: a topic can scale out and back in without giving up key-ordered delivery.” | “Scalable topics let segments split and merge while preserving per-key order for ordered consumers.” The original is close. Stream and Checkpoint consumers have that contract for keyed messages. Queue consumers and keyless messages have no such guarantee. [spec/scalable-topics/client-api.md:74](spec/scalable-topics/client-api.md:74), [spec/scalable-topics/client-api.md:95](spec/scalable-topics/client-api.md:95) |

## SHOULD-FIX

- **Keep the figures, with their units.** The volume figures check: 1,936 versus 725 on `master`, 44 in the opening December bucket, 413 in October and 427 through November 29. Committers authored a majority, including the sender. The review dataset uses a slightly different window and has 1,935 merges. It records 15–20 distinct people submitting reviews per month and 67% of merges with one approver. “Reverts tell us little” is too broad. Three PRs explicitly described a revert, including partial reversions, while 227 fix PRs named an earlier merge that introduced a problem or left a fix incomplete. These counts support “Revert counts miss fixes made in later PRs.” They say nothing about a decline in quality. [README.md:124](reports/2026-11-30-code-quality-ai-era/README.md:124), [appendix/02-review-process.md:11](reports/2026-11-30-code-quality-ai-era/appendix/02-review-process.md:11), [appendix/02-review-process.md:115](reports/2026-11-30-code-quality-ai-era/appendix/02-review-process.md:115), [appendix/02-review-process.md:209](reports/2026-11-30-code-quality-ai-era/appendix/02-review-process.md:209), [appendix/01-pr-statistics.md:353](reports/2026-11-30-code-quality-ai-era/appendix/01-pr-statistics.md:353), [appendix/01-pr-statistics.md:666](reports/2026-11-30-code-quality-ai-era/appendix/01-pr-statistics.md:666)
- **Keep the field example.** `ManagedLedgerImpl` went from 90 to 133 fields and 5,139 to 7,333 physical lines. It has a `State` enum. Eight of the 12 selected flags and futures first appeared during the year. I summed the 16 class rows: 59 of 124 first appeared during the year, 37 in commits labelled `[fix]`. Say “16 selected hotspot classes” and “first appeared.” Selection considered size and fix activity, and the count includes some capability flags. Logging changes also contributed to line growth. A concrete question about an in-flight write gives those numbers a purpose. “Around 7 years” is personal history. The earliest `master` commit I found under the sender’s name or login was September 29, 2020, so “since 2020” is independently supportable and allows for earlier involvement. [appendix/03-code-hotspots.md:56](reports/2026-11-30-code-quality-ai-era/appendix/03-code-hotspots.md:56), [appendix/03-code-hotspots.md:108](reports/2026-11-30-code-quality-ai-era/appendix/03-code-hotspots.md:108), [appendix/03-code-hotspots.md:179](reports/2026-11-30-code-quality-ai-era/appendix/03-code-hotspots.md:179), [appendix/03-code-hotspots.md:217](reports/2026-11-30-code-quality-ai-era/appendix/03-code-hotspots.md:217), [README.md:268](reports/2026-11-30-code-quality-ai-era/README.md:268)
- **Let the sources speak for themselves.** Both Anthropic summaries and the quotation match the notes. The Rust migration compared production requests against the existing implementation. The formal-verification report identifies writing a complete specification as the obstacle. Tan says “one of the largest inputs.” The points about copied workarounds, forward fixes, prose, review and deterministic checks fairly represent her team’s experience. Lütke’s comparison of review to verification by hand is an analogy. The notes support his suggestion to extract implicit state machines and check a TLA+ model. They do not substantiate “the most important part of engineering,” or a guarantee that every reachable implementation state is tested. “Shopify co-founder” is more precise. [README.md:193](reports/2026-11-30-code-quality-ai-era/README.md:193), [appendix/05-guardrails.md:3](reports/2026-11-30-code-quality-ai-era/appendix/05-guardrails.md:3), [README.md:296](reports/2026-11-30-code-quality-ai-era/README.md:296), [README.md:613](reports/2026-11-30-code-quality-ai-era/README.md:613), [Shopify’s board biography](https://www.shopify.com/investors/board-of-directors)
- **Make the flows illustrative.** Publish and consume are good anchors. Put dispatch, acknowledgments, redelivery, subscriptions and cursors on the consume path. Retention, backlog-quota enforcement, expiry, compaction, offload and trimming belong in data management. Lookup, ownership, load balancing and topic load/unload fit the control side. Geo-replication carries messages between clusters and deserves its own phrase. Transactions cross publish and acknowledge paths. Schema negotiation and compatibility matter at client/broker boundaries, while Functions and IO compose messaging paths. An illustrative paragraph can omit those last two areas without suggesting they are absent from Pulsar. [ARCHITECTURE.md:25](ARCHITECTURE.md:25), [spec/scalable-topics/README.md:31](spec/scalable-topics/README.md:31), [PersistentReplicator.java:535](pulsar-broker/src/main/java/org/apache/pulsar/broker/service/persistent/PersistentReplicator.java:535)
- **Keep reliability near the close and give it an operator’s vocabulary.** Durability concerns acknowledged persistent data surviving the failures covered by its configuration. Ordering and delivery depend on the mode in use. Liveness means an eligible operation eventually makes progress under the relevant recovery and scheduling assumptions. Deadlock is a defensible example of a liveness failure for the affected operations. A slow or idle consumer alone establishes none. Availability concerns service when needed, and resilience includes how it withstands and recovers from disruption. Maintenance and features overlap. “Our work has two purposes” sounds like a lecture, and “before their users do” promises too much from monitoring. A shorter version is “Maintenance can remove a recurring failure. A feature can also improve reliability by making a stalled subscription visible to an operator.” [appendix/06-formal-methods.md:86](reports/2026-11-30-code-quality-ai-era/appendix/06-formal-methods.md:86)
- **Order for a skimming reader.** Use volume and personal stake → managed-ledger example → review and tooling evidence → outside accounts → end-to-end flows → user consequences → one question. The original closing question is the right one. Its main competition is the earlier invitation to discuss “how much to model, in what form, and how to keep it current.” The smallest discussion fix is to replace that invitation with a description of the difficulty, then anchor the close in one recent change. That lets an occasional contributor answer from experience without first endorsing a PMC member’s diagnosis.

## Proposed revision

```text
Subject: [DISCUSS] Where verification gets hard in Pulsar

Dear Pulsar Community,

We merged about 1,900 PRs to master in the last twelve months,
compared with about 700 the year before. We merged more than 400
in October and again in November. Committers wrote most of those
changes, myself included. I use AI assistance in my own work.

Speaking for myself, I've worked on Pulsar since at least 2020,
and I find it hard to keep up with that volume. Sometimes I can
see why a patch fixes the reported bug and still struggle to tell
whether it handles the other ways the same operation can finish.

ManagedLedgerImpl is one place where I feel that in review. Take
a write that's already in flight when the ledger is terminated.
If BookKeeper confirms the write, what result should the producer
see? Reporting failure for a stored write can lead to a duplicate
when the producer retries. I want to be able to follow that
promise all the way back to the producer.

Over the year, ManagedLedgerImpl grew from 90 to 133 fields and
from about 5,100 to 7,300 lines. It has a State enum. Of the 12
mutable flags and futures counted alongside it, eight first
appeared during the year. Across 16 selected hotspot classes, 59
of 124 such fields first appeared that year, 37 in commits
labelled [fix]. Some of those fields record distinctions a correct
fix needs. What I find hard to recover is which combinations the
design allows. The counts can't tell us whether quality fell or
what part AI assistance played.

A few things stood out when I looked at how we verify changes:

- Between 15 and 20 people submitted reviews each month, from
  December, when we merged fewer than 50 PRs, through the months
  when we merged over 400. Two thirds of the merged PRs in the
  review data had one human approver.
- Three merged PRs explicitly described a revert. In the same
  year, 227 fixes named an earlier merged PR whose change they
  repaired. Looking only at reverts misses that work.
- Of about 45 rules in CODING.md and AGENTS.md, tools fully
  enforce about 11 and partly enforce another six. For rules
  such as keeping callbacks outside locks, we still rely on
  people recognizing the problem.

A few accounts from outside Pulsar helped me put words to this.
Anthropic's report on migrating its production Messages API to
Rust says, "Verification is the new bottleneck" [1]. The team
could run the same production requests through both versions and
compare results. In a separate report on formal verification,
Anthropic describes the harder case where someone first has to
write down precisely what a correct result is [2].

Lauren Tan makes a related point in "All Code Is Slop (Except
Mine)" [3]. The codebase is one of an agent's largest inputs. A
workaround left in place can become the example the next change
follows, and a later fix never shows up in the revert count. In
her team's experience, prose and human review were the weakest
safeguards at high volume. Her advice is to turn recurring review
corrections into checks or change the design so the mistake
becomes impossible.

In his interview with David Senra, Shopify co-founder Tobi Lütke
likens code review to verification by hand [4]. He doubts people
can reread code as fast as agents can produce it. He suggests
asking an agent to find the state machines implicit in the code,
making their transitions explicit, and checking a model in TLA+.
The part that resonates with me is how much work it can take just
to agree on the states.

Even before I used AI tools, I found that hard across component
boundaries. Think of a publish from the producer through the
broker to storage, or a delivery from a subscription cursor
through dispatch, acknowledgment and possible redelivery.
Transactions tie publishing and acknowledgment together. Those
paths also interact with retention, backlog quotas, expiry,
compaction, tiered storage and ledger trimming. Topic lookup,
ownership changes, loading and unloading, and load balancing can
change which broker is responsible. Geo-replication carries the
messages on to another cluster.

A Pulsar Improvement Proposal gives us a design to discuss and
agree on. Some features also have a current specification. For
parts of dispatch, managed-ledger writes and topic loading, I
still have to piece together who owns the state and what must
hold when operations overlap. For example, the topic-policy PIPs
describe update consistency. I find it much harder to establish
who owns a reader while initialization and cleanup overlap.

For the people running Pulsar, these questions have practical
consequences. Acknowledged persistent data should survive the
failures their configuration covers. Applications depend on the
ordering and delivery guarantees of their subscription. They
also need service to recover after a broker, bookie or network
failure. A consumer that has work waiting should eventually
resume once its dependencies recover. A deadlock can break that
promise even when the service still answers other requests.

Maintenance can remove a whole class of failures or make Pulsar
more efficient to run. Features can open up new uses. Scalable
topics, for example, let segments split and merge while preserving
per-key order for ordered consumers. Better monitoring can also
make an existing failure easier for operators to see.

I'd like users to be able to upgrade with confidence. I'd like a
contributor, working with or without an AI agent, to be able to
find the promise their change has to preserve, and a reviewer to
check it without reconstructing the design from memory.

Thinking of a recent Pulsar change you wrote or reviewed, what
was hardest to convince yourself was correct?

-Lari

[1] https://www.anthropic.com/research/migrating-api-to-rust
[2] https://www.anthropic.com/research/formal-verification
[3] https://ai.engineer/talks/O_zcc6Xl12g-all-code-is-slop-except-mine
[4] https://www.davidsenra.com/episode/tobi-lutke-2
```