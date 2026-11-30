# Draft emails for dev@pulsar.apache.org

The discussion is split into three emails, each its own thread, so that the opening email states the problem
and asks one question, and each proposal can be discussed separately:

| # | File | Subject | Ask |
|---|---|---|---|
| 1 | [email-1-verification-bottleneck.md](email-1-verification-bottleneck.md) | Verification is the new bottleneck, also for Apache Pulsar development | Do you also find it hard to verify that our changes make Pulsar more reliable and efficient, and where is it hardest? |
| 2 | [email-2-lifecycle-model-pilot.md](email-2-lifecycle-model-pilot.md) | Piloting a written lifecycle and state model as input for changes and reviews | A maintainer to co-own the pilot |
| 3 | [email-3-verification-tooling.md](email-3-verification-tooling.md) | Verification tooling worth trying in Pulsar, as small experiments | Owners for experiments |

Send 2 and 3 after the first thread has had replies, and adjust them to what it brings up.

Status: drafts for the sender to edit. Not sent. The numbers come from [README.md](README.md). Email 1 does
not reference the report. The report reference in emails 2 and 3 needs a URL once the report is published
somewhere the list can read.

Notes for the sender:

- **What changed from the original draft.** The original framed the problem as outside AI-generated PRs and
  proposed closing them and fixing issues directly. The data supports that only narrowly: 38 of 648
  non-committer PRs were flagged for a written sign of weak verification, and only 8 of those disclose AI
  assistance. It does not show that maintainer rewrites save effort. This version leads with our own volume
  and the code base, and asks for one thing.
- **Length.** The cross-reviews recommended 300–400 words and a single ask, to keep the thread from becoming a
  referendum on AI or on two maintainers. A single draft had grown to about 590 words, which is one reason for the split; each email is
  now 390 to 1,450 words with one ask; the first is the longest because it carries the outside sources. The longer findings are in the report and in
  [lifecycle-docs-proposal.md](lifecycle-docs-proposal.md).
- **Changed after the second cross-review.** The proposal used to lead with CI wiring and Checkstyle rules. It
  now leads with a written lifecycle model. A third review round judged the first version of that (documents
  for every core component, two asks, about 640 words) not ready, and this version follows its corrections: one
  pilot, one ask, a recorded test of whether it helped, and no sentence about what caused the patching. The
  review also suggested cutting the two talk references; they are kept, in one sentence, and a paragraph on the two
  Anthropic reports ("Verification is the new bottleneck") was added afterwards at the sender's request. The sentence saying
  the problem is not mainly about AI tools or outside contributors was removed because the data cannot
  attribute weak verification to any group.
- **Separate threads.** Intake policy (an open-PR cap, a second approval for risky changes) and the PIP each
  need their own thread, later, if at all.
- **Before sending.** The email names no one. The report names the two highest-volume committers, so the other
  one should see it first. Check the published report for anything that identifies an outside contributor, a private incident or a
  security-sensitive reproducer.
- **Not in the email on purpose:** the 30-day named-repair rate (it rose during an audit and cannot be read as
  a quality result), and any comparison between the two top committers.
- **The split has not been cross-reviewed.** The third review round saw a single email. Emails 1 and 3 are new
  text built from the report; email 2 is the reviewed pilot text with a shorter introduction.
- **Email 1 says "Much of it is written with AI assistance"** about the merged volume. The report cannot
  measure that share (section 2.2); the sentence is the sender's own knowledge of how the two highest-volume
  committers work, and should be worded by the sender.
- **Fourth review round, email 1 only** ([review/round4-email-1.md](review/round4-email-1.md), Codex
  `gpt-6.2-astra`, high reasoning). All numbers checked out against the report. Applied: the sentence about AI
  assistance now speaks for the sender's own share; the observation about AI-assisted PRs includes the sender's
  own and is separated from the managed-ledger figures, which now carry the caveat that they cannot show
  whether quality fell or what part AI assistance played; "one of the largest inputs"; "a single approver";
  partial enforcement of six rules; the PIP sentence as the sender's experience, since update frequency was
  not measured; the scalable topics client specification named as an exception to "no models"; acknowledgment,
  redelivery, cursors, transactions and geo-replication placed in the flows; the scalable-topics ordering
  sentence narrowed to consumers that rely on ordering; a closing question anchored in a recent change; the interview's comparison of code review with verification
  stated as his analogy; "3 merged PRs described a revert"; "16 selected hotspot classes". "Since 2019" for
  the sender's time on Pulsar is the sender's own correction.
- **Not taken from that review**, because the sender chose this content: it proposed a much shorter email built
  around one managed-ledger example and personal difficulty in review, without "We now write code much faster
  than a year ago…", "To me this says that verification, not writing code, is now what limits…", "These should
  be modelled and documented" and the open-to-discussion sentence. Its objections stand as risks: the study
  measured merges and visible review activity, not writing speed, hours invested or safe merge capacity, and
  the invitation to discuss how to model competes with the closing question. Its full alternative text is in
  the review record.
- **Editorial pass on email 1** (a fresh Fable 5.2 agent at high effort, after the fourth review round). It
  kept every content element, number and first-person framing, and changed the order: volume, claim, the four
  observations, "To me this says…", then the outside sources, the personal paragraphs, the flows, the goals,
  the outcome and the question. It also fixed awkward sentences and broken line wraps, attributed the first two
  points of the talk to the speaker, changed "These should be modelled" to "In my view these flows should be
  modelled", and "under 50 a month" to "about 50 a month" (the report has 44, 50 and 50).
- **Flagged by that pass and left for the sender to decide:**
  - The two flows paragraphs are a proposal in substance, in an email that says "Before proposing anything".
    They and the list of flows could shrink to two sentences, with the rest moved to email 2.
  - The goals section (about 200 words) is a second topic; the closing question needs only "more reliable and
    efficient". The sentence about a fix that adds one more flag is the part that serves the message.
  - Cutting those two would bring the email from about 1,350 to about 1,000 words.
  - "Many of the AI-assisted PRs I see" is the one sentence that characterises a group of contributions; "Many
    of the PRs I see" would lose little.
  - The interview bullet previews a solution (state machines, TLA+) and may pull the thread toward formal
    methods before anyone has said whether they see the problem.
  - "Two thirds of merged PRs had a single approver" may be read as criticism of reviewers; one approval is
    what the project requires.
  - "We now write code much faster than a year ago" reads as a statement about the industry because "in the
    Apache Pulsar project" comes only at the end of the next sentence.
- **Removed afterwards by the sender as not relevant to the message:** the three observations about reviewer
  numbers and single approvers, reverts against named repairs, and the share of rules enforced by tools. The
  fourth observation (no current statement of what correct means) stays, as a paragraph. This also settles the
  flagged point about "a single approver".
- **Added afterwards at the sender's request: a paragraph on why the test suite is not sufficient** (first three
  paragraphs, then shortened to one; the only figure left in the email is the 45% growth). The
  figures are from appendix 03 (test code 381,508 to 551,618 lines in three months; `mock(` 2,573 to 4,403;
  about 800 `Thread.sleep` in tests), appendix 05 (about 1,250 reflection calls in tests; one default retry of
  a failing test) and appendix 04 (40 topic-lifecycle fixes: about 1,600 main lines and 7,500 test lines; no
  property-based, model-based or schedule-exploration library in the repository; the newest tests are
  deterministic and several PRs state that the test fails on unpatched code). The appendices also record that
  `Thread.sleep` and reflection in tests did not grow during the surge, so the email says that whatever style
  is there gets reproduced and does not claim that the weaker patterns are increasing.
