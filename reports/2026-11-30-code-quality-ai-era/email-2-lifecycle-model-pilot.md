# Email 2 of 3: Piloting a written lifecycle and state model

Status: draft for the sender to edit. Not sent. About 420 words. One ask: a maintainer to co-own the pilot.
Details are in [lifecycle-docs-proposal.md](lifecycle-docs-proposal.md). Send after email 1 has had replies,
and link to that thread at `[1]`.

```
Subject: [DISCUSS] Piloting a written lifecycle and state model as input for changes and reviews

Dear Pulsar Community,

This follows up on the "Verification is the new bottleneck" thread
[1] with the first of two proposals.

Two observations from the analysis [2]:

- In a sample of about 400 state-related fixes from the last two
  years, about two thirds were classified as local: a flag, guard,
  lock, thread hop or timer where the symptom showed. For several
  core protocols there is no consolidated account of the states and
  of who owns them, and ARCHITECTURE.md says we have no clearly
  established, documented concurrency model. A PIP records the
  design as it was first proposed. It is hardly ever kept up to
  date with the implementation, and it rarely covers state handling
  or the concurrency model in enough detail. The invariants, the
  properties that must hold whatever the order of events, are
  mostly not written down anywhere. Anyone who wants to make a fix
  consistent with the intended design, with or without an AI agent,
  has to reconstruct that design from the code.

- Tobi Lütke recently argued that the state machines implicit in a
  code base should be made explicit, where tools can check them,
  and that an AI agent can extract a first version [3].

I'd like to propose a pilot on one protocol, the system-topic
policy cache (initialization and stalled-reader replacement):

- A Markdown document in the repository: who owns the state, the
  events that change it (including timeouts, failures, close during
  an operation and late callbacks), how stale work is recognised and
  settled, and numbered rules, each linked to the Java code and a
  test. An AI agent drafts it from the code; a maintainer corrects
  it.

- AGENTS.md routes to it, so that AI-assisted changes and reviews
  take the written rules as input. A review of a change in that
  code records, per rule, whether the change conforms, the document
  needs an update, the code diverges, or it cannot tell.

- One historical race replayed as a deterministic Java test.

- A short checklist in CODING.md built from the root causes that
  keep recurring in our fixes (check-then-act, state not reset on
  an error path, close racing an in-flight operation, a missing
  generation check).

We would record what the next three reviews in that code found,
including false alarms and time spent, and bring that back here
before proposing a second component.

Would a maintainer familiar with the topic policies cache co-own
this pilot with me?

-Lari

[1] <link to the first thread>
[2] <link to the published report>
[3] https://www.davidsenra.com/episode/tobi-lutke-2
```
