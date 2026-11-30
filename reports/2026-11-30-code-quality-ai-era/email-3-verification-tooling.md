# Email 3 of 3: Verification tooling to try

Status: draft for the sender to edit. Not sent. About 390 words. One ask: owners for experiments. The
categories and their sources are in [README.md](README.md) sections 6, 7.6 and 7.7. Check the state of issue
#27749 before sending; the reproduction was not rerun for the report.

```
Subject: [DISCUSS] Verification tooling worth trying in Pulsar, as small experiments

Dear Pulsar Community,

This is the second proposal following the "Verification is the new
bottleneck" thread [1]. Lauren Tan's talk argues that recurring
review corrections should become deterministic checks [2]. The
analysis [3] looked at which kinds of tooling could do that for
Pulsar. They fall into categories that find different bugs:

- Static rules (Checkstyle, Error Prone): known bad patterns, such
  as a dropped CompletableFuture or a future completed under a lock.

- Deterministic replay of one component: the real Java classes with
  a stepped executor and response gates, so that a known race is a
  repeatable test. Pieces of this exist in individual tests today.

- Schedule exploration in one JVM (Fray, Lincheck): search for an
  interleaving that breaks a stated property.

- Whole-system deterministic simulation: the released binaries as a
  cluster, under injected crashes, restarts, partitions and clock
  changes. Issue #27749 was found this way by an outside reporter
  with the open-source tool hydo [4]. It needs a broker restart, a
  crashed client and the absence of another transactional client,
  which no single-class test would reach.

- Executable specifications (Quint, TLA+): check a design, not the
  code. A small Quint model in the report replays two managed-ledger
  bugs we have already fixed.

Each of these, apart from static rules, needs a statement of what
correct means. The hydo write-up had to take Pulsar's promises from
our documentation, and marks each as unconfirmed by the project.
That is the link to the lifecycle-model pilot in the other thread.

I'd like to propose that we try these as small experiments, one
component or module each, with a named owner, a budget and a
measure of whether it was worth keeping:

1. Error Prone in one module, with a handful of built-in checks.
2. A shared deterministic test harness, starting with one race.
3. Reproducing #27749 with the reporter's setup, and confirming or
   correcting the list of promises it checks.
4. Later, and only if 2 works: schedule exploration on the same
   case, and one executable specification for a protocol that is
   still being designed.

Separately, I'll send a few small CI fixes as ordinary PRs, for
example that tests changed in a PR are still retried.

Is anyone interested in owning one of these, or already using such
tooling on Pulsar?

-Lari

[1] <link to the first thread>
[2] https://ai.engineer/talks/O_zcc6Xl12g-all-code-is-slop-except-mine
[3] <link to the published report>
[4] https://github.com/apache/pulsar/issues/27749
```
