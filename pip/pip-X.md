# PIP-X: Lifecycle state ownership for core components, first applied to topic policies

> Early draft, not ready to be proposed. A cross-review judged that the ownership, ordering and shutdown
> contract below needs input from a maintainer of the topic-policies service before it can support a design
> decision; the open points are listed under General Notes. No PIP number is assigned yet; `X` is a placeholder.
> Whether this needs a PIP at all is an open question for the dev list: the first slice is an internal change to
> one class with no change to public interfaces, which Pulsar's process handles as an ordinary pull request. It
> is written as a PIP because it proposes a convention meant to be applied across components and a change to the
> PIP template. The evidence cited as "the report" is in
> [`reports/2026-11-30-code-quality-ai-era/`](../reports/2026-11-30-code-quality-ai-era/README.md).
> This draft is separate from the report's main proposal, which is to document one protocol of this component
> in Markdown and test whether that improves reviews
> ([`lifecycle-docs-proposal.md`](../reports/2026-11-30-code-quality-ai-era/lifecycle-docs-proposal.md)). The
> draft goes further and consolidates state ownership in code; it should follow that pilot, not precede it.

# Background knowledge

**Lifecycle state.** Many core Pulsar classes go through phases. A managed ledger is open, creating its next
ledger, or terminated. A topic is loading, active, fenced, closing or deleted. A change of phase often spans
several asynchronous steps that complete on different threads.

**How it is represented today.** In most of these classes the phase is not one value. It is encoded jointly by
several fields that are written independently: boolean flags, futures that are null or not, maps that have an
entry or not. Which combinations are legal is usually not written down.

**Topic policies.** Topic-level policies are stored as events in a per-namespace system topic,
`__change_events`. `SystemTopicBasedTopicPoliciesService` keeps a cache per namespace. When a broker first
needs a namespace's policies it creates a reader on the system topic and replays it; the cache is ready when
the replay has caught up. The cache and reader are dropped when the broker no longer serves the namespace, when
the reader fails, or when initialization times out. Topic loading waits for the cache to be ready.

**Generation.** One attempt to initialize a namespace's cache. A later attempt is a new generation. A callback
that belongs to an old generation (a late delivery from a closed reader, a cleanup scheduled before a reload)
must not change what the current generation owns.

**Critical section.** A region in which one thread at a time reads and updates the state for one key. The
service uses `ConcurrentHashMap.compute` on the namespace key for this.

# Motivation

The report read 403 state-related bug fixes in eight subsystems over 24 months. 69% are concurrency or lifecycle
faults, and 68% were repaired by adding a guard, flag, lock, thread hop or timer where the symptom appeared.
In 16 of the most-fixed classes, 59 of the 124 state-like fields were added in the last 12 months, 37 of them
by a fix. `ARCHITECTURE.md` states that Pulsar has no documented concurrency model.

Topic policies show the pattern in a small space:

- One mechanism, the per-namespace cache initialization, has needed 17 fixes over five years. Three of the
  last eight in that chain repair the previous fix within 10 to 35 days (#24980 after #24939, #26132 after #26025, #27664 after #27369),
  and one (#26513) closes a window that a deadlock workaround had opened 20 months earlier.
- The per-namespace lifecycle is encoded by entries in six maps plus per-entry flags. The nominal number of
  combinations is about 3,000 for what are meant to be five phases. At least six merged fixes were for
  combinations that should not have been reachable, such as a failed initialization with a cached reader, or a
  new generation whose state was cleaned up by the old reader's close.
- The file grew from 729 to 1,731 lines in 24 months, and 86% of the net growth came from fix commits.
- The two most recent fixes on this mechanism (#27369, #27664) use `compute` keyed by namespace and validate
  the identity of the initialization future before changing state that belongs to a generation. The rule is
  stated in method comments. The state it governs is still spread over several maps.

The fixes found real bugs and the recent ones are well tested. The problem is that the rule they arrived at is
enforced by each code path remembering to follow it, and that the next component will rediscover it.

One existing component is a useful design example. Bundle ownership in the extensible load manager declares its
legal transitions as tables in `ServiceUnitState`, checks them in one validator and asserts them in a test. No
fix in 24 months changed a rule. This is an example and not proof: that component is opt-in, its table is small,
and the lifecycle around the table has had serious races of its own.

# Goals

## In Scope

- A written convention for lifecycle state in core classes, covering ownership, the point at which a change
  takes effect, and how superseded and failed asynchronous work is settled.
- Applying it to one component: the per-namespace state in `SystemTopicBasedTopicPoliciesService`.
- Tests for that component that check stated properties over generated sequences of events, in addition to the
  existing scenario tests.
- An optional "State machine and invariants" section in the PIP template.
- Criteria for deciding whether to apply the convention to a second component.

## Out of Scope

- Any change to public APIs, the wire protocol, configuration, CLI or metrics.
- Any intended change of behaviour. Where the new representation cannot express a combination that is reachable
  today, the pull request lists it for explicit review.
- Other components. The managed-ledger write path, the dispatcher read lifecycle, the topic lifecycle and the
  client are candidates for later proposals, each with its own design.
- A shared helper for generations. One may be extracted when two components turn out to need the same contract.
- Static checks, and verification tooling such as schedule exploration or executable specifications. The report
  discusses them as separate experiments.

# High Level Design

**The convention.** For a lifecycle that is being changed:

1. Name its owner: the lock, compare-and-set field or executor under which its state is read and written.
2. Keep the data that belongs to a phase together with the phase, in one value, instead of in parallel fields.
3. State where each change takes effect, and represent submission, completion, cancellation, failure and retry
   as distinct events wherever they affect what callers can observe.
4. Check a superseded operation's token at the point of mutation, under the owner, not before it. State what
   happens to the stale result: which resource is released, which caller is completed and with what.
5. Complete futures and call listeners after leaving the owner's critical section.
6. Write the properties that must hold as a short list in the class documentation, and test them over sequences
   of events, not only over the scenario of the last bug.

The convention does not prescribe one enum or one transition method per class. A lifecycle may need several
coordinated state types. What it prescribes is that ownership, effect points and the handling of stale work are
written down and visible in the code's structure.

**The first slice.** In `SystemTopicBasedTopicPoliciesService`, the per-namespace entries of the parallel maps
are replaced by one map from namespace to an immutable per-namespace state value. Every change to a namespace's
state replaces that value inside the existing per-namespace critical section. Effects that must not run inside
it (closing a reader, completing futures, notifying listeners) are returned from the step and run afterwards.

**The template.** `pip/TEMPLATE.md` gets an optional section that asks for states, transitions, invariants and
the failure events the author considered.

# Detailed Design

## Design & Implementation Details

### Per-namespace state

Today, per namespace (line numbers at `c790fbed64ce`):

| Field | Role |
|---|---|
| `policyCacheInitMap` | The initialization future. Its identity is the generation token; `compute` on this map is the critical section |
| `readerCaches` | The reader on `__change_events`, as a future |
| `topicPolicyMessageHandlerTrackers` | Tracks which messages have been handled, for read-your-write waits |
| `listenerReplayPending` | A request to replay policies to listeners after a discarded initialization |
| `policiesCache`, `globalPoliciesCache` | The cached policies, keyed by topic across all namespaces |
| `ownedBundlesCountPerNamespace` | How many bundles of the namespace this broker serves |

Proposed: one `ConcurrentHashMap<NamespaceName, NamespaceState>`, where `NamespaceState` is an immutable value
with:

- the generation token;
- the phase: initializing or ready;
- the reader future and the message tracker of this generation.

No entry means the namespace has no state. A closed service is a property of the service, checked inside the
step.

A pending listener-replay request is modelled separately from the generation. Today it can outlive a discarded
generation, coexist with a new initialization, and be cleared on the namespace's ordered executor.

The policy caches stay keyed by topic, because readers look them up by topic on a hot path. They are written
only from a step that holds the namespace's current generation, as #27369 established. `ownedBundlesCountPerNamespace`
stays on the namespace's ordered executor; it is an input event to the lifecycle, not part of the generation.
The writer cache, the per-topic update sequencer and the listener registry have their own owners and are out
of scope.

### Steps and effects

Each event is one function from the current value to a new value plus a list of effects:

| Event | Where it arrives today (to be confirmed per path) |
|---|---|
| Bundle of the namespace loaded | namespace ordered executor |
| Initialization requested by a policy operation or a topic load | caller's thread, installed in a metadata future's continuation |
| Reader created, or reader creation failed | broker-client internal executor |
| Message delivered by the reader | broker-client internal executor |
| Replay caught up | broker-client internal executor |
| Initialization timed out; read-back wait timed out | `pulsar.getExecutor()` timers |
| Reader closed after ready (`AlreadyClosedException`; other background read errors retry) | broker-client internal executor |
| Last bundle of the namespace unloaded | namespace ordered executor |
| Service closed | caller of `close()` |

There are two kinds of event. A callback that belongs to a generation (reader created, message delivered,
replay caught up, a timeout, reader closed) carries the token it was issued for. A namespace-wide event
(initialization requested, last bundle unloaded, service closed) carries none and applies to whatever is
current. For a generation callback, the step compares the token with the current value inside the critical
section. If it does not match, the step leaves the state unchanged and returns only the effects that
settle the stale work: close the stale reader, fail or complete the stale waiters. This is the rule that #26132,
#27369 and #27664 each applied to some paths.

Each effect and the resources it needs are captured under the namespace key and dispatched outside the
remapping function. No future is completed and no listener is called inside `compute`; #23786, #24939 and
#26025 each dealt with a deadlock or recursive update of that kind. The design still has to specify how cache
application, replay enqueue, live notification and completion of the initialization future are ordered across
generations, and how a rejected hand-off settles pending work. Serializing the state changes does not by itself
order a queued replay against a live notification.

Shutdown first prevents new namespace state from being published. It then detaches each current entry and
settles its captured resources outside the remapping function. Writer invalidation is preserved. The design has
to state what happens to pending initialization and read-back futures, to queued notifications and to a reader
whose creation completes after shutdown began. Today `close()` clears the reader and initialization maps
directly and leaves the other maps untouched.

### Properties

Stated in the class documentation and tested:

| # | Property |
|---|---|
| P1 | Every future returned by the initialization, read and update methods settles, under stated timeout and I/O assumptions (the initialization timeout can be disabled) |
| P2 | A read served from an initialized cache reflects the compacted per-partition state that a completed generation applied |
| P3 | Work that belongs to one generation never changes state owned by another |
| P4 | Per namespace there is at most one current reader slot, and none without a current generation (an old reader's close and a new reader's creation may overlap) |
| P5 | The namespace remapping function invokes no callback and completes no future |
| P6 | Per topic, replayed and live notifications reach the listener in log order, for local and global policies separately |

Appendix 04, section e, of the report supplies historical regression cases for these. Some read paths
(heartbeat and self topics, load-manager startup, namespace deletion) need their own statement. Any intended
change to existing behaviour is listed separately in the pull request.

### Tests

- The existing tests (`SystemTopicBasedTopicPoliciesServiceTest`, `TopicPoliciesStalledReaderTest`,
  `TopicPoliciesClosedReadTest`, `TopicPoliciesStaleCacheGenerationRetentionTest`) stay. Where one asserts a
  Mockito call count of an internal cleanup method, it is rewritten to assert the observable outcome.
- A new test drives the service through the controllable reader and writer wrappers those tests already use. It
  generates sequences of the events above from a logged seed and checks P1 to P4 and P6 against a reference
  that folds the event log. A failing seed is the reproducer. The test needs controls for effect dispatch,
  timeout races, partitioned and compacted histories, and shutdown.
- P5 is checked by an assertion in the test wrappers that fails when a future completion or listener call
  happens while the namespace's step is running.

Reaching the timers and the reader callbacks from a test needs the executors to be supplied to the service
instead of fetched from `PulsarService` at call time. That change is part of this slice.

### Review requirements for the pull requests

- A list of every combination of today's fields that is reachable and that the new value cannot express, with
  the phase it is mapped to.
- A statement of what changed in locking, allocation and executor hops on the read path, with a benchmark where
  the read path is touched.
- The change is split so that the introduction of the state value, the migration of each event and the removal
  of each old map can be reviewed separately.

### PIP template addition

```
## State machine and invariants (optional)

* States, and the legal transitions between them.
* Who owns the state: which lock, compare-and-set field or executor.
* Invariants: what must always be true, and what must eventually happen.
* Failure events considered: crash and restart of each participant, loss of a lock or session,
  deletion or close racing each step, a completion that arrives after it was superseded,
  an exception between two steps.
```

### Deciding on a second component

After the first slice has been in master for three months, compare for this class: `[fix]` commits, fixes that
repair an earlier fix, and what each new fix had to touch. Report them together with how each bug was found,
since a lower count can also mean less looking. Propose a second component only if a maintainer of that
component wants to own it. Candidates, with the merged bugs an explicit form would address, are listed in the
report (managed-ledger write path, dispatcher read lifecycle, topic lifecycle and topic cache entry, client
handler state and seek).

## Public-facing Changes

None.

# Monitoring

No new metrics. The existing counter for cache-initialization timeouts
(`pulsar.broker.topic.policies.cache.init.timeout.count`) keeps its meaning.

# Security Considerations

No new interface. Topic policies are per topic within a tenant's namespace; the change does not alter which
policies are returned for which topic. P2 and P6 concern a topic being served with stale or missing policies,
such as its retention or its subscribe-rate limit; they are test targets, not guarantees this proposal adds.

# Backward & Forward Compatibility

## Upgrade

No action. The system topic's content and the service's interface are unchanged.

## Downgrade / Rollback

A normal binary rollback. Nothing persisted changes.

## Pulsar Geo-Replication Upgrade & Downgrade/Rollback Considerations

With the system-topic backend, global topic policies are replicated through the same system topic. Their
handling is unchanged.

# Alternatives

- **Continue fixing path by path.** It works for each bug. Three of the last eight fixes on this mechanism
  repaired the fix before them.
- **Rely on the metadata-store backend (PIP-469).** It has no system-topic reader and no initialization future.
  With legacy-aware routing enabled, namespaces that already have `__change_events` use the system-topic
  backend, and the system-topic service remains the default when topic policies and system topics are enabled
  and no other backend is configured. So this code stays in use.
- **One enum and one transition method per class, enforced by a lint.** Considered and dropped for the general
  convention. Multi-step asynchronous transitions carry data and have different retry and settlement
  obligations per step; a single enum either grows into a cross-product or leaves the same side flags under
  new names. An enum with unconstrained writes, as in `ManagedLedgerImpl.state` with 19 write sites, shows that
  the type alone does not help.
- **A shared generation helper that drops stale completions.** Dropping is wrong in general. A stale ledger
  must be deleted, stale read entries must be released, and a stale waiter must be completed. The check also
  has to happen at the point of mutation under the owner. Each lifecycle states its own handling until two of
  them share a contract.
- **Start with a larger component** such as the managed-ledger write path. It has more merged bugs behind it
  and a much larger blast radius. The first slice should be small enough to finish and to judge.
- **A formal specification instead.** A specification checks a design, not the code, and about 15% of the
  fixes in the report are state not being reset on an error path. A small executable model of this
  per-namespace record is a reasonable companion experiment and is not part of this proposal.

# General Notes

Open points the design must settle before it is proposed:

- The order of effects across generations, and how a rejected hand-off settles pending work.
- Shutdown: the barrier against late publication, and the fate of pending waits and late readers.
- Whether the listener-replay request belongs in the per-namespace value or stays a separate structure.
- The exact thread on which each event arrives, including immediate failures and non-async stages.

Open questions for the discussion:

- Is a PIP the right vehicle, or should this be a dev@ thread followed by ordinary pull requests, with only the
  template change voted on?
- Who maintains the topic-policies service and would own its state model?
- May a reader legitimately exist on a broker that owns no bundle of the namespace? #27369 lists this as an open
  question, and the state model has to answer it.
- Should the convention go into `CODING.md` now, or only after the first slice has been judged?

# Links

* Evidence: [`reports/2026-11-30-code-quality-ai-era/`](../reports/2026-11-30-code-quality-ai-era/README.md),
  in particular `appendix/04-fix-chains.md`, section e
* Mailing List discussion thread:
* Mailing List voting thread:
