/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.pulsar.client.impl.v5;

import com.google.common.annotations.VisibleForTesting;
import io.github.merlimat.slog.Logger;
import io.netty.channel.EventLoopGroup;
import io.netty.util.Timeout;
import io.netty.util.concurrent.EventExecutor;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.pulsar.client.api.EncodeData;
import org.apache.pulsar.client.api.ProducerAccessMode;
import org.apache.pulsar.client.api.schema.KeyValueSchema;
import org.apache.pulsar.client.api.v5.MessageBuilder;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.Producer;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.Transaction;
import org.apache.pulsar.client.api.v5.async.AsyncProducer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.client.impl.EntryBucketBatcherBuilder;
import org.apache.pulsar.client.impl.MemoryLimitController;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.client.impl.TypedMessageBuilderImpl;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.client.impl.schema.AutoProduceBytesSchema;
import org.apache.pulsar.client.impl.v5.SegmentRouter.ActiveSegment;
import org.apache.pulsar.common.scalable.ScalableTopicConstants;
import org.apache.pulsar.common.util.FutureUtil;

/**
 * V5 Producer implementation for scalable topics.
 *
 * <p>Maintains a per-segment v4 ProducerImpl and routes messages by hashing
 * the message key to find the target segment. When the layout changes (split/merge),
 * segment producers are created/closed accordingly.
 *
 * <p>Backpressure: the client memory limit is the only bound on what a V5 producer holds, and it is
 * applied here, on the caller's thread, before a message is queued anywhere. Each send is charged its
 * payload plus {@link #PER_MESSAGE_OVERHEAD_BYTES} up front ({@link #admit}), blocking or failing
 * fast per {@code blockIfQueueFull}; a send from one of the client's IO threads, which is where the
 * send futures complete, never blocks and fails fast at the limit instead. The per-segment v4
 * producers only account for the payload once a message reaches them and never block on the limit
 * themselves ({@link ProducerConfigurationData#isMemoryLimitAdmittedUpstream()}), so nothing on the
 * dispatch chain, whose links may run on an IO thread, ever waits for memory.
 *
 * <p>Per-key order across layout changes: sends of a key are stored in call order across a
 * split or merge (see {@link #dispatchSend}). While a segment retires, new sends whose key it
 * owned are held until the sends that were pending on it have been re-sent, which takes until the new
 * layout reaches the client; sends of other keys, and sends without a key, are not held. Synchronous
 * and asynchronous sends share the same dispatch and recovery state.
 *
 * <p>A segment that the layout drops keeps its producer until all messages handed to it are answered. A
 * producer that has lost its connection sends them again, and the segment confirms those it has stored and
 * refuses the others. Only refused messages go to another segment (see {@link #closeIfRetired}). So a message is
 * stored twice only if the segment can't tell which ones it has: without deduplication, with a broker that refuses
 * all messages to a sealed segment, or when the segment's producer has closed itself because the segment was deleted.
 *
 * <p>Sequence IDs set by the application: a segment with deduplication drops a message whose ID isn't
 * above the highest one it has stored from this producer, and reports it as sent. So a segment must
 * not get a lower ID after a higher one because an earlier segment refused the lower one. Once a
 * producer has used an ID of its own, all its new sends are held while any segment retires, whatever
 * their key; when all have retired, the sends to be re-sent and the held ones leave together, in call
 * order. A send without a key is routed by the hash of its ID, so that it is only ever re-sent to a
 * successor of its segment. When a send fails, all others that no segment producer has yet fail with
 * it (see {@link #failWithWaitingSends}). That makes it less likely that a later message is stored before
 * the failed one is sent again, but can't rule it out.
 */
final class ScalableTopicProducer<T> implements Producer<T>, DagWatchClient.LayoutChangeListener {

    private static final Logger LOG = Logger.get(ScalableTopicProducer.class);

    /** Total attempts for a logical send whose target segments are gone. */
    private static final int SEND_RETRY_MAX_ATTEMPTS = 10;
    /** Cap on the per-attempt backoff while waiting for the new layout. */
    private static final long SEND_RETRY_MAX_BACKOFF_MS = 500L;

    // Per-key ordering states of a send (PendingSend.state).
    /** Not tracked: a send that is done or being re-routed. */
    private static final int SEND_UNTRACKED = 0;
    /** Routed to a segment and not resolved yet. */
    private static final int SEND_IN_FLIGHT = 1;
    /** Its segment is gone: waits to be re-sent, in call order, once the segment has retired. */
    private static final int SEND_PARKED = 2;
    /** A new send held back while a segment retires. */
    private static final int SEND_HELD = 3;

    /** The order of the calls, for sends that are re-sent, or fail, together. */
    private static final Comparator<PendingSend<?>> CALL_ORDER = Comparator.comparingLong(send -> send.order);

    /** {@link #dispatchSend} argument for a send from the caller, rather than released. */
    private static final long NOT_RELEASED = -1;

    /**
     * Memory charged for each pending message on top of its payload, covering the per-message
     * bookkeeping the client retains until the send completes: message metadata, the v4 send op and
     * its callbacks, the dispatch-chain link and the futures carrying the result. An estimate, whose
     * job is to make the client memory limit bound the number of pending messages as well as their
     * bytes, so that a flood of small messages cannot exhaust the heap while staying under the limit.
     */
    static final int PER_MESSAGE_OVERHEAD_BYTES = 1024;

    private final Logger log;

    private final PulsarClientV5 client;
    private final Schema<T> v5Schema;
    private final org.apache.pulsar.client.api.Schema<T> v4Schema;
    private final ProducerConfigurationData producerConf;
    private final DagWatchClient dagWatch;
    private final SegmentRouter router;
    private final String topicName;
    private final MemoryLimitController memoryLimit;
    /** The whole logical send, including time held for a layout; zero disables expiry. */
    private final long sendTimeoutNanos;

    /**
     * Runs the dispatch-chain heads, so that the burst of links queued while a segment producer was
     * being created does not run on the IO thread that completes the creation.
     */
    private final ExecutorService dispatchExecutor;

    /**
     * The client's IO threads. They deliver the acknowledgements that free memory, so a send issued
     * on one of them must never wait for memory (see {@link #admit}).
     */
    private final EventLoopGroup eventLoopGroup;

    /**
     * Where the caller's future is completed when its result did not arrive on an IO thread: on
     * the dispatch thread or the timer. Code chained on the future may block, and a send from it may
     * wait for memory, which neither thread can afford to do (see {@link #finish}). Results that
     * arrive on an IO thread complete in place, and so do all results once closing, when a send
     * from the chained code fails fast.
     */
    private final ExecutorService completionExecutor;

    /**
     * Test hook, run in the dispatch link right after the v4 enqueue and before the result callback
     * is registered: lets a test have the acknowledgement arrive in between.
     */
    @VisibleForTesting
    volatile Consumer<CompletableFuture<?>> afterV4EnqueueHook;

    /**
     * Test hook, called when a send is routed but not handed over yet: the reference a queued dispatch retains, cleared
     * on dispatch or completion. It is empty if the send is handed over directly.
     */
    @VisibleForTesting
    volatile Consumer<AtomicReference<?>> queuedDispatchHook;

    /** Test hook, called after a segment's current producer was looked at, and before it is compared. */
    @VisibleForTesting
    volatile Runnable currentProducerHook;

    /** Test hook: how many per-segment v4 producers have been created so far. */
    @VisibleForTesting
    final AtomicInteger segmentProducersCreated = new AtomicInteger();

    /** Test hook: how many times an async send was parked or held behind a retiring segment. */
    @VisibleForTesting
    final AtomicLong sendsParkedOrHeld = new AtomicLong();

    /**
     * Per-segment v4 producers. Stored as futures so concurrent send-on-cold-segment
     * calls share a single creation attempt without blocking, and so callers running
     * on a netty IO thread can chain on the future asynchronously instead of forcing
     * a blocking {@code .get()} (which would deadlock against the segment producer's
     * own lookup response, processed on the same IO thread).
     */
    private final ConcurrentHashMap<Long, SegmentProducerFuture<T>> segmentProducers = new ConcurrentHashMap<>();

    /**
     * The producers of dropped segments, from the time when no send is in flight to them any more until they are
     * closed. Added here before they are removed from {@link #segmentProducers}. One that is still being created
     * stays until it is created and closed, or its creation has failed.
     */
    private final Set<SegmentProducerFuture<T>> closingSegmentProducers = ConcurrentHashMap.newKeySet();

    /** The highest sequence ID published by the segment producers that a layout has dropped and that are closed. */
    private final AtomicLong closedLastSequenceId = new AtomicLong(-1);

    /**
     * The highest sequence ID that the closed producers of a segment have used, if this producer has a name. The
     * segment can be in a later layout again, for example when an earlier layout arrived out of order. A producer
     * created again must not reuse the IDs: the segment would drop its messages as duplicates and report them as sent.
     */
    private final Map<Long, Long> usedSequenceIds = new ConcurrentHashMap<>();

    /**
     * Per-segment dispatch. A send to an idle segment whose producer is ready is handed over directly, see
     * {@link #claimDirectDispatch}. Others go through a dispatch chain. Each head drains a removable ordered
     * queue whose sole job is to call {@code v4Producer.sendAsync(...)} (normally a fast, synchronous queue
     * insert). This serializes the v4-side dispatch in user-call order, side-stepping JDK CompletableFuture's
     * undefined dependent fire-order — which would otherwise let send N enter the v4 queue before send N-1 when
     * both are dependents of the same not-yet-ready producer future. Sends remain removable while creation or
     * an earlier physical handoff is pending, so expired sends do not leave uncharged links behind a blocked
     * head. The chain head completes after its queue is dispatched and every {@code sendAsync} call has
     * returned (they do not wait for broker ack — that's the user-visible future). Guarded by
     * {@link #dispatchLock}.
     */
    private final Map<Long, SegmentDispatch<T>> segmentDispatches = new HashMap<>();
    /** Guards {@link #segmentDispatches} and what is in it. */
    private final Object dispatchLock = new Object();

    /**
     * Tails of the dispatch chains of the segments a layout dropped, until they complete.
     * {@link #closeAsync} waits for them along with the current chains.
     */
    private final Set<CompletableFuture<?>> droppedChainTails = ConcurrentHashMap.newKeySet();

    /**
     * The heads of the dispatch chains, until they complete. {@link #closeAsync} fails the ones still
     * pending, and with them the sends behind them: a head waits for the segment producer to be
     * created, which under {@code WAIT_FOR_EXCLUSIVE} can take forever, and then for a hop to the
     * dispatch executor, which the client drops if it shuts down first.
     */
    private final Set<PendingDispatch<T>> pendingChainHeads = ConcurrentHashMap.newKeySet();

    /**
     * Currently in-flight sends. {@link #flushAsync()} snapshots and
     * awaits these (each user-visible send future completes on broker ack —
     * exactly the flush guarantee).
     *
     * <p>These are the very futures handed back to the caller by
     * {@code AsyncMessageBuilder.send()}, not upstream stages of them. Tracking an
     * upstream stage instead would break the flush contract: {@code allOf} and the
     * caller-facing stage would both be dependents of that upstream future, and the JDK
     * fires dependents of a completing future in unspecified order — so flush() could
     * complete while a send future the caller holds is still not {@code isDone()}.
     */
    private final Set<CompletableFuture<MessageId>> inFlightSends =
            ConcurrentHashMap.newKeySet();

    /**
     * Terminal results awaiting caller-visible completion. An executor can accept a task and then
     * discard it on client shutdown, so close also delivers these results. Retain only the result,
     * never the finished send and its released payload, until the future has been completed.
     */
    private final Set<SendCompletion> pendingCompletions = ConcurrentHashMap.newKeySet();

    /**
     * Guards the per-key ordering state of async sends: the segment each one is routed to, the
     * segments being retired, and the sends held back while they are (see {@link #dispatchSend}).
     * Held only for this bookkeeping and never while calling into a segment producer, so that a v4
     * callback taking it cannot deadlock against a dispatch holding a v4 lock. Parking a send also
     * charges the client memory limit under it, which may run the limit's trigger inline; that
     * trigger does not call back into this producer.
     */
    private final Object orderLock = new Object();

    /**
     * The async sends routed to each segment and not yet resolved. The entry of an active segment
     * stays while the segment does, so that it is not allocated and dropped as its in-flight count
     * goes 0 and back; that of a segment the layout dropped goes once it is idle or retired. Guarded
     * by {@link #orderLock}.
     */
    private final Map<Long, SegmentSends<T>> segmentSends = new HashMap<>();

    /** New async sends held, in call order, while a segment retires. Guarded by {@link #orderLock}. */
    private final ArrayDeque<PendingSend<T>> heldSends = new ArrayDeque<>();

    /**
     * Whether new async sends are held: set when a segment starts retiring, cleared once the held
     * sends have all been dispatched. Only the sends of a key that one of {@link #holdScopes} owns
     * are held. Guarded by {@link #orderLock}.
     */
    private boolean holdingSends;

    /**
     * The segments that started retiring since {@link #holdingSends} was last set, each with the
     * layout it was active in: a new send is held when its key routes to one of them in that layout,
     * which are the keys whose earlier sends may still be re-sent. Kept until the hold clears, so
     * that a key's new sends keep queueing behind its held ones. Guarded by {@link #orderLock}.
     */
    private final List<HoldScope> holdScopes = new ArrayList<>();

    /**
     * Whether a send had a sequence ID set by the application. From then on the order of all sends is
     * kept across layout changes, not only that of the sends of a key. Set under {@link #orderLock}.
     */
    private volatile boolean sequenceIdsSet;

    /**
     * The sends up to this position in {@link PendingSend#order call order} are not handed to a segment
     * producer any more, because one of them, or an earlier one, failed with {@link #failedUpToCause}:
     * see {@link #failWithWaitingSends}. Guarded by {@link #orderLock}.
     */
    private long failedUpTo = -1;
    private Throwable failedUpToCause;

    /**
     * If the application sets sequence IDs, the sends that no segment producer has: held, parked, being released,
     * in a queue, or being built. They all fail together: see {@link #failWithWaitingSends}. Guarded by
     * {@link #orderLock}.
     */
    private final UnsentSends<T> unsent = new UnsentSends<>();

    /** How many sends were parked and held since the hold was set, for logging. Guarded by {@link #orderLock}. */
    private int parkedInHold;
    private int heldInHold;

    /**
     * How many layouts were applied. {@link #releaseSends} stops dispatching a batch when it changes:
     * the sends left in the batch would be routed by the new layout, possibly to the successors of a
     * segment that earlier sends of the batch went to, and overtake them there. Guarded by
     * {@link #orderLock}.
     */
    private long layoutChanges;

    /** Call order of the async sends, by which the sends of a retired segment are re-sent. */
    private final AtomicLong sendOrder = new AtomicLong();

    /** Serializes {@link #releaseSends}, so that released sends are dispatched in order. */
    private final Object releaseLock = new Object();
    private final AtomicBoolean releaseScheduled = new AtomicBoolean();

    // Current active segments (volatile for visibility across threads)
    private volatile List<ActiveSegment> activeSegments = List.of();
    /** The IDs of {@link #activeSegments}. Guarded by {@link #orderLock}. */
    private Set<Long> activeSegmentIds = Set.of();

    /** The result of {@link #eagerAttachInitialAsync}. Closing fails it: the wait for a segment may never end. */
    private final CompletableFuture<Void> initialAttachment = new CompletableFuture<>();

    private volatile boolean closed = false;
    /** Completes once {@link #closeAsync} is done; set by its first call. */
    private final AtomicReference<CompletableFuture<Void>> closeFuture = new AtomicReference<>();
    private final AsyncProducerV5<T> asyncView;

    ScalableTopicProducer(PulsarClientV5 client,
                          Schema<T> v5Schema,
                          ProducerConfigurationData producerConf,
                          DagWatchClient dagWatch,
                          ClientSegmentLayout initialLayout) {
        this.client = client;
        this.v5Schema = v5Schema;
        this.v4Schema = SchemaAdapter.toV4(v5Schema);
        this.producerConf = producerConf;
        this.sendTimeoutNanos = TimeUnit.MILLISECONDS.toNanos(producerConf.getSendTimeoutMs());
        this.dagWatch = dagWatch;
        // ProducerBuilderV5 sets Murmur3_32Hash unless the application opted in to JavaStringHash,
        // which is the default of a plain ProducerConfigurationData
        this.router = new SegmentRouter(producerConf.getHashingScheme());
        this.topicName = dagWatch.topicName().toString();
        this.log = LOG.with().attr("topic", topicName).build();
        this.memoryLimit = client.v4Client().getMemoryLimitController();
        this.dispatchExecutor = client.v4Client().getInternalExecutorService();
        this.eventLoopGroup = client.v4Client().eventLoopGroup();
        this.completionExecutor = client.v4Client().externalExecutorProvider().getExecutor();
        this.asyncView = new AsyncProducerV5<>(this);

        // Initialize with the current layout, then register for the layouts after it
        applyLayout(initialLayout);
        dagWatch.setListener(this);
    }

    @Override
    public String topic() {
        return topicName;
    }

    @Override
    public String producerName() {
        return producerConf.getProducerName();
    }

    @Override
    public MessageBuilder<T> newMessage() {
        return new MessageBuilderV5<>(this);
    }

    @Override
    public long lastSequenceId() {
        // Reflect the configured initialSequenceId even before any segment producer has
        // been created (segment producers are spun up lazily on first send), so a caller
        // that sets initialSequenceId(N) and immediately reads lastSequenceId() sees N.
        long max = producerConf.getInitialSequenceId() == null
                ? -1L : producerConf.getInitialSequenceId();
        // In the order in which a dropped producer goes through them, so that it isn't missed.
        max = Math.max(max, lastSequenceId(segmentProducers.values()));
        max = Math.max(max, lastSequenceId(closingSegmentProducers));
        return Math.max(max, closedLastSequenceId.get());
    }

    private long lastSequenceId(Collection<SegmentProducerFuture<T>> producers) {
        long max = -1;
        for (var future : producers) {
            // Best-effort: only consult producers that have finished initializing.
            if (future.isDone() && !future.isCompletedExceptionally()) {
                max = Math.max(max, future.join().getLastSequenceId());
            }
        }
        return max;
    }

    @Override
    public AsyncProducer<T> async() {
        return asyncView;
    }

    @Override
    public void close() throws PulsarClientException {
        try {
            closeAsync().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Close interrupted", e);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof PulsarClientException pce) {
                throw pce;
            }
            throw new PulsarClientException(cause);
        }
    }

    /**
     * One message on its way to a segment producer, together with what the client memory limit
     * was charged for it. The payload share is charged from admission until the message is handed
     * to the v4 producer, which accounts for the payload from then on; the
     * {@link #PER_MESSAGE_OVERHEAD_BYTES} share is charged until the send completes.
     */
    private static final class PendingSend<V> {
        final String key;
        final V value;
        /** The value encoded on the caller's thread; null when the v4 producer must encode it. */
        final EncodeData encoded;
        final int payloadSize;
        final Map<String, String> properties;
        final Instant eventTime;
        final Long sequenceId;
        final Duration deliverAfter;
        final Instant deliverAt;
        final List<String> replicationClusters;
        final Transaction txn;
        /** Caller-visible for async sends; tracked by flush for both forms. */
        final CompletableFuture<MessageId> userFuture;
        /**
         * Private blocking result, completed without the user's completion executor. Keeping it
         * separate from userFuture also keeps flush continuations off the dispatch and timer threads.
         */
        final CompletableFuture<MessageId> synchronousResult;
        /**
         * Completed when an async send with a sequence ID set by the application, or in a transaction, is over:
         * it is still sent after the caller has completed {@link #userFuture}, and flush waits for that. Null
         * for others.
         */
        final CompletableFuture<MessageId> settled;
        /** The transaction that counts this send as pending, until it is settled. Set before it is dispatched. */
        TransactionV5 registeredTxn;
        /** Cancelled on every terminal path, including close and successful acknowledgement. */
        final AtomicReference<Timeout> timeout = new AtomicReference<>();
        /** The current dispatch attempt, whose queued callbacks must not retain a finished send. */
        final AtomicReference<QueuedDispatch<V>> queuedDispatch = new AtomicReference<>();
        /** Whether this layer currently holds the payload share of the reservation. */
        final AtomicBoolean payloadHeld = new AtomicBoolean(true);
        /** Whether the send has reached its terminal event and given its reservation back. */
        final AtomicBoolean finished = new AtomicBoolean();
        /**
         * Set while the dispatch link hands the message to the v4 producer. A result that arrives
         * while it is set (a failure raised inside {@code sendAsync}, or an acknowledgement that beat
         * the callback registration) is being delivered on the dispatch thread.
         */
        volatile boolean dispatching;

        // Ordering state of a send, guarded by orderLock.
        /** Position in call order, taken before the call can block. */
        final long order;
        /** One of the {@code SEND_*} states. */
        int state = SEND_UNTRACKED;
        /** The segment it is in flight to or parked on, in those states. */
        long segmentId = -1;
        /** Whether it is in {@link UnsentSends}, and its neighbours there. */
        boolean unsent;
        PendingSend<V> previousUnsent;
        PendingSend<V> nextUnsent;
        /** The initial attempt is included; retries do not reset this count on a new layout. */
        int attempts = 1;
        /** Last segment failure, surfaced on retry exhaustion or retained as a timeout's cause. */
        Throwable lastFailure;

        PendingSend(String key, V value, EncodeData encoded, int payloadSize,
                    Map<String, String> properties, Instant eventTime, Long sequenceId,
                    Duration deliverAfter, Instant deliverAt, List<String> replicationClusters,
                    Transaction txn, CompletableFuture<MessageId> userFuture, boolean synchronous,
                    long order) {
            this.key = key;
            this.value = value;
            this.encoded = encoded;
            this.payloadSize = payloadSize;
            this.properties = properties;
            this.eventTime = eventTime;
            this.sequenceId = sequenceId;
            this.deliverAfter = deliverAfter;
            this.deliverAt = deliverAt;
            this.replicationClusters = replicationClusters;
            this.txn = txn;
            this.userFuture = userFuture;
            this.synchronousResult = synchronous ? new CompletableFuture<>() : null;
            this.settled = (sequenceId != null || txn != null) && !synchronous ? new CompletableFuture<>() : null;
            this.order = order;
        }
    }

    /** A list of sends that are linked through their own fields: adding and removing one allocates nothing. */
    private static final class UnsentSends<V> {
        private PendingSend<V> first;
        private PendingSend<V> last;

        void add(PendingSend<V> send) {
            if (send.unsent) {
                return;
            }
            send.unsent = true;
            send.previousUnsent = last;
            if (last == null) {
                first = send;
            } else {
                last.nextUnsent = send;
            }
            last = send;
        }

        void remove(PendingSend<V> send) {
            if (!send.unsent) {
                return;
            }
            send.unsent = false;
            if (send.previousUnsent == null) {
                first = send.nextUnsent;
            } else {
                send.previousUnsent.nextUnsent = send.nextUnsent;
            }
            if (send.nextUnsent == null) {
                last = send.previousUnsent;
            } else {
                send.nextUnsent.previousUnsent = send.previousUnsent;
            }
            send.previousUnsent = null;
            send.nextUnsent = null;
        }

        /** Removes the first one, or returns null if there is none. */
        PendingSend<V> poll() {
            PendingSend<V> send = first;
            if (send != null) {
                remove(send);
            }
            return send;
        }

        int size() {
            int size = 0;
            for (PendingSend<V> send = first; send != null; send = send.nextUnsent) {
                size++;
            }
            return size;
        }
    }

    /** An attempt's clearable message reference and removal from a pending creation queue. */
    private static final class QueuedDispatch<V> {
        final AtomicReference<PendingSend<V>> send;
        final AtomicReference<Runnable> cancellation = new AtomicReference<>();
        /** The segment that the send is routed to. */
        final SegmentSends<V> target;

        QueuedDispatch(PendingSend<V> send, SegmentSends<V> target) {
            this.send = new AtomicReference<>(send);
            this.target = target;
        }

        PendingSend<V> take() {
            PendingSend<V> pending = send.getAndSet(null);
            cancellation.set(null);
            return pending;
        }

        void removeOnCancellation(Runnable remove) {
            cancellation.set(remove);
            // Timeout/close can have cleared the reference before its waiter was registered.
            if (send.get() == null) {
                cancel();
            }
        }

        /** Remove it from the queue; false if it was already taken from there. */
        boolean cancel() {
            boolean waiting = send.getAndSet(null) != null;
            Runnable remove = cancellation.getAndSet(null);
            if (remove != null) {
                remove.run();
            }
            return waiting;
        }
    }

    /** @param txn the transaction of the send, or null */
    private record DispatchWaiter<V>(QueuedDispatch<V> queued, TransactionV5 txn,
                                     Consumer<org.apache.pulsar.client.api.Producer<V>> dispatch,
                                     Consumer<Throwable> failure) {
    }

    /** @param settled {@link PendingSend#settled}, or null */
    private record SendCompletion(CompletableFuture<MessageId> settled, CompletableFuture<MessageId> future,
                                  MessageId messageId, Throwable failure) {
    }

    /**
     * The dispatch to one segment, guarded by dispatchLock. It stays in the map while a hand-over runs, also if the
     * segment is dropped or comes back meanwhile, so that no other one starts and close finds it. A hand-over can
     * last longer than its send, which can time out.
     */
    private static final class SegmentDispatch<V> {
        /** The last dispatch chain, or null if there was none since the segment is in the layout. */
        CompletableFuture<org.apache.pulsar.client.api.Producer<V>> chain;
        /** The queue whose head is still pending or running, if any. */
        PendingDispatch<V> pending;
        /** Whether a send is being handed over directly. A queue that is added meanwhile is drained after it. */
        boolean direct;
        /** Set by close if it waits for the direct hand-over. */
        CompletableFuture<Void> directDone;

        boolean isUnused() {
            return chain == null && pending == null && !direct;
        }
    }

    /** Guarded by dispatchLock. The head has one dispatch continuation, regardless of waiter count. */
    private static final class PendingDispatch<V> {
        final CompletableFuture<org.apache.pulsar.client.api.Producer<V>> head = new CompletableFuture<>();
        final Set<DispatchWaiter<V>> waiters = new LinkedHashSet<>();
        boolean running;
        boolean stopped;
        /** Set while the queue waits, with its first waiter in it: see {@link #pauseForRegistration}. */
        DispatchPause<V> pause;
    }

    /**
     * One wait of a queue until the segment is registered with the transaction of its first waiter. Whoever
     * takes it from {@link PendingDispatch#pause} goes on with the queue; for all others it's over.
     */
    private static final class DispatchPause<V> {
        final DispatchWaiter<V> waiter;
        final org.apache.pulsar.client.api.Producer<V> producer;

        DispatchPause(DispatchWaiter<V> waiter, org.apache.pulsar.client.api.Producer<V> producer) {
            this.waiter = waiter;
            this.producer = producer;
        }
    }

    /** Owns closing one physical producer, including a creation that completes after logical close. */
    private static final class SegmentProducerFuture<V>
            extends CompletableFuture<org.apache.pulsar.client.api.Producer<V>> {
        private final long segmentId;
        private final AtomicBoolean closing = new AtomicBoolean();
        private final CompletableFuture<Void> closed = new CompletableFuture<>();
        /**
         * Whether the producer refuses every message from now on: the topic is terminated or deleted. Guarded by
         * {@link #orderLock}.
         */
        private boolean ended;
        /** Whether a layout didn't have the segment since the producer was created. Guarded by the same lock. */
        private boolean dropped;

        SegmentProducerFuture(long segmentId) {
            this.segmentId = segmentId;
        }

        CompletableFuture<Void> closeProducer(org.apache.pulsar.client.api.Producer<V> producer) {
            if (closing.compareAndSet(false, true)) {
                CompletableFuture.completedFuture(producer).thenCompose(p -> p.closeAsync())
                        .whenComplete((__, failure) -> {
                            if (failure == null) {
                                closed.complete(null);
                            } else {
                                closed.completeExceptionally(failure);
                            }
                        });
            }
            return closed;
        }

        /** Completes when the producer is closed, whoever closes it, or fails if it couldn't be created. */
        CompletableFuture<Void> whenClosed() {
            return thenCompose(__ -> closed);
        }
    }

    /**
     * The async sends routed to one segment, guarded by {@link #orderLock}. A segment is retiring
     * once one of its sends failed because the segment is gone, or the layout dropped it while it
     * had sends: from then on no new send is routed anywhere until its in-flight sends are resolved
     * and the new layout is in, and its parked sends have been re-sent.
     */
    private static final class SegmentSends<V> {
        int inFlight;
        final List<PendingSend<V>> parked = new ArrayList<>();
        boolean retiring;
        /**
         * Whether the current layout doesn't have the segment. Only written under {@link #orderLock}, but read
         * without it for each message: one that isn't handed to the segment's producer yet doesn't go there.
         */
        volatile boolean dropped;
        /**
         * Whether a layout has dropped the segment while it was retiring. Not reset if the segment comes back: the
         * refused messages have got a layout to be routed by. If the segment refuses them again, a new retirement
         * starts, with its own checks.
         */
        boolean replaced;
        /** Whether the warning about sends with an unknown outcome was logged. */
        boolean unknownOutcomeLogged;

        boolean isIdle() {
            return inFlight == 0 && parked.isEmpty() && !retiring;
        }
    }

    /**
     * A retiring segment, with the layout it was active in, or null if that is not known: see
     * {@link #holdScopes}.
     */
    private record HoldScope(long segmentId, List<ActiveSegment> layout) {
    }

    /**
     * Encode the value on the caller's thread, so that the memory limit can be charged the exact
     * payload size before the message is queued, and the schema's CPU work stays off the dispatch
     * thread. Left to the v4 producer for the schemas that cannot encode ahead of it: an
     * {@code AUTO_PRODUCE_BYTES} schema only learns the topic schema once the producer is connected,
     * and a key/value schema splits the value between the key and the payload. Their payload is
     * charged by the byte length when it is known.
     */
    private PendingSend<T> newPendingSend(String key, T value, Map<String, String> properties,
                                          Instant eventTime, Long sequenceId, Duration deliverAfter,
                                          Instant deliverAt, List<String> replicationClusters,
                                          Transaction txn, CompletableFuture<MessageId> userFuture,
                                          boolean synchronous) {
        long order = sendOrder.getAndIncrement();
        EncodeData encoded = null;
        int payloadSize = 0;
        if (value != null) {
            if (v4Schema instanceof AutoProduceBytesSchema || v4Schema instanceof KeyValueSchema) {
                payloadSize = value instanceof byte[] bytes ? bytes.length : 0;
            } else {
                encoded = new EncodeData(v4Schema.encode(value));
                payloadSize = encoded.data().length;
            }
        }
        return new PendingSend<>(key, value, encoded, payloadSize, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn, userFuture, synchronous, order);
    }

    /**
     * Charge the client memory limit for a send, on the caller's thread and before the message is
     * queued anywhere: this is the producer's backpressure. Blocks until there is room, or fails
     * right away with {@link PulsarClientException.MemoryBufferIsFullException} when
     * {@code blockIfQueueFull} is off.
     *
     * <p>Never parks one of the client's IO threads, whatever the setting: they deliver the
     * acknowledgements that free the memory, so a wait there could last forever. The user-visible
     * futures complete on the IO thread that received the broker's response, which is where a send
     * chained on a send lands; at the limit it fails fast instead. That check only runs once a
     * reservation has failed, so the usual path is a single reservation.
     */
    private void admit(PendingSend<T> send) throws PulsarClientException {
        long bytes = (long) send.payloadSize + PER_MESSAGE_OVERHEAD_BYTES;
        if (memoryLimit.tryReserveMemory(bytes)) {
            return;
        }
        if (!producerConf.isBlockIfQueueFull()) {
            throw new PulsarClientException.MemoryBufferIsFullException("Client memory buffer is full");
        }
        if (isEventLoopThread()) {
            throw new PulsarClientException.MemoryBufferIsFullException(
                    "Client memory buffer is full, and a send from a Pulsar IO thread cannot wait for it");
        }
        try {
            memoryLimit.reserveMemory(bytes);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new PulsarClientException("Interrupted while waiting for client memory", e);
        }
    }

    private boolean isEventLoopThread() {
        for (EventExecutor eventLoop : eventLoopGroup) {
            if (eventLoop.inEventLoop()) {
                return true;
            }
        }
        return false;
    }

    /** True once this producer or its client is closing: sends are failed rather than retried. */
    private boolean isShuttingDown() {
        return closed || client.v4Client().isClosed();
    }

    /** The v4 producer accounts for the payload from now on: drop this layer's share of it. */
    private void releasePayloadShare(PendingSend<T> send) {
        if (send.payloadHeld.compareAndSet(true, false)) {
            memoryLimit.releaseMemory(send.payloadSize);
        }
    }

    /**
     * Charge the payload again for a message this layer keeps for another attempt, after the v4
     * producer gave it back. Without blocking: the message was admitted once already.
     */
    private void reholdPayloadShare(PendingSend<T> send) {
        if (send.payloadHeld.compareAndSet(false, true)) {
            memoryLimit.forceReserveMemory(send.payloadSize);
        }
    }

    /** The send is over, one way or the other: release whatever this layer still holds for it. */
    private void releaseAll(PendingSend<T> send) {
        releasePayloadShare(send);
        memoryLimit.releaseMemory(PER_MESSAGE_OVERHEAD_BYTES);
    }

    /**
     * Send a message synchronously with routing. Called by MessageBuilderV5.
     * Returns a MessageIdV5 that includes the segment ID for ack routing.
     */
    MessageIdV5 sendInternal(
            String key, T value, Map<String, String> properties,
            Instant eventTime, Long sequenceId,
            Duration deliverAfter, Instant deliverAt,
            List<String> replicationClusters,
            Transaction txn) throws PulsarClientException {

        if (isEventLoopThread()) {
            throw new PulsarClientException("A synchronous send cannot wait on a Pulsar IO thread");
        }
        CompletableFuture<MessageId> trackedResult = new CompletableFuture<>();
        PendingSend<T> send = newPendingSend(key, value, properties, eventTime, sequenceId,
                deliverAfter, deliverAt, replicationClusters, txn, trackedResult, true);
        admit(send);
        MessageIdV5 messageId = null;
        PulsarClientException failure = null;
        try {
            startSend(send);
            messageId = (MessageIdV5) send.synchronousResult.get();
            return messageId;
        } catch (InterruptedException e) {
            failure = new PulsarClientException("Send interrupted", e);
            // Cancel any unclaimed waiter. A dispatch already handed to v4 cannot be recalled;
            // its result may be unknown to the interrupted caller.
            failWithWaitingSends(send, failure);
            Thread.currentThread().interrupt();
            throw failure;
        } catch (ExecutionException e) {
            failure = V5ExceptionMappings.toV5Exception(e);
            throw failure;
        } catch (RuntimeException e) {
            failure = V5ExceptionMappings.toV5Exception(e);
            finish(send, null, failure);
            throw failure;
        } finally {
            // Flush can attach user code to this future. Complete on the waiting caller, never on
            // the dispatch/timer thread or via an executor that client shutdown can discard.
            complete(trackedResult, messageId, failure);
        }
    }

    /**
     * True if {@code failure} signals that the target segment is gone, sealed by a split/merge or terminated by a
     * regular-to-scalable migration, so that the send should be retried once the new layout arrives.
     *
     * <p>Only the type counts, never the text: that can contain the names of the producer and the topic. The
     * segment may have stored the message of any other failure, a timeout for example, and would have a duplicate in
     * another segment. The broker reports a terminated topic with its own error code. The cause of an exception
     * doesn't count either: a plain {@code PulsarClientException} can be a failure of its own, for example of a key
     * reader that uses a closed client.
     */
    private static boolean isSegmentGoneError(Throwable failure) {
        Throwable t = FutureUtil.unwrapCompletionException(failure);
        return t instanceof org.apache.pulsar.client.api.PulsarClientException.TopicTerminatedException
                || t instanceof org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException
                || t instanceof SegmentNotActiveException;
    }

    /**
     * True if the segment's producer closed itself with the message pending, normally because the segment's topic was
     * deleted: this producer only closes one that has no message. The segment may have stored the message.
     */
    private static boolean isOutcomeUnknown(Throwable segmentGoneError) {
        return FutureUtil.unwrapCompletionException(segmentGoneError)
                instanceof org.apache.pulsar.client.api.PulsarClientException.AlreadyClosedException;
    }

    /**
     * Failure of a send routed on a layout that changed before its segment producer was created, or before the
     * message was handed to it. The segment doesn't have the message. Not a {@link PulsarClientException}, so that
     * {@link V5ExceptionMappings} gives a caller of the API a public type.
     */
    private static final class SegmentNotActiveException extends Exception {
        private static final long serialVersionUID = 1L;

        SegmentNotActiveException(long segmentId) {
            super("Segment " + segmentId + " not found in active segments");
        }
    }

    /**
     * Send a message asynchronously with routing. Called by AsyncMessageBuilderV5.
     * Returns a future of MessageIdV5 that includes the segment ID.
     *
     * <p>The message is admitted against the client memory limit here, on the caller's thread
     * (see {@link #admit}), before it is queued on the dispatch chain. The reservation follows the
     * send's own lifecycle, not the returned future: it is given back by {@link #finish} when the
     * send is acknowledged, fails, or is abandoned, whatever the caller did with the future.
     *
     * <p>The returned future is handed to the caller as-is — no identity {@code thenApply}
     * stage in between — so that {@link #flushAsync()} awaits exactly the futures the caller
     * observes. See {@link #inFlightSends}.
     */
    CompletableFuture<MessageId> sendInternalAsync(
            String key, T value, Map<String, String> properties,
            Instant eventTime, Long sequenceId,
            Duration deliverAfter, Instant deliverAt,
            List<String> replicationClusters,
            Transaction txn) {

        CompletableFuture<MessageId> userFuture = new CompletableFuture<>();
        PendingSend<T> send;
        try {
            send = newPendingSend(key, value, properties, eventTime, sequenceId,
                    deliverAfter, deliverAt, replicationClusters, txn, userFuture, false);
            admit(send);
        } catch (Exception e) {
            // Nothing was charged or queued: fail right here, on the caller's thread.
            userFuture.completeExceptionally(e);
            return userFuture;
        }
        startSend(send);
        return userFuture;
    }

    /** Shared lifecycle; synchronous results never wait for a user completion executor. */
    private void startSend(PendingSend<T> send) {
        CompletableFuture<MessageId> result = send.userFuture;
        inFlightSends.add(result);
        // Tracked until the caller-visible future is done, whichever side completes it. Registered
        // before the future is handed out, so it runs after the caller's own continuations.
        result.whenComplete((__, ___) -> inFlightSends.remove(result));
        CompletableFuture<MessageId> settled = send.settled;
        if (settled != null) {
            // Only this producer completes it, and then removes it.
            inFlightSends.add(settled);
        }
        if (send.txn != null && !registerWithTransaction(send)) {
            return;
        }
        scheduleSendTimeout(send);
        dispatchSend(send, NOT_RELEASED);
    }

    /** From here on, a commit waits for the send, wherever it waits itself; fails the send if that's too late. */
    private boolean registerWithTransaction(PendingSend<T> send) {
        Exception failure;
        try {
            TransactionV5 txn = TransactionV5.of(send.txn);
            if (txn.registerSend()) {
                send.registeredTxn = txn;
                return true;
            }
            failure = txn.notOpen();
        } catch (IllegalArgumentException e) {
            failure = e;
        }
        // Alone: no segment has the message, and those that wait can be the ones that the commit waits for.
        finish(send, null, failure);
        return false;
    }

    /**
     * One timer for the logical send: neither a layout change nor a retry restarts its timeout.
     * It starts once the send has been admitted against the client memory limit, as the v4
     * producer's timeout starts when its op is created, so the time a caller spends blocked on the
     * limit ({@link #admit}) does not count against it.
     */
    private void scheduleSendTimeout(PendingSend<T> send) {
        if (sendTimeoutNanos == 0 || isShuttingDown()) {
            return;
        }
        try {
            Timeout timeout = client.v4Client().timer().newTimeout(__ -> expireSend(send),
                    sendTimeoutNanos, TimeUnit.NANOSECONDS);
            send.timeout.set(timeout);
            // A concurrent close or a very short timeout can finish before the handle is installed.
            if (send.finished.get() && send.timeout.compareAndSet(timeout, null)) {
                timeout.cancel();
            }
        } catch (RuntimeException e) {
            finish(send, null, isShuttingDown()
                    ? new PulsarClientException.AlreadyClosedException("Producer already closed") : e);
        }
    }

    private void expireSend(PendingSend<T> send) {
        if (isShuttingDown()) {
            finish(send, null, new PulsarClientException.AlreadyClosedException("Producer already closed"));
            return;
        }
        PulsarClientException.TimeoutException failure = new PulsarClientException.TimeoutException(
                "Send timed out after " + producerConf.getSendTimeoutMs() + " ms");
        synchronized (orderLock) {
            if (send.lastFailure != null) {
                failure.initCause(send.lastFailure);
            }
        }
        failWithWaitingSends(send, failure);
    }

    /**
     * Fail a send whose message may be stored if it is sent again. If the application sets sequence IDs,
     * all other sends that no segment producer has yet fail with it, as a v4 producer fails all its
     * pending sends when one times out. Otherwise a higher ID is likely to be stored first, and the failed
     * message is dropped as a duplicate when the application sends it again.
     *
     * <p>A send that a segment producer has can still succeed, but isn't re-sent if its segment is gone.
     * A send that is still in its call, and was not dispatched yet, is found by its order in
     * {@link #dispatchSend}. It fails alone: the ones called since then overlap with its call, so they have no
     * defined order, and threads that share the producer must not go on failing each other.
     *
     * <p>This is a best effort, as in v4. It misses a send that another thread hands to its segment producer
     * at this moment, and one that the application calls before it has seen the failure. A blocking send throws at
     * once, while the results of the asynchronous sends that fail with it can still wait for the executor.
     */
    private void failWithWaitingSends(PendingSend<T> send, Throwable failure) {
        for (var failedSend : claimWithWaitingSends(send, failure)) {
            settle(failedSend, null, failure);
        }
    }

    /**
     * The first part of {@link #failWithWaitingSends}: take over failing these sends, and keep the others
     * called so far from their segment producers.
     *
     * @return the sends to {@link #settle}, in call order, or none if {@code send} was already finished
     */
    private List<PendingSend<T>> claimWithWaitingSends(PendingSend<T> send, Throwable failure) {
        List<PendingSend<T>> failed = new ArrayList<>();
        synchronized (orderLock) {
            // Claimed together with moving the limit: a dispatch that skips this send because it is
            // finished must find the sends behind it failed too. If its result came first, none fails.
            if (!send.finished.compareAndSet(false, true)) {
                return failed;
            }
            failed.add(send);
            if (!sequenceIdsSet) {
                return failed;
            }
            failedUpTo = sendOrder.get() - 1;
            failedUpToCause = failure;
            for (var waiting = unsent.poll(); waiting != null; waiting = unsent.poll()) {
                if (waiting.finished.compareAndSet(false, true)) {
                    failed.add(waiting);
                }
            }
        }
        // In call order, whatever the caller does when the first one completes.
        failed.sort(CALL_ORDER);
        return failed;
    }

    /**
     * Whether a segment producer refused a send for a reason that is permanent for the message itself: no
     * other send fails with it, as it can't be stored when it is sent again. That is only known of a message
     * that is too large, as long as the broker's size limit stays the same. With batching, the same exception
     * fails a batch whose messages can each be small enough. Other refusals can depend on the time, the
     * topic's schemas and policies, or a key provider.
     */
    private boolean isMessageRejected(Throwable failure) {
        return !producerConf.isBatchingEnabled() && FutureUtil.unwrapCompletionException(failure)
                instanceof org.apache.pulsar.client.api.PulsarClientException.InvalidMessageException;
    }

    /**
     * Route a send and append it to its segment's dispatch chain, keeping per-key order
     * across layout changes.
     *
     * <p>When a segment is sealed by a split/merge, or terminated by a regular-to-scalable
     * migration, the sends still pending on it fail and must be re-sent to its successors. Newer
     * sends for the same keys must not reach the successors before them. So once a segment is gone
     * it retires: its failed sends are parked rather than retried one by one, and new sends of the
     * keys it owned are held, in call order, instead of routed. When the new layout is in and the
     * segment has no send in flight any more, {@link #releaseSends} re-sends the parked sends in call
     * order and then the held ones. Routing and the retirement state change together under
     * {@link #orderLock}, so a send of such a key either goes to the old segment and is parked if it
     * fails there, or is held. Sends of other keys, and sends without a key, which have no order to
     * keep, are routed as usual meanwhile.
     *
     * <p>Once the application has set a sequence ID, the sends of every key are held, and none is
     * released before all segments have retired: any of them can end up in the same segment, which
     * wants their IDs in order.
     *
     * @param releasedAt {@link #NOT_RELEASED} for a send from the caller, which is held while new
     *                   sends are held; for a send {@link #releaseSends} dispatches, the
     *                   {@link #layoutChanges} count its batch was taken at: such a send is routed
     *                   even while new sends are held, unless a new layout was applied since
     * @return false if a released send was not dispatched because a new layout was applied
     */
    private boolean dispatchSend(PendingSend<T> send, long releasedAt) {
        if (abandonIfDone(send)) {
            return true;
        }
        long segmentId;
        SegmentSends<T> routedTo = null;
        Throwable failure = null;
        boolean alone = false;
        synchronized (orderLock) {
            if (send.finished.get()) {
                return true;
            }
            if (send.sequenceId != null) {
                sequenceIdsSet = true;
            }
            // Checked under the lock: closeAsync fails the held sends under it after closing.
            if (isShuttingDown()) {
                failure = new PulsarClientException.AlreadyClosedException("Producer already closed");
                segmentId = -1;
            } else if (sequenceIdsSet && send.order <= failedUpTo) {
                failure = failedUpToCause;
                alone = true;
                segmentId = -1;
            } else if (releasedAt == NOT_RELEASED && holdingSends && isHeldKey(send.key)) {
                send.state = SEND_HELD;
                heldSends.add(send);
                heldInHold++;
                sendsParkedOrHeld.incrementAndGet();
                addUnsent(send);
                return true;
            } else if (releasedAt != NOT_RELEASED && releasedAt != layoutChanges) {
                return false;
            } else {
                try {
                    segmentId = routeMessage(send);
                    routedTo = segmentSends.computeIfAbsent(segmentId, __ -> new SegmentSends<>());
                    routedTo.inFlight++;
                    send.state = SEND_IN_FLIGHT;
                    send.segmentId = segmentId;
                    addUnsent(send);
                } catch (Exception e) {
                    failure = e;
                    segmentId = -1;
                }
            }
        }
        if (alone) {
            finish(send, null, failure);
            return true;
        }
        if (failure != null) {
            failWithWaitingSends(send, failure);
            return true;
        }
        final long routedSegmentId = segmentId;
        final SegmentSends<T> target = routedTo;

        if (send.registeredTxn == null) {
            var producer = claimDirectDispatch(routedSegmentId, target);
            if (producer != null) {
                dispatchDirectly(send, target, routedSegmentId, producer);
                return true;
            }
        }

        // A segment producer can wait indefinitely for exclusive access. Its dispatch chain must
        // retain only this clearable reference, not the send and its payload after timeout/close.
        QueuedDispatch<T> queued = new QueuedDispatch<>(send, target);
        send.queuedDispatch.set(queued);
        if (send.finished.get()) {
            queued.cancel();
            send.queuedDispatch.compareAndSet(queued, null);
            return true;
        }
        if (queuedDispatchHook != null) {
            queuedDispatchHook.accept(queued.send);
        }
        appendToDispatchChain(routedSegmentId, queued, send.registeredTxn,
                producer -> {
                    PendingSend<T> queuedSend = queued.take();
                    if (queuedSend == null) {
                        return;
                    }
                    queuedSend.queuedDispatch.compareAndSet(queued, null);
                    handOver(queuedSend, target, routedSegmentId, producer);
                },
                // Failure while (re)creating the per-segment producer — e.g. the partition was
                // terminated by a migration between routing and creation.
                createEx -> {
                    PendingSend<T> queuedSend = queued.take();
                    if (queuedSend != null) {
                        queuedSend.queuedDispatch.compareAndSet(queued, null);
                        onSendFailure(queuedSend, routedSegmentId, createEx, false);
                    }
                });
        return true;
    }

    /** Match blocking send's immediate flush even when batching is on. If it fails, the send still gets its result. */
    private void flushSynchronousSend(org.apache.pulsar.client.api.Producer<T> producer, long segmentId) {
        try {
            producer.flushAsync();
        } catch (Throwable e) {
            log.warn().attr("segmentId", segmentId).exception(e)
                    .log("Failed to flush after a synchronous send. The producer continues waiting for its result, and"
                            + " the normal batching mechanism can still send the message");
        }
    }

    /**
     * Take over the dispatch to a segment to hand over one send without a queue: possible if the segment's producer
     * is ready and nothing else is being handed over or waits. Until {@link #endDirectDispatch}, other sends to the
     * segment wait in a queue.
     *
     * @return the segment's producer, or null if the send has to go through the queue
     */
    private org.apache.pulsar.client.api.Producer<T> claimDirectDispatch(long segmentId, SegmentSends<T> target) {
        var creation = segmentProducers.get(segmentId);
        if (creation == null || !creation.isDone() || creation.isCompletedExceptionally() || target.dropped) {
            return null;
        }
        synchronized (dispatchLock) {
            SegmentDispatch<T> dispatch = segmentDispatches.get(segmentId);
            // Without a chain, no send was handed over yet: the queue does that on the dispatch executor.
            if (closed || dispatch == null || dispatch.direct || dispatch.pending != null || dispatch.chain == null
                    || dispatch.chain.isCompletedExceptionally()) {
                return null;
            }
            dispatch.direct = true;
        }
        return creation.join();
    }

    private void dispatchDirectly(PendingSend<T> send, SegmentSends<T> target, long segmentId,
                                  org.apache.pulsar.client.api.Producer<T> producer) {
        try {
            if (queuedDispatchHook != null) {
                queuedDispatchHook.accept(new AtomicReference<>());
            }
            handOver(send, target, segmentId, producer);
        } catch (Throwable failure) {
            // handOver() has failed the send if nothing else had it.
            log.error().attr("segmentId", segmentId).exception(failure)
                    .log("Unexpected failure while handing over a message");
        } finally {
            endDirectDispatch(segmentId, producer);
        }
    }

    /** End a direct hand-over, and go on with the sends that were queued meanwhile. */
    private void endDirectDispatch(long segmentId, org.apache.pulsar.client.api.Producer<T> producer) {
        PendingDispatch<T> pending;
        CompletableFuture<Void> done;
        synchronized (dispatchLock) {
            SegmentDispatch<T> dispatch = segmentDispatches.get(segmentId);
            dispatch.direct = false;
            pending = dispatch.pending;
            done = dispatch.directDone;
            if (dispatch.isUnused()) {
                segmentDispatches.remove(segmentId);
            }
        }
        if (done != null) {
            done.complete(null);
        }
        if (pending != null) {
            continueDispatch(segmentId, pending, producer);
        }
    }

    /**
     * Hand a send to the segment's producer, unless it is over or can't go there any more. Called by the one who
     * dispatches to the segment, without a lock.
     */
    private void handOver(PendingSend<T> send, SegmentSends<T> target, long segmentId,
                          org.apache.pulsar.client.api.Producer<T> producer) {
        // Until the message is handed over or parked, nothing else ends this send: an error has to fail it. After that
        // it can belong to this segment's producer or to a successor segment, and must not fail here.
        boolean owned = true;
        try {
            if (abandonIfDone(send)) {
                return;
            }
            if (send.registeredTxn != null && failIfNotRegistered(send, producer)) {
                return;
            }
            send.dispatching = true;
            var message = buildV4Message(producer, send);
            // Last, as building the message can run user code and take a while.
            if (!claimForSegment(send)) {
                return;
            }
            if (target.dropped) {
                owned = false;
                onSendFailure(send, segmentId, new SegmentNotActiveException(segmentId), false);
                return;
            }
            if (isShuttingDown()) {
                finish(send, null,
                        new PulsarClientException.AlreadyClosedException("Producer already closed"));
                return;
            }
            // This thread has claimed the dispatch. Do not serialize v4/user/crypto code with finish:
            // timeout must not wait for the handoff to return. If it ends the send now, an already
            // claimed handoff cannot be recalled.
            CompletableFuture<org.apache.pulsar.client.api.MessageId> ackFuture = send.registeredTxn == null
                    ? message.sendAsync() : ((TypedMessageBuilderImpl<T>) message).sendWithRegisteredTopicAsync();
            owned = false;
            if (afterV4EnqueueHook != null) {
                afterV4EnqueueHook.accept(ackFuture);
            }
            boolean pending = !ackFuture.isDone();
            if (pending) {
                // Handed over: the v4 producer accounts for the payload from here on. A
                // send whose result is already in keeps its share until finish().
                releasePayloadShare(send);
            }
            ackFuture.whenComplete((v4MsgId, ex) -> {
                if (ex == null) {
                    finish(send, new MessageIdV5(v4MsgId, segmentId), null);
                } else {
                    // Failure from the v4 send (e.g. the segment sealed mid-flight).
                    boolean ended = isSegmentGoneError(ex) && producerEnded(segmentId, producer);
                    onSendFailure(send, segmentId, ex, isMessageRejected(ex));
                    if (ended) {
                        // The send can have timed out before, and nothing else might follow.
                        closeIfRetired(segmentId);
                    }
                }
            });
            if (pending && send.synchronousResult != null) {
                flushSynchronousSend(producer, segmentId);
            }
        } catch (Throwable e) {
            if (!owned) {
                throw e;
            }
            failHandOver(send, segmentId, e);
        } finally {
            send.dispatching = false;
        }
    }

    /**
     * Fail a send if its segment couldn't be registered with its transaction. That says nothing about the segment
     * or its producer: the sends behind it go on.
     */
    private boolean failIfNotRegistered(PendingSend<T> send, org.apache.pulsar.client.api.Producer<T> producer) {
        CompletableFuture<Void> registration = send.registeredTxn.doneRegistration(producer.getTopic());
        if (registration == null || !registration.isCompletedExceptionally()) {
            return false;
        }
        registration.whenComplete((__, failure) -> {
            failWithWaitingSends(send, failure);
        });
        return true;
    }

    /**
     * Fail a send whose message couldn't be built or handed to the segment's producer. An {@code Error} too, such as
     * a stack overflow while the v4 producer checks the bytes of an {@code AUTO_PRODUCE_BYTES} schema: nothing else
     * has the send any more to fail it. The segment stays usable for the sends behind it.
     */
    private void failHandOver(PendingSend<T> send, long segmentId, Throwable failure) {
        onSendFailure(send, segmentId, failure, isMessageRejected(failure));
    }

    /** Called under {@link #orderLock}. */
    private void addUnsent(PendingSend<T> send) {
        if (sequenceIdsSet) {
            unsent.add(send);
        }
    }

    /**
     * Whether a send goes to its segment producer now, so that it doesn't fail with others any more; false if it is
     * finished. Checked under {@link #orderLock}, so that a send behind one that has just failed isn't handed over.
     */
    private boolean claimForSegment(PendingSend<T> send) {
        if (!sequenceIdsSet) {
            return !send.finished.get();
        }
        synchronized (orderLock) {
            unsent.remove(send);
            return !send.finished.get();
        }
    }

    /**
     * A send failed on {@code segmentId}. If the segment is gone (a split/merge seal or a
     * migration termination) and attempts remain, park it and retire the segment, to be
     * re-sent in call order by {@link #releaseSends}; otherwise fail the user-visible future. No new
     * layout is coming once this producer or its client is closing, so their sends fail right away.
     * Covers both the v4 send failure and the per-segment producer-creation failure.
     *
     * @param messageRejected whether the segment's producer refused the message itself
     */
    private void onSendFailure(PendingSend<T> send, long segmentId, Throwable ex, boolean messageRejected) {
        if (!isSegmentGoneError(ex)) {
            if (messageRejected) {
                finish(send, null, ex);
            } else {
                failWithWaitingSends(send, ex);
            }
            return;
        }
        boolean parked = false;
        Throwable failure = ex;
        SegmentSends<T> startedRetiring = null;
        boolean shuttingDown;
        SegmentProducerFuture<T> retired = null;
        int unknownOutcomes = 0;
        synchronized (orderLock) {
            if (send.finished.get() || send.state != SEND_IN_FLIGHT || send.segmentId != segmentId) {
                // Already given up on: finish() untracked it.
                return;
            }
            // Checked under the lock, together with parking: failWaitingSends drains under it once
            // closing is visible, and a send parked after that would wait for a layout that never
            // comes. No new layout is coming once this producer or its client is closing.
            shuttingDown = isShuttingDown();
            if (!shuttingDown) {
                SegmentSends<T> sends = segmentSends.get(segmentId);
                send.lastFailure = ex;
                if (!sends.unknownOutcomeLogged && isOutcomeUnknown(ex)) {
                    sends.unknownOutcomeLogged = true;
                    unknownOutcomes = sends.inFlight;
                }
                if (sequenceIdsSet && send.order <= failedUpTo) {
                    failure = failedUpToCause;
                } else if (send.attempts < SEND_RETRY_MAX_ATTEMPTS) {
                    sends.inFlight--;
                    send.attempts++;
                    send.state = SEND_PARKED;
                    sends.parked.add(send);
                    addUnsent(send);
                    // The message stays with this layer until it is re-sent.
                    reholdPayloadShare(send);
                    parkedInHold++;
                    sendsParkedOrHeld.incrementAndGet();
                    parked = true;
                    // Before the parked sends can be re-sent.
                    retired = removeIfRetired(segmentId);
                }
                // One that isn't parked stays in flight until it has failed below: the segment must not
                // retire, and release the sends behind it, before that.
                if (!sends.retiring) {
                    // The layout still has the segment: a layout that dropped it while this send
                    // was in flight would have started its retirement.
                    startRetiring(segmentId, sends, activeSegments);
                    startedRetiring = sends;
                }
            }
        }
        if (shuttingDown) {
            finish(send, null, ex);
            // Closing the client does not close this producer: fail what waits for a layout here.
            failWaitingSends();
            return;
        }
        if (unknownOutcomes > 0) {
            log.warn().attr("segmentId", segmentId).attr("sendsInFlight", unknownOutcomes)
                    .log("The producer of a segment closed, probably because the segment was deleted. It's unknown"
                            + " whether the segment stored the messages in flight: sending them again to the segments"
                            + " that replace it, which can duplicate them");
        }
        if (retired != null) {
            closeRetired(retired);
        }
        if (parked) {
            log.debug().attr("segmentId", segmentId).attr("attempt", send.attempts)
                    .log("Target segment gone, re-sending in order after layout update");
        } else {
            failWithWaitingSends(send, failure);
        }
        if (startedRetiring != null) {
            scheduleRetirementCheck(segmentId, startedRetiring, 1);
        }
        scheduleRelease();
    }

    private void scheduleRelease() {
        if (!releaseScheduled.compareAndSet(false, true)) {
            return;
        }
        try {
            dispatchExecutor.execute(this::releaseSends);
        } catch (RejectedExecutionException e) {
            // The client is closing and its executors are gone: nothing will release the waiting sends.
            releaseScheduled.set(false);
            failWaitingSends();
        }
    }

    /**
     * No new layout is coming once this producer or its client is closing: fail the sends waiting
     * for one, parked or held. Closing the client does not close this producer, so besides
     * {@link #closeAsync}, every path that finds the client closing calls this. Idempotent. The sends
     * still in flight fail as their segment producers close.
     */
    private void failWaitingSends() {
        List<PendingSend<T>> waiting = new ArrayList<>();
        synchronized (orderLock) {
            waiting.addAll(heldSends);
            heldSends.clear();
            for (var sends : segmentSends.values()) {
                waiting.addAll(sends.parked);
                sends.parked.clear();
            }
            for (var send : waiting) {
                send.state = SEND_UNTRACKED;
                send.segmentId = -1;
            }
            clearHold();
        }
        for (var send : waiting) {
            finish(send, null, new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
    }

    /**
     * Re-send the parked sends of the segments that have retired, in call order, and once no
     * segment is retiring any more, the held sends. If the application sets sequence IDs, the parked
     * sends wait for that too, and leave together with the held ones, all in call order. A segment has
     * retired when none of its sends is in flight and the layout has dropped it, or all its parked
     * sends have ended. Runs on the dispatch executor, one at a time, and dispatches outside
     * {@link #orderLock}: a send failing right away re-enters it.
     *
     * <p>A batch stops when a new layout is applied while it is dispatched: the rest of the batch
     * would be routed by it, possibly to the successors of a segment its first sends went to. The
     * rest goes back to the head of the held sends: it is older than all of them, and newer than what
     * was dispatched. A send of the batch failing on a segment that is gone while the layout stays
     * does not stop it: the rest goes to the same segments, where any that fail are parked too and
     * re-sent in call order.
     */
    private void releaseSends() {
        synchronized (releaseLock) {
            releaseScheduled.set(false);
            if (isShuttingDown()) {
                failWaitingSends();
                return;
            }
            while (true) {
                List<PendingSend<T>> batch = new ArrayList<>();
                long batchLayout;
                boolean parkedBatch;
                synchronized (orderLock) {
                    if (!holdingSends) {
                        return;
                    }
                    batchLayout = layoutChanges;
                    if (sequenceIdsSet && segmentSends.entrySet().stream()
                            .anyMatch(entry -> entry.getValue().retiring && !hasRetired(entry.getValue()))) {
                        return;
                    }
                    boolean retiring = false;
                    var it = segmentSends.entrySet().iterator();
                    while (it.hasNext()) {
                        var entry = it.next();
                        SegmentSends<T> sends = entry.getValue();
                        if (!sends.retiring) {
                            continue;
                        }
                        if (hasRetired(sends)) {
                            batch.addAll(sends.parked);
                            // A message that still waits for its registration can refer to this object for long.
                            sends.parked.clear();
                            it.remove();
                        } else {
                            retiring = true;
                        }
                    }
                    parkedBatch = !batch.isEmpty();
                    if (parkedBatch && sequenceIdsSet) {
                        // Every segment has retired: the held ones go with them.
                        batch.addAll(heldSends);
                        heldSends.clear();
                    }
                    if (!parkedBatch) {
                        if (retiring) {
                            return;
                        }
                        if (heldSends.isEmpty()) {
                            clearHold();
                            return;
                        }
                        batch.addAll(heldSends);
                        heldSends.clear();
                    }
                    for (var send : batch) {
                        send.state = SEND_UNTRACKED;
                        send.segmentId = -1;
                    }
                }
                // Retired segments of a merge interleave: restore the call order. The order of a send is
                // set before it is dispatched and never changes.
                batch.sort(CALL_ORDER);
                for (int i = 0; i < batch.size(); i++) {
                    if (!dispatchSend(batch.get(i), batchLayout)) {
                        boolean closing;
                        synchronized (orderLock) {
                            // failWaitingSends fails the held sends under the lock after closing.
                            closing = isShuttingDown();
                            if (!closing) {
                                for (int j = batch.size() - 1; j >= i; j--) {
                                    var send = batch.get(j);
                                    if (!send.finished.get()) {
                                        send.state = SEND_HELD;
                                        heldSends.addFirst(send);
                                    }
                                }
                            }
                        }
                        if (closing) {
                            for (int j = i; j < batch.size(); j++) {
                                finish(batch.get(j), null,
                                        new PulsarClientException.AlreadyClosedException("Producer already closed"));
                            }
                            failWaitingSends();
                            return;
                        }
                        break;
                    }
                }
            }
        }
    }

    /** Whether a retiring segment is done: see {@link #releaseSends}. Called under {@link #orderLock}. */
    private static boolean hasRetired(SegmentSends<?> sends) {
        return sends.inFlight == 0 && (sends.replaced || sends.parked.isEmpty());
    }

    /**
     * Bound waiting for a layout independently of the logical send timeout. In particular, zero
     * disables that timeout, not segment-gone retry exhaustion. Each check is bounded and the last
     * underlying segment error is retained. The JDK delayed executor also runs after client shutdown,
     * unlike tasks queued on a client executor that shutdownNow can discard.
     */
    private void scheduleRetirementCheck(long segmentId, SegmentSends<T> retiring, int check) {
        CompletableFuture.delayedExecutor(Math.min(100L * check, SEND_RETRY_MAX_BACKOFF_MS),
                        TimeUnit.MILLISECONDS)
                .execute(() -> checkRetirement(segmentId, retiring, check));
    }

    @VisibleForTesting
    void checkRetirement(long segmentId, int check) {
        SegmentSends<T> retiring;
        synchronized (orderLock) {
            retiring = segmentSends.get(segmentId);
        }
        if (retiring != null) {
            checkRetirement(segmentId, retiring, check);
        }
    }

    private void checkRetirement(long segmentId, SegmentSends<T> retiring, int check) {
        if (isShuttingDown()) {
            failWaitingSends();
            return;
        }
        List<PendingSend<T>> expired = List.of();
        PendingSend<T> first = null;
        boolean recheck = false;
        synchronized (orderLock) {
            // A send's deadline may end an earlier retirement while the same stale segment is
            // still active. Its old checks must not shorten a later send's recovery budget.
            if (segmentSends.get(segmentId) != retiring || !retiring.retiring || retiring.replaced) {
                return;
            }
            if (check < SEND_RETRY_MAX_ATTEMPTS || retiring.inFlight > 0) {
                recheck = true;
            } else if (sequenceIdsSet && !retiring.parked.isEmpty()) {
                first = retiring.parked.get(0);
            } else {
                expired = new ArrayList<>(retiring.parked);
                retiring.parked.clear();
                for (var send : expired) {
                    send.state = SEND_UNTRACKED;
                    send.segmentId = -1;
                }
                segmentSends.remove(segmentId);
            }
        }
        if (recheck) {
            scheduleRetirementCheck(segmentId, retiring, check + 1);
            return;
        }
        if (first != null) {
            // The other parked ones are among the sends that fail with it. The segment has retired once
            // they are untracked.
            failWithWaitingSends(first, first.lastFailure);
        }
        for (var send : expired) {
            finish(send, null, send.lastFailure);
        }
        scheduleRelease();
    }

    /** Test hook: how many async sends wait to be re-sent or dispatched, parked or held. */
    @VisibleForTesting
    int waitingSendCount() {
        synchronized (orderLock) {
            int waiting = heldSends.size();
            for (var sends : segmentSends.values()) {
                waiting += sends.parked.size();
            }
            return waiting;
        }
    }

    @VisibleForTesting
    int closingSegmentProducerCount() {
        return closingSegmentProducers.size();
    }

    /** Test hook: how many sends with sequence IDs would fail with another one now. */
    @VisibleForTesting
    int unsentCount() {
        synchronized (orderLock) {
            return unsent.size();
        }
    }

    /** Test hook: how many async sends are in flight to a segment. */
    @VisibleForTesting
    int inFlightSendCount() {
        synchronized (orderLock) {
            int inFlight = 0;
            for (var sends : segmentSends.values()) {
                inFlight += sends.inFlight;
            }
            return inFlight;
        }
    }

    /**
     * Start retiring a segment, whose keys are those it owns in {@code layout}: hold the new sends
     * of those keys. Called under {@link #orderLock}.
     */
    private void startRetiring(long segmentId, SegmentSends<T> sends, List<ActiveSegment> layout) {
        sends.retiring = true;
        boolean inLayout = layout.stream().anyMatch(segment -> segment.segmentId() == segmentId);
        // Without the layout it was active in, its keys are unknown: hold the sends of every key.
        holdScopes.add(new HoldScope(segmentId, inLayout ? layout : null));
        if (!holdingSends) {
            holdingSends = true;
            log.debug().attr("segmentId", segmentId)
                    .log("Segment retiring: holding the async sends of its keys");
        }
    }

    /** Stop holding sends, once none is held or parked. Called under {@link #orderLock}. */
    private void clearHold() {
        if (holdingSends) {
            log.debug().attr("parked", parkedInHold).attr("held", heldInHold)
                    .log("Retired segments done: no longer holding async sends");
        }
        holdingSends = false;
        holdScopes.clear();
        parkedInHold = 0;
        heldInHold = 0;
    }

    /**
     * Whether a new send of {@code key} is held while sends are: whether one of {@link #holdScopes}
     * owns the key. Sends without a key have no order to keep. If the application sets sequence IDs,
     * every send is held. Called under {@link #orderLock}.
     */
    private boolean isHeldKey(String key) {
        if (sequenceIdsSet) {
            return true;
        }
        if (key == null) {
            return false;
        }
        for (var scope : holdScopes) {
            if (scope.layout() == null) {
                return true;
            }
            try {
                if (router.route(key, scope.layout()) == scope.segmentId()) {
                    return true;
                }
            } catch (IllegalStateException e) {
                // Not routable in that layout, which does not happen for a layout that was applied:
                // hold the send rather than risk its order.
                return true;
            }
        }
        return false;
    }

    @VisibleForTesting
    boolean isActive(long segmentId) {
        for (var segment : activeSegments) {
            if (segment.segmentId() == segmentId) {
                return true;
            }
        }
        return false;
    }

    /** Drop a finished async send from the ordering state. */
    private void untrack(PendingSend<T> send) {
        boolean release = false;
        SegmentProducerFuture<T> retired = null;
        synchronized (orderLock) {
            unsent.remove(send);
            switch (send.state) {
                case SEND_IN_FLIGHT -> {
                    SegmentSends<T> sends = segmentSends.get(send.segmentId);
                    sends.inFlight--;
                    release = sends.retiring;
                    retired = removeIfRetired(send.segmentId);
                    if (sends.isIdle() && sends.dropped) {
                        segmentSends.remove(send.segmentId);
                    }
                }
                case SEND_PARKED -> {
                    SegmentSends<T> sends = segmentSends.get(send.segmentId);
                    sends.parked.remove(send);
                    release = true;
                }
                case SEND_HELD -> {
                    heldSends.remove(send);
                    release = true;
                }
                default -> {
                }
            }
            send.state = SEND_UNTRACKED;
            send.segmentId = -1;
        }
        if (retired != null) {
            closeRetired(retired);
        }
        if (release) {
            scheduleRelease();
        }
    }

    /**
     * Close the producer of a segment if no send is in flight to it and the layout has dropped the segment. The same if
     * the segment is back in the layout, but the producer has ended: the segment needs one that takes messages. If no
     * layout has dropped the segment yet, a new producer would only be refused until one does. Called
     * whenever one of these can have become true, and after a segment producer was added, as its creation can have
     * started before the layout dropped the segment.
     */
    private void closeIfRetired(long segmentId) {
        SegmentProducerFuture<T> producer;
        synchronized (orderLock) {
            producer = removeIfRetired(segmentId);
        }
        if (producer != null) {
            closeRetired(producer);
        }
    }

    /** Note that a segment's producer has ended, unless another one has replaced it already. */
    private boolean producerEnded(long segmentId, org.apache.pulsar.client.api.Producer<T> producer) {
        synchronized (orderLock) {
            var current = segmentProducers.get(segmentId);
            if (!isResult(current, producer)) {
                return false;
            }
            current.ended = true;
            return true;
        }
    }

    /**
     * Called under {@link #orderLock}, so that a send routed by a layout that has the segment again doesn't find the
     * producer.
     *
     * @return the producer to close, see {@link #closeIfRetired}, or null
     */
    private SegmentProducerFuture<T> removeIfRetired(long segmentId) {
        SegmentSends<T> sends = segmentSends.get(segmentId);
        if (sends != null && sends.inFlight > 0) {
            return null;
        }
        var producer = segmentProducers.get(segmentId);
        if (producer == null || (activeSegmentIds.contains(segmentId) && !(producer.dropped && producer.ended))) {
            return null;
        }
        closingSegmentProducers.add(producer);
        rememberUsedSequenceIds(segmentId, producer);
        segmentProducers.remove(segmentId, producer);
        return producer;
    }

    /**
     * Not closed here, but on the dispatch executor: the caller can be a callback of the same producer, which holds its
     * lock and is going through its pending messages.
     */
    private void closeRetired(SegmentProducerFuture<T> producer) {
        long segmentId = producer.segmentId;
        log.info().attr("segmentId", segmentId).log("Closing producer for sealed segment");
        // Whoever closes it: closing this producer doesn't wait for the task below.
        producer.whenClosed().whenComplete((__, ex) -> {
            closedLastSequenceId.accumulateAndGet(lastSequenceId(List.of(producer)), Math::max);
            closingSegmentProducers.remove(producer);
            // A producer whose creation failed, the segment having been sealed before it attached, has nothing
            // to close.
            if (ex != null && !producer.isCompletedExceptionally()) {
                log.warn().attr("segmentId", segmentId)
                        .exceptionMessage(ex).log("Error closing producer for segment");
            }
        });
        Runnable close = () -> producer.thenAccept(producer::closeProducer);
        try {
            dispatchExecutor.execute(close);
        } catch (RejectedExecutionException e) {
            // The client is closing. The common pool still runs.
            ForkJoinPool.commonPool().execute(close);
        }
    }

    /**
     * This layer's terminal event for a send, whatever the caller did with its future in
     * the meantime: give the reservation back first, then complete the caller's future last, so
     * that the budget is already available to whatever the caller chained on it.
     *
     * <p>The caller's continuations run where the future is completed. That is fine on the IO
     * thread that received the result, where a send from them fails fast rather than waits (see
     * {@link #admit}), and nowhere else: not on the dispatch thread, which has the next links
     * queued behind it, nor on the timer or the thread closing the producer. A result delivered
     * inside the dispatch link, whether a failure raised in {@code sendAsync} or an acknowledgement
     * that beat the callback registration, is on the dispatch thread. Those complete on
     * {@link #completionExecutor}, unless this producer or the client is closing: then they complete
     * in place, as nothing may be left queued on an executor the client is about to shut down. An
     * accepted task retains a separate completion owner so close can deliver its original result if
     * client shutdown discards the task, without repeating this send's cleanup.
     *
     * <p>A synchronous caller waits on a separate, private result, completed in place after cleanup.
     * It must not depend on a completion executor whose thread may itself be that blocking caller.
     * The waiting caller completes the tracked future before returning, keeping any flush
     * continuations off the dispatch and timer threads without relying on a queued completion.
     * A failure is delivered as the V5 exception of its error category, whichever path failed the send.
     */
    private void finish(PendingSend<T> send, MessageId messageId, Throwable sendFailure) {
        if (send.finished.compareAndSet(false, true)) {
            settle(send, messageId, sendFailure);
        }
    }

    /** The rest of {@link #finish}, for the caller that has set {@link PendingSend#finished}. */
    private void settle(PendingSend<T> send, MessageId messageId, Throwable sendFailure) {
        Timeout timeout = send.timeout.getAndSet(null);
        if (timeout != null) {
            timeout.cancel();
        }
        QueuedDispatch<T> queued = send.queuedDispatch.getAndSet(null);
        if (queued != null) {
            queued.cancel();
        }
        Throwable failure = sendFailure != null ? V5ExceptionMappings.toV5Exception(sendFailure) : null;
        untrack(send);
        releaseAll(send);
        if (send.registeredTxn != null) {
            // Before the caller's future: a commit called from its continuation must not wait for this send.
            send.registeredTxn.sendSettled(failure != null);
        }
        if (send.synchronousResult != null) {
            complete(send.synchronousResult, messageId, failure);
            return;
        }
        CompletableFuture<MessageId> result = send.userFuture;
        CompletableFuture<MessageId> settled = send.settled;
        if (settled == null && result.isDone()) {
            // Completed by the caller (cancelled, timed out): nothing left to deliver.
            return;
        }
        // With sequence IDs, all failures take the same way and so keep their order: when the application learns
        // of one, it can see that the lower IDs which failed before have failed, before it sends any of them again.
        boolean offload = send.dispatching
                || (failure != null && (send.sequenceId != null || !isEventLoopThread()));
        if (!offload || isShuttingDown()) {
            // In place: the result arrived on an IO thread, or this producer or the client is
            // closing. The client's executors are shut down with it, with shutdownNow(), which drops
            // whatever is still queued: a completion handed to the executor now could be lost and the
            // caller's future never complete. Closing the client closes this producer first, so a
            // completion queued while this producer closes could be lost the same way. Once the
            // executors are gone, the same happens below.
            complete(settled, result, messageId, failure);
            return;
        }
        SendCompletion completion = new SendCompletion(settled, result, messageId, failure);
        // Register before submission: execute() may accept a task just as close starts, and even
        // before execute() returns. Recheck closing after registration so close's snapshot cannot
        // miss a result that we then leave dependent on the executor.
        pendingCompletions.add(completion);
        if (isShuttingDown()) {
            deliverCompletion(completion);
            return;
        }
        try {
            completionExecutor.execute(() -> deliverCompletion(completion));
        } catch (RejectedExecutionException e) {
            // The client is shutting down and its executors are gone: complete in place.
            deliverCompletion(completion);
        }
    }

    private void deliverCompletion(SendCompletion completion) {
        try {
            // CompletableFuture publishes the result exactly once. Do not claim/remove our owner
            // before publication: close must be able to help a task paused immediately before it.
            complete(completion.settled(), completion.future(), completion.messageId(), completion.failure());
        } finally {
            pendingCompletions.remove(completion);
        }
    }

    /** Both get the actual result: the caller can have completed {@code future} with another one. */
    private void complete(CompletableFuture<MessageId> settled, CompletableFuture<MessageId> future,
                          MessageId messageId, Throwable failure) {
        if (settled != null) {
            complete(settled, messageId, failure);
            inFlightSends.remove(settled);
        }
        complete(future, messageId, failure);
    }

    private static void complete(CompletableFuture<MessageId> future, MessageId messageId, Throwable failure) {
        if (failure == null) {
            future.complete(messageId);
        } else {
            future.completeExceptionally(failure);
        }
    }

    /**
     * A caller that completed the future on its own (cancelled it, or timed it out) is no longer
     * waiting for the send: drop it, and give the reservation back. Not with a sequence ID set by the
     * application, which may send it again: that needs this one to be stored in its place, before the
     * later ones, as a v4 producer does. And not in a transaction, whose commit would succeed without it.
     */
    private boolean abandonIfDone(PendingSend<T> send) {
        if (send.finished.get()) {
            return true;
        }
        if (!send.userFuture.isDone() || send.sequenceId != null || send.txn != null) {
            return false;
        }
        finish(send, null, null);
        return true;
    }

    /**
     * Append a dispatch step to the per-segment removable queue. The head first waits for the
     * segment producer, then invokes each {@code dispatchOp} outside the queue lock, in call order.
     * A physical send can invoke user/crypto code, so pending steps remain removable even after
     * producer creation, without retaining a future link per expired send behind a blocked handoff.
     * If the chain itself fails (e.g., segment producer creation failed),
     * {@code onCreateFailure} is invoked so the caller can retry (when the segment
     * is merely gone) or fail the user-visible future.
     */
    private void appendToDispatchChain(long segmentId, QueuedDispatch<T> queued, TransactionV5 txn,
                                       Consumer<org.apache.pulsar.client.api.Producer<T>> dispatchOp,
                                       Consumer<Throwable> onCreateFailure) {
        PendingDispatch<T> start = null;
        CompletableFuture<org.apache.pulsar.client.api.Producer<T>> failedPrevious = null;
        boolean warmStart = false;
        boolean closing = false;
        synchronized (dispatchLock) {
            if (!closed) {
                SegmentDispatch<T> dispatch =
                        segmentDispatches.computeIfAbsent(segmentId, __ -> new SegmentDispatch<>());
                PendingDispatch<T> pending = dispatch.pending;
                if (pending == null) {
                    var previous = dispatch.chain;
                    if (previous != null && previous.isCompletedExceptionally()) {
                        failedPrevious = previous;
                    }
                    warmStart = previous != null;
                    pending = new PendingDispatch<>();
                    dispatch.pending = pending;
                    // Reserve the head before releasing the lock, so close snapshots all dispatch
                    // work. A previous head stops being the pending one only after its final physical
                    // handoff returned; a new head needs no dependency on that head's completion.
                    dispatch.chain = pending.head;
                    pendingChainHeads.add(pending);
                    PendingDispatch<T> created = pending;
                    pending.head.whenComplete((__, failure) -> {
                        pendingChainHeads.remove(created);
                        if (failure != null) {
                            failPendingDispatch(segmentId, created, failure);
                        }
                    });
                    if (dispatch.direct) {
                        // Whoever hands over directly goes on with this queue.
                        pending.running = true;
                    } else {
                        start = pending;
                    }
                }
                DispatchWaiter<T> waiter = new DispatchWaiter<>(queued, txn, dispatchOp, onCreateFailure);
                pending.waiters.add(waiter);
                PendingDispatch<T> waiting = pending;
                queued.removeOnCancellation(() -> {
                    DispatchPause<T> pause;
                    synchronized (dispatchLock) {
                        waiting.waiters.remove(waiter);
                        pause = waiting.pause;
                    }
                    if (pause != null && pause.waiter == waiter) {
                        // The waiters behind it can go on.
                        resumeDispatch(segmentId, waiting, pause);
                    }
                });
            } else {
                closing = true;
            }
        }
        if (closing) {
            onCreateFailure.accept(new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
        if (start != null) {
            if (queued.target.dropped) {
                // The layout that dropped the segment may have looked for its queue before this one was added.
                dropWaitingDispatch(segmentId, start);
            } else if (failedPrevious != null) {
                // Keep a failed chain failed.
                // This already-completed head invokes the callback outside dispatchLock.
                var next = start;
                failedPrevious.whenComplete((__, failure) -> next.head.completeExceptionally(failure));
            } else {
                startPendingDispatch(segmentId, start, warmStart);
            }
        }
    }

    private void startPendingDispatch(long segmentId, PendingDispatch<T> pending, boolean warmStart) {
        synchronized (dispatchLock) {
            if (pending.stopped || pending.head.isDone() || isShuttingDown()) {
                return;
            }
        }
        // Waiting sends live in the removable queue instead of a chain of future dependents that
        // would retain expired, uncharged nodes behind a blocked handoff.
        Consumer<org.apache.pulsar.client.api.Producer<T>> drain =
                producer -> drainDispatch(segmentId, pending, producer);
        var creation = getOrCreateSegmentProducerAsync(segmentId);
        // Preserve warm dispatch on its caller while keeping a cold creation's burst off the IO
        // thread completing it. Both paths invoke physical/user/crypto code outside dispatchLock.
        var dispatched = warmStart && creation.isDone()
                ? creation.thenAccept(drain) : creation.thenAcceptAsync(drain, dispatchExecutor);
        dispatched.exceptionally(failure -> {
            if (creation.isCompletedExceptionally()) {
                // The creation failed: evict it before the failure reaches any send, so that a send
                // issued from a failure callback creates the segment producer anew instead of
                // finding the failed one cached. The eviction in getOrCreateSegmentProducerAsync
                // may still be pending, since dependents of a future run most recent first.
                segmentProducers.remove(segmentId, creation);
                dropChain(segmentId, pending);
            }
            pending.head.completeExceptionally(failure);
            return null;
        });
    }

    /** Drain a queue where no future takes an exception: the queue must not stay behind without a drainer. */
    private void continueDispatch(long segmentId, PendingDispatch<T> pending,
                                  org.apache.pulsar.client.api.Producer<T> producer) {
        try {
            drainDispatch(segmentId, pending, producer);
        } catch (Throwable failure) {
            log.error().attr("segmentId", segmentId).exception(failure)
                    .log("Unexpected failure while going on with the messages of a segment");
            dropChain(segmentId, pending);
            pending.head.completeExceptionally(failure);
        }
    }

    /** Hand the waiters of a queue to the segment producer, in order, until none is left or the queue has to wait. */
    private void drainDispatch(long segmentId, PendingDispatch<T> pending,
                               org.apache.pulsar.client.api.Producer<T> producer) {
        synchronized (dispatchLock) {
            if (!pending.stopped && !isShuttingDown()) {
                // Close may fail an unstarted head, but must await a batch once it owns sends.
                pending.running = true;
            }
        }
        while (true) {
            DispatchWaiter<T> waiter = null;
            DispatchWaiter<T> unregistered = null;
            boolean dropped = false;
            boolean replaced = false;
            boolean closing;
            synchronized (dispatchLock) {
                if (pending.stopped) {
                    // Whoever stopped the queue fails it.
                    return;
                }
                closing = isShuttingDown() || pending.head.isCompletedExceptionally();
                if (!closing) {
                    var iterator = pending.waiters.iterator();
                    if (iterator.hasNext()) {
                        waiter = iterator.next();
                        if (waiter.queued().target.dropped) {
                            // The segment doesn't have this message or those behind it: they skip it.
                            dropped = true;
                        } else if (!isResult(segmentProducers.get(segmentId), producer)) {
                            // The segment was dropped and is back: this producer is closed or will be.
                            replaced = true;
                            pending.running = false;
                        } else if (waiter.txn() != null
                                && waiter.txn().doneRegistration(producer.getTopic()) == null) {
                            unregistered = waiter;
                        } else {
                            iterator.remove();
                        }
                    } else {
                        // The previous dispatch returned before publishing an idle queue. A new
                        // head may start now without running ahead of any physical handoff here.
                        removePending(segmentId, pending);
                    }
                }
            }
            if (closing) {
                pending.head.completeExceptionally(
                        new PulsarClientException.AlreadyClosedException("Producer already closed"));
                return;
            }
            if (waiter == null) {
                pending.head.complete(producer);
                return;
            }
            if (dropped) {
                failDroppedDispatch(segmentId, pending);
                return;
            }
            if (replaced) {
                startPendingDispatch(segmentId, pending, true);
                return;
            }
            if (unregistered != null) {
                try {
                    if (pauseForRegistration(segmentId, pending, unregistered, producer)) {
                        return;
                    }
                } catch (Throwable failure) {
                    // The registration couldn't be started. Only this message fails, the queue goes on.
                    synchronized (dispatchLock) {
                        pending.waiters.remove(unregistered);
                    }
                    unregistered.failure().accept(failure);
                }
                continue;
            }
            try {
                waiter.dispatch().accept(producer);
            } catch (Throwable failure) {
                try {
                    waiter.failure().accept(failure);
                } finally {
                    pending.head.completeExceptionally(failure);
                }
                return;
            }
        }
    }

    /** Whether the creation of a segment's current producer, null if it has none, resulted in this producer. */
    private boolean isResult(SegmentProducerFuture<T> current, org.apache.pulsar.client.api.Producer<T> producer) {
        // Whether it is done comes first: the creation of a new producer can fail at any time.
        boolean created = current != null && current.isDone() && !current.isCompletedExceptionally();
        if (currentProducerHook != null) {
            currentProducerHook.run();
        }
        return created && current.getNow(null) == producer;
    }

    /**
     * Let a queue wait until the segment is registered with the transaction of its first waiter. The v4 producer
     * would register it too, but enqueue the message only after that, and so after the ones sent behind it.
     *
     * <p>The waiter stays in the queue, and the queue isn't running, so that a timeout, close and a layout that
     * drops the segment end the wait as they do while the segment producer is being created.
     *
     * @return false if the waiter or the queue has ended meanwhile
     */
    private boolean pauseForRegistration(long segmentId, PendingDispatch<T> pending, DispatchWaiter<T> waiter,
                                         org.apache.pulsar.client.api.Producer<T> producer) {
        CompletableFuture<Void> registration = waiter.txn().registerTopic(producer.getTopic());
        DispatchPause<T> pause = new DispatchPause<>(waiter, producer);
        synchronized (dispatchLock) {
            if (pending.stopped || isShuttingDown() || !pending.waiters.contains(waiter)) {
                return false;
            }
            pending.pause = pause;
            pending.running = false;
        }
        registration.whenComplete((__, ___) -> resumeDispatch(segmentId, pending, pause));
        if (waiter.queued().target.dropped) {
            // Dropped just before the pause could be seen.
            dropWaitingDispatch(segmentId, pending);
        }
        return true;
    }

    /** End a pause, if it isn't over yet, and go on with the queue on the dispatch executor. */
    private void resumeDispatch(long segmentId, PendingDispatch<T> pending, DispatchPause<T> pause) {
        synchronized (dispatchLock) {
            if (pending.pause != pause) {
                return;
            }
            pending.pause = null;
        }
        try {
            dispatchExecutor.execute(() -> continueDispatch(segmentId, pending, pause.producer));
        } catch (RejectedExecutionException e) {
            pending.head.completeExceptionally(
                    new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
    }

    private void failDroppedDispatch(long segmentId, PendingDispatch<T> pending) {
        // The layout can have dropped the segment's chain before this queue started a new one.
        dropChain(segmentId, pending);
        pending.head.completeExceptionally(new SegmentNotActiveException(segmentId));
    }

    private void failPendingDispatch(long segmentId, PendingDispatch<T> pending, Throwable failure) {
        List<DispatchWaiter<T>> waiters;
        List<PendingSend<T>> failed = List.of();
        if (sequenceIdsSet && !isSegmentGoneError(failure)) {
            // Before a new queue can start and hand over sends that were called after these.
            synchronized (dispatchLock) {
                waiters = new ArrayList<>(pending.waiters);
            }
            for (var waiter : waiters) {
                PendingSend<T> send = waiter.queued().send.get();
                if (send != null && failed.isEmpty()) {
                    failed = claimWithWaitingSends(send, failure);
                }
            }
        }
        synchronized (dispatchLock) {
            removePending(segmentId, pending);
            waiters = new ArrayList<>(pending.waiters);
            pending.waiters.clear();
        }
        for (var waiter : waiters) {
            waiter.failure().accept(failure);
        }
        for (var send : failed) {
            settle(send, null, failure);
        }
    }

    /** Called under {@link #dispatchLock}, when a queue is done or failed. */
    private void removePending(long segmentId, PendingDispatch<T> pending) {
        SegmentDispatch<T> dispatch = segmentDispatches.get(segmentId);
        if (dispatch != null && dispatch.pending == pending) {
            dispatch.pending = null;
            if (dispatch.isUnused()) {
                segmentDispatches.remove(segmentId);
            }
        }
    }

    /**
     * Let the next send start a new chain instead of inheriting the failure of this one. The failed head stays
     * tracked until it completes, as for a dropped chain.
     */
    private void dropChain(long segmentId, PendingDispatch<T> pending) {
        synchronized (dispatchLock) {
            if (removeChain(segmentId, pending)) {
                droppedChainTails.add(pending.head);
                pending.head.whenComplete((__, ___) -> droppedChainTails.remove(pending.head));
            }
        }
    }

    /**
     * Let the next send start a new chain. Called under {@link #dispatchLock}.
     *
     * @return false if the chain isn't the segment's last one
     */
    private boolean removeChain(long segmentId, PendingDispatch<T> pending) {
        SegmentDispatch<T> dispatch = segmentDispatches.get(segmentId);
        if (dispatch == null || dispatch.chain != pending.head) {
            return false;
        }
        dispatch.chain = null;
        if (dispatch.isUnused()) {
            segmentDispatches.remove(segmentId);
        }
        return true;
    }

    @VisibleForTesting
    int queuedDispatchCount() {
        synchronized (dispatchLock) {
            return segmentDispatches.values().stream().filter(dispatch -> dispatch.pending != null)
                    .mapToInt(dispatch -> dispatch.pending.waiters.size()).sum();
        }
    }

    /**
     * Drop the dispatch chains of all segments that aren't active, keeping their tails until they complete, and fail
     * their waiting queues. A queue can be there without its tail: it was running when an earlier layout dropped the
     * segment.
     */
    private void dropDispatchChains(Set<Long> active) {
        Map<Long, PendingDispatch<T>> dropped = new HashMap<>();
        synchronized (dispatchLock) {
            for (var it = segmentDispatches.entrySet().iterator(); it.hasNext();) {
                var entry = it.next();
                if (active.contains(entry.getKey())) {
                    continue;
                }
                SegmentDispatch<T> dispatch = entry.getValue();
                var tail = dispatch.chain;
                dispatch.chain = null;
                if (tail != null && !tail.isDone()) {
                    droppedChainTails.add(tail);
                    tail.whenComplete((__, ___) -> droppedChainTails.remove(tail));
                }
                if (dispatch.pending != null) {
                    dropped.put(entry.getKey(), dispatch.pending);
                } else if (dispatch.isUnused()) {
                    it.remove();
                }
            }
        }
        dropped.forEach(this::dropWaitingDispatch);
    }

    /**
     * Fail a queue of a dropped segment that waits, for the segment producer to be created or for a registration with
     * a transaction: its sends go to the successors. A running queue notices by itself. The creation goes on, and the
     * producer is closed when it is created.
     */
    private void dropWaitingDispatch(long segmentId, PendingDispatch<T> pending) {
        synchronized (dispatchLock) {
            if (pending.running || pending.stopped) {
                return;
            }
            pending.stopped = true;
            pending.pause = null;
            // The segment can come back: its next queue must not fail with this one.
            removeChain(segmentId, pending);
        }
        failDroppedDispatch(segmentId, pending);
    }

    private org.apache.pulsar.client.api.TypedMessageBuilder<T> buildV4Message(
            org.apache.pulsar.client.api.Producer<T> producer, PendingSend<T> send) {

        org.apache.pulsar.client.api.transaction.Transaction v4Txn = TransactionV5.unwrap(send.txn);
        var msgBuilder = v4Txn != null ? producer.newMessage(v4Txn) : producer.newMessage();
        if (send.encoded != null) {
            ((TypedMessageBuilderImpl<T>) msgBuilder).encodedValue(send.encoded);
        } else {
            msgBuilder.value(send.value);
        }

        if (send.key != null) {
            msgBuilder.key(send.key);
        }
        if (send.properties != null && !send.properties.isEmpty()) {
            msgBuilder.properties(send.properties);
        }
        if (send.eventTime != null) {
            msgBuilder.eventTime(send.eventTime.toEpochMilli());
        }
        if (send.sequenceId != null) {
            msgBuilder.sequenceId(send.sequenceId);
        }
        if (send.deliverAfter != null) {
            msgBuilder.deliverAfter(send.deliverAfter.toMillis(), TimeUnit.MILLISECONDS);
        }
        if (send.deliverAt != null) {
            msgBuilder.deliverAt(send.deliverAt.toEpochMilli());
        }
        if (send.replicationClusters != null) {
            msgBuilder.replicationClusters(send.replicationClusters);
        }

        return msgBuilder;
    }

    /**
     * Flush all in-flight sends. Each tracked send future completes
     * on broker ack, so awaiting them is exactly the "all sends so far have
     * landed" guarantee flush() owes the caller. Snapshotting the set means
     * sends issued *after* this call aren't waited on (matches v4 contract).
     */
    CompletableFuture<Void> flushAsync() {
        var pending = inFlightSends.toArray(CompletableFuture[]::new);
        return CompletableFuture.allOf(pending);
    }

    /**
     * Close the producer: deliver terminal results still queued on the completion executor, fail the
     * sends waiting for a layout and those behind a dispatch chain head that is still pending, close
     * the segment producers, and wait for the sends on the dispatch chains to be handed to them,
     * which fails them as the segment producers are closed.
     *
     * <p>Nothing this waits for depends on the client's executors or on a segment producer still
     * being created: the client closes its producers first and then shuts its executors down, which
     * drops their queued tasks, and a segment producer waiting for exclusive access may never be
     * created. A segment producer still being created is closed once it is, without waiting for it;
     * closing the client closes it right away. The producer stays registered with the client until
     * this completes, so that closing the client waits for it too. Idempotent.
     */
    CompletableFuture<Void> closeAsync() {
        CompletableFuture<Void> existing = closeFuture.get();
        if (existing != null) {
            return existing;
        }
        closed = true;
        // Complete accepted tasks before claiming the close future. A terminal-result callback can
        // itself close this producer: it must be able to start that close instead of awaiting the
        // same future whose owner is still running its callback here. Concurrent drainers can help
        // publish a result; CompletableFuture.complete makes their deliveries exactly once.
        for (var completion : pendingCompletions.toArray(SendCompletion[]::new)) {
            deliverCompletion(completion);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        if (!closeFuture.compareAndSet(null, result)) {
            return closeFuture.get();
        }
        dagWatch.close();

        initialAttachment.completeExceptionally(
                new PulsarClientException.AlreadyClosedException("Producer already closed"));
        // No new layout is coming: fail the sends waiting for one. The sends in flight fail as their
        // segment producers close below.
        failWaitingSends();

        List<CompletableFuture<?>> futures = new ArrayList<>();
        // In the order in which a retired producer goes through them, so that it isn't missed.
        Set<SegmentProducerFuture<T>> producers = new LinkedHashSet<>(segmentProducers.values());
        producers.addAll(closingSegmentProducers);
        for (var future : producers) {
            // If creation failed, there's nothing to close — swallow so a single bad
            // segment doesn't fail the overall close.
            var segmentClosed = future.thenCompose(future::closeProducer).exceptionally(__ -> null);
            if (future.isDone()) {
                futures.add(segmentClosed);
            }
        }
        // Collected after closing is visible, under the lock: no chain is started or link appended
        // after this.
        List<PendingDispatch<T>> heads = new ArrayList<>();
        synchronized (dispatchLock) {
            for (var pending : pendingChainHeads) {
                if (!pending.running) {
                    // Claim under the same lock as the drainer: no selected head can start a batch
                    // between this snapshot and the exceptional completion outside the lock.
                    pending.stopped = true;
                    pending.pause = null;
                    heads.add(pending);
                }
            }
            for (var dispatch : segmentDispatches.values()) {
                if (dispatch.chain != null) {
                    futures.add(dispatch.chain.handle((__, ___) -> null));
                }
                if (dispatch.direct) {
                    dispatch.directDone = new CompletableFuture<>();
                    futures.add(dispatch.directDone);
                }
            }
            for (var tail : droppedChainTails) {
                futures.add(tail.handle((__, ___) -> null));
            }
        }
        // Outside the lock: the sends behind the heads fail in place, and the caller's code chained
        // on them runs here.
        for (var head : heads) {
            head.head.completeExceptionally(
                    new PulsarClientException.AlreadyClosedException("Producer already closed"));
        }
        CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                .whenComplete((__, ___) -> {
                    segmentProducers.clear();
                    synchronized (dispatchLock) {
                        segmentDispatches.clear();
                    }
                    client.deregisterProducer(this);
                    result.complete(null);
                });
        return result;
    }

    // --- Layout change handling ---

    @Override
    public void onLayoutChange(ClientSegmentLayout newLayout, ClientSegmentLayout oldLayout) {
        applyLayout(newLayout);
        // After a layout update under an exclusive access mode, we want to claim any
        // newly-introduced segments eagerly so the exclusivity guarantee covers the
        // whole topic, not just segments hit by the next send. Best-effort: this runs
        // off the DagWatchClient callback and any failure is logged; the next send to
        // that segment will surface the error via the normal PulsarClientException
        // path. (The initial-create path uses {@link #eagerAttachInitialAsync} for
        // strict claim.)
        if (requiresExclusiveAttach() && oldLayout != null) {
            attachInOrder(newLayout.activeSegments(), (segmentId, failure) ->
                    log.warn().attr("segmentId", segmentId)
                            .exceptionMessage(V5ExceptionMappings.toV5Exception(failure))
                            .log("Eager exclusive attach failed; will retry on next send"));
        }
    }

    /**
     * Create the missing producers of the segments, one after the other. Two exclusive producers of the topic then
     * compete for the first segment, instead of each getting some of them and waiting for the others. The wait for
     * exclusive access can be endless, so it must not occupy a thread: other work of the client runs there.
     *
     * @param onFailure handles the failure for a segment, after which the next one follows; it can throw to stop
     */
    private CompletableFuture<Void> attachInOrder(List<ActiveSegment> segments,
                                                  BiConsumer<Long, Throwable> onFailure) {
        CompletableFuture<Void> attached =
                CompletableFuture.runAsync(() -> { }, client.v4Client().getInternalExecutorService());
        for (var segment : segments) {
            long segmentId = segment.segmentId();
            attached = attached.thenCompose(__ -> {
                if (isShuttingDown()) {
                    return CompletableFuture.failedFuture(
                            new PulsarClientException.AlreadyClosedException("Producer already closed"));
                }
                return getOrCreateSegmentProducerAsync(segmentId).handle((___, failure) -> {
                    if (failure != null) {
                        onFailure.accept(segmentId, failure);
                    }
                    return null;
                });
            });
        }
        return attached;
    }

    private void applyLayout(ClientSegmentLayout layout) {
        // Determine which segments are new and which are gone
        Set<Long> newSegmentIds = new HashSet<>();
        for (var seg : layout.activeSegments()) {
            newSegmentIds.add(seg.segmentId());
        }

        // A segment the layout drops while sends are pending on it retires: new sends are held
        // until those are resolved and the failed ones re-sent (see dispatchSend). Done together
        // with the switch to the new layout, so no send is routed by it before the hold is on.
        boolean holding;
        synchronized (orderLock) {
            var it = segmentSends.entrySet().iterator();
            while (it.hasNext()) {
                var entry = it.next();
                SegmentSends<T> sends = entry.getValue();
                // The segment can come back, with a topic that was deleted and created again, or with an earlier
                // layout that arrives late.
                sends.dropped = !newSegmentIds.contains(entry.getKey());
                if (!sends.dropped) {
                    continue;
                }
                if (sends.isIdle()) {
                    it.remove();
                } else {
                    sends.replaced = true;
                    if (!sends.retiring) {
                        startRetiring(entry.getKey(), sends, activeSegments);
                    }
                }
            }
            this.activeSegments = layout.activeSegments();
            activeSegmentIds = newSegmentIds;
            layoutChanges++;
            segmentProducers.forEach((segmentId, producer) -> producer.dropped |= !newSegmentIds.contains(segmentId));
            holding = holdingSends;
        }
        if (holding) {
            scheduleRelease();
        }

        dropDispatchChains(newSegmentIds);
        // The producers with sends in flight are closed after the last one.
        for (var segmentId : segmentProducers.keySet()) {
            if (!newSegmentIds.contains(segmentId)) {
                closeIfRetired(segmentId);
            }
        }

        log.info().attr("epoch", layout.epoch())
                .attr("activeSegments", newSegmentIds).log("Layout applied");
    }

    /** Called when no message is on its way to the segment producer, and none follows. */
    private void rememberUsedSequenceIds(long segmentId, SegmentProducerFuture<T> producer) {
        // Without a name of its own, a new producer gets a new one from the broker.
        if (StringUtils.isNotEmpty(producerConf.getProducerName())
                && producer.isDone() && !producer.isCompletedExceptionally()
                && producer.join() instanceof ProducerImpl<T> segmentProducer) {
            usedSequenceIds.merge(segmentId, segmentProducer.getLastUsedSequenceId(), Math::max);
        }
    }

    /**
     * Strict variant of the eager attach used at initial create time: surfaces any
     * exclusivity failure as a {@link PulsarClientException} so {@code create()} fails
     * up front instead of silently deferring the collision to first send.
     *
     * <p>The result can arrive on the thread of a connection, with the lock of a segment's producer. Code of the
     * application must not run there, see {@link PulsarClientV5#deliverToApplication}.
     */
    CompletableFuture<Void> eagerAttachInitialAsync() {
        if (!requiresExclusiveAttach()) {
            return CompletableFuture.completedFuture(null);
        }
        attachInOrder(activeSegments, (segmentId, failure) -> {
            throw new CompletionException(V5ExceptionMappings.toV5Exception(failure));
        }).whenComplete((__, failure) -> {
            if (failure == null) {
                initialAttachment.complete(null);
            } else {
                initialAttachment.completeExceptionally(failure);
            }
        });
        return initialAttachment;
    }

    private boolean requiresExclusiveAttach() {
        ProducerAccessMode mode = producerConf.getAccessMode();
        return mode == ProducerAccessMode.Exclusive
                || mode == ProducerAccessMode.ExclusiveWithFencing
                || mode == ProducerAccessMode.WaitForExclusive;
    }

    // --- Internal ---

    private long routeMessage(PendingSend<T> send) {
        List<ActiveSegment> segments = activeSegments;
        if (send.key != null) {
            return router.route(send.key, segments);
        } else if (send.sequenceId != null) {
            return router.routeSequenceId(send.sequenceId, segments);
        } else {
            return router.routeRoundRobin(segments);
        }
    }

    /**
     * Async accessor for the per-segment v4 producer. Returns a shared future so
     * concurrent send-on-cold-segment callers race-free funnel through a single
     * creation attempt — and so callers running on a netty IO thread (e.g. the
     * V5 DLQ dispatch off a v4 receive callback) can chain via {@code thenCompose}
     * instead of blocking on {@code .get()} (which would deadlock against the
     * segment producer's own lookup response, processed on the same IO thread).
     */
    private CompletableFuture<org.apache.pulsar.client.api.Producer<T>> getOrCreateSegmentProducerAsync(
            long segmentId) {
        boolean[] creating = new boolean[1];
        SegmentProducerFuture<T> future = segmentProducers.computeIfAbsent(segmentId, id -> {
            creating[0] = true;
            SegmentProducerFuture<T> created = new SegmentProducerFuture<>(id);
            // Find the segment and the URI to attach the per-segment v4 producer to.
            // Regular segments use the computed segment:// URI; legacy segments (synthetic
            // layouts wrapping an externally managed persistent:// topic) use that URI directly.
            ActiveSegment segment = null;
            for (var seg : activeSegments) {
                if (seg.segmentId() == id) {
                    segment = seg;
                    break;
                }
            }
            if (segment == null) {
                created.completeExceptionally(new SegmentNotActiveException(id));
                return created;
            }

            // Clone the user-facing producer config so per-segment producers inherit
            // every builder knob (compression, batching, chunking, encryption,
            // initialSequenceId, accessMode, properties, ...) and not just the few
            // fields explicitly carried over.
            var segConf = producerConf.clone();
            segConf.setTopicName(segment.attachTopicName());
            // Sends are admitted against the client memory limit before they reach the segment
            // producer (see admit): it must only account for their bytes, never block on them.
            segConf.setMemoryLimitAdmittedUpstream(true);
            // Only legacy segments wrap a persistent:// topic that the regular-to-scalable
            // migration pre-check (PIP-475) inspects, so mark just those connections as
            // V5-managed — connections to real segment:// topics are never examined.
            if (segment.isLegacy()) {
                segConf.getProperties().put(
                        ScalableTopicConstants.V5_MANAGED_METADATA_KEY,
                        ScalableTopicConstants.V5_MANAGED_METADATA_VALUE);
            }
            if (producerConf.getProducerName() != null
                    && !producerConf.getProducerName().isEmpty()) {
                segConf.setProducerName(producerConf.getProducerName() + "-seg-" + id);
                segConf.setResumeAfterSequenceId(usedSequenceIds.get(id));
            }
            applyEntryBucketing(segConf, segment);
            segmentProducersCreated.incrementAndGet();
            var previous = closingProducers(id);
            if (previous == null) {
                createSegmentProducer(created, segConf);
            } else {
                previous.whenComplete((__, ___) -> {
                    if (isShuttingDown()) {
                        created.completeExceptionally(
                                new PulsarClientException.AlreadyClosedException("Producer already closed"));
                    } else if (!isActive(id)) {
                        created.completeExceptionally(new SegmentNotActiveException(id));
                    } else {
                        createSegmentProducer(created, segConf);
                    }
                });
            }
            return created;
        });
        if (creating[0]) {
            // Do not cache a failed creation: evict it, so that the next attempt creates the segment
            // producer anew. This cannot run inside the mapping function above, where the creation
            // may already have failed, before the entry is inserted.
            future.whenComplete((__, failure) -> {
                if (failure != null) {
                    segmentProducers.remove(segmentId, future);
                }
            });
        }
        // Creation may complete inside computeIfAbsent, before map insertion. Either close sees
        // the inserted owner, or this post-insertion check closes it if close already took its snapshot.
        if (isShuttingDown()) {
            future.thenAccept(future::closeProducer);
        }
        if (creating[0]) {
            closeIfRetired(segmentId);
        }
        return future;
    }

    private void createSegmentProducer(SegmentProducerFuture<T> created, ProducerConfigurationData segConf) {
        client.v4Client().createSegmentProducerAsync(segConf, v4Schema).whenComplete((producer, failure) -> {
            if (failure != null) {
                created.completeExceptionally(failure);
            } else {
                // This direct completion guard also runs when the dispatch executor has stopped.
                if (isShuttingDown()) {
                    created.closeProducer(producer);
                }
                created.complete(producer);
                if (isShuttingDown()) {
                    created.closeProducer(producer);
                }
            }
        });
    }

    /**
     * A segment that is back in the layout can still have a producer that is about to close. The broker refuses a
     * second one with the same name, and a second exclusive one.
     *
     * @return completes when they are closed; null if there is nothing to wait for
     */
    private CompletableFuture<Void> closingProducers(long segmentId) {
        if (StringUtils.isEmpty(producerConf.getProducerName()) && !requiresExclusiveAttach()) {
            return null;
        }
        var closing = closingSegmentProducers.stream().filter(producer -> producer.segmentId == segmentId)
                .map(SegmentProducerFuture::whenClosed).toArray(CompletableFuture[]::new);
        return closing.length == 0 ? null : CompletableFuture.allOf(closing);
    }

    /**
     * PIP-486: configure a per-segment producer's batching for entry-bucketing. End-to-end encryption
     * disables batching (an encrypted batch can't be reshaped if re-routed across a divergent layout);
     * otherwise, when batching is enabled, group the segment's batches by entry-bucket and stamp each
     * entry's effective entry-bucket hash range. A segment's bucketing is immutable for its life.
     *
     * <p>The stamp is written for every segment, including single-bucket ones (N = 1, e.g. the
     * legacy/synthetic layouts wrapping a regular {@code persistent://} topic): the effective hash
     * range is standalone metadata a consumer or a geo-replicator can use to check whether a batch
     * still lands cleanly in one bucket of a possibly-different target layout, independent of how any
     * single broker dispatches it.
     */
    static void applyEntryBucketing(ProducerConfigurationData segConf, ActiveSegment segment) {
        if (segConf.isEncryptionEnabled()) {
            segConf.setBatchingEnabled(false);
        } else if (segConf.isBatchingEnabled()) {
            segConf.setBatcherBuilder(new EntryBucketBatcherBuilder(segment.entryBucketSplits()));
        }
    }
}
