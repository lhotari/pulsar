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
package org.apache.pulsar.broker.transaction.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import io.oxia.testcontainers.OxiaContainer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.IntStream;
import org.apache.pulsar.metadata.OxiaTestServer;
import org.apache.pulsar.metadata.api.GetResult;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreException;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.apache.pulsar.metadata.api.ScanConsumer;
import org.apache.pulsar.metadata.api.Stat;
import org.testng.annotations.AfterClass;
import org.testng.annotations.BeforeClass;
import org.testng.annotations.Test;

/**
 * Runs the index queries of {@link TxnMetadataStore} on a 3-shard Oxia. Each record lives on the shard of its
 * partition key, its txn for an op or a header and its segment for an aborted-txn record, so the records of a query
 * are spread over the shards.
 */
public class TxnMetadataStoreShardedOxiaTest {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";
    private static final String SUBSCRIPTION = "sub";
    private static final List<String> TXN_IDS = IntStream.range(0, 30).mapToObj(i -> "tx-" + i).toList();
    private static final List<String> OPEN_TXN_IDS = TXN_IDS.subList(0, 15);
    private static final List<String> COMMITTED_TXN_IDS = TXN_IDS.subList(15, 30);

    private OxiaContainer oxiaServer;
    private MetadataStore store;
    private TxnMetadataStore txn;

    @BeforeClass(alwaysRun = true)
    public void setup() throws Exception {
        oxiaServer = OxiaTestServer.start(3);
        store = MetadataStoreFactory.create("oxia://" + oxiaServer.getServiceAddress(),
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        txn = new TxnMetadataStore(store);

        for (int i = 0; i < TXN_IDS.size(); i++) {
            String txnId = TXN_IDS.get(i);
            txn.appendOp(txnId, new TxnOp(TxnOpKind.WRITE, SEGMENT, null, 1L, i, null)).get();
            txn.appendOp(txnId, new TxnOp(TxnOpKind.ACK, SEGMENT, SUBSCRIPTION, 2L, i, null)).get();
            txn.putAbortedTxn(SEGMENT, txnId, 3L, i).get();
            // Deadline 1000 + i for the open txns, finalized at 2000 + i for the committed ones
            boolean open = OPEN_TXN_IDS.contains(txnId);
            txn.createHeader(txnId, new TxnHeader(open ? TxnState.OPEN : TxnState.COMMITTED,
                    Duration.ofMillis(1000L), Instant.ofEpochMilli(i),
                    open ? null : Instant.ofEpochMilli(2000L + i), null)).get();
        }
    }

    @AfterClass(alwaysRun = true)
    public void cleanup() throws Exception {
        if (store != null) {
            store.close();
            store = null;
        }
        if (oxiaServer != null) {
            oxiaServer.close();
            oxiaServer = null;
        }
    }

    @Test
    public void abortedTxnIsReadBackAndKeepsTheHigherPosition() throws Exception {
        String segment = "segment://public/default/position/0000-ffff-0";
        for (String txnId : TXN_IDS) {
            assertThat(txn.getAbortedTxn(segment, txnId).get()).isEmpty();
            txn.putAbortedTxn(segment, txnId, 5L, 1L).get();
            txn.putAbortedTxn(segment, txnId, 4L, 9L).get();
            assertThat(txn.getAbortedTxn(segment, txnId).get().orElseThrow().value())
                    .isEqualTo(new AbortedTxnRecord(5L, 1L));
            txn.putAbortedTxn(segment, txnId, 6L, 0L).get();
            assertThat(txn.getAbortedTxn(segment, txnId).get().orElseThrow().value())
                    .isEqualTo(new AbortedTxnRecord(6L, 0L));
            txn.deleteAbortedTxn(segment, txnId).get();
            assertThat(txn.getAbortedTxn(segment, txnId).get()).isEmpty();
        }
    }

    /** Oxia gives the next op of a txn the path of its last one once that one is deleted. */
    @Test
    public void deleteOfAnOldOpRecordKeepsTheNextOneAtItsPath() throws Exception {
        TxnOp op = new TxnOp(TxnOpKind.WRITE, "segment://public/default/reused/0000-ffff-0", null, 0L, 0L, null);
        Stat first = txn.appendOp("reused", op).get();
        TxnMetadataStore.OpRecord old =
                new TxnMetadataStore.OpRecord(first.getPath(), "reused", first.getVersion());
        assertThat(txn.deleteOpsAtVersion(List.of(old)).get()).isZero();
        assertThat(txn.deleteOpsAtVersion(List.of(old)).get()).isOne();
        Stat next = txn.appendOp("reused", op).get();
        assertThat(next.getPath()).isEqualTo(first.getPath());

        assertThat(txn.deleteOpsAtVersion(List.of(old)).get()).isOne();

        List<GetResult> records = new ArrayList<>();
        txn.listOpsByTxn("reused", ScanConsumer.collectInto(records)).get();
        assertThat(records).extracting(record -> record.getStat().getVersion()).containsExactly(next.getVersion());
    }

    @Test
    public void raisedAbortedTxnIsFoundOnlyAtItsNewPosition() throws Exception {
        String segment = "segment://public/default/raised/0000-ffff-0";
        txn.putAbortedTxn(segment, "tx", 5L, 1L).get();
        assertThat(abortedTxnsAt(segment, 5L, 1L)).containsExactly("tx");

        txn.putAbortedTxn(segment, "tx", 6L, 0L).get();

        assertThat(abortedTxnsAt(segment, 5L, 1L)).isEmpty();
        assertThat(abortedTxnsAt(segment, 6L, 0L)).containsExactly("tx");
    }

    @Test
    public void deleteWithAnOldVersionKeepsARaisedOrRecreatedAbortedTxn() throws Exception {
        String segment = "segment://public/default/versions/0000-ffff-0";
        txn.putAbortedTxn(segment, "tx", 5L, 1L).get();
        long first = txn.getAbortedTxn(segment, "tx").get().orElseThrow().version();
        txn.putAbortedTxn(segment, "tx", 6L, 0L).get();
        long raised = txn.getAbortedTxn(segment, "tx").get().orElseThrow().version();
        assertDeleteFailsWithBadVersion(segment, first);

        txn.deleteAbortedTxn(segment, "tx", Optional.of(raised)).get();
        assertThat(txn.getAbortedTxn(segment, "tx").get()).isEmpty();
        assertThat(abortedTxnsAt(segment, 6L, 0L)).isEmpty();

        // Unlike in some other stores, the versions of a record that is created again don't start over
        txn.putAbortedTxn(segment, "tx", 7L, 0L).get();
        assertDeleteFailsWithBadVersion(segment, first);
        assertDeleteFailsWithBadVersion(segment, raised);
        assertThat(txn.getAbortedTxn(segment, "tx").get().orElseThrow().value())
                .isEqualTo(new AbortedTxnRecord(7L, 0L));
    }

    private void assertDeleteFailsWithBadVersion(String segment, long version) {
        assertThat(txn.deleteAbortedTxn(segment, "tx", Optional.of(version))).failsWithin(Duration.ofSeconds(10))
                .withThrowableOfType(ExecutionException.class)
                .withCauseInstanceOf(MetadataStoreException.BadVersionException.class);
    }

    private List<String> abortedTxnsAt(String segment, long ledgerId, long entryId) throws Exception {
        String position = TxnPaths.abortedByPositionIndexKey(segment, ledgerId, entryId);
        return txnIds(scan(c -> txn.scanAbortedTxns(segment, position, position, c)), TxnPaths::txnIdFromAbortedPath);
    }

    @Test
    public void listWritesBySegmentFindsTheWritesOfEveryTxn() throws Exception {
        assertThat(txnIds(scan(c -> txn.listWritesBySegment(SEGMENT, c)), TxnPaths::txnIdFromOpPath))
                .containsExactlyInAnyOrderElementsOf(TXN_IDS);
    }

    @Test
    public void listAcksBySegmentSubscriptionFindsTheAcksOfEveryTxn() throws Exception {
        assertThat(txnIds(scan(c -> txn.listAcksBySegmentSubscription(SEGMENT, SUBSCRIPTION, c)),
                TxnPaths::txnIdFromOpPath))
                .containsExactlyInAnyOrderElementsOf(TXN_IDS);
    }

    @Test
    public void listOpsByTxnFindsTheOpsOfTheTxn() throws Exception {
        for (String txnId : TXN_IDS) {
            assertThat(txnIds(scan(c -> txn.listOpsByTxn(txnId, c)), TxnPaths::txnIdFromOpPath))
                    .containsExactly(txnId, txnId);
        }
    }

    @Test
    public void listOpenByDeadlineRangeFindsEveryOpenTxn() throws Exception {
        assertThat(txnIds(scan(c -> txn.listOpenByDeadlineRange(1000L, 2000L, c)), TxnPaths::txnIdFromHeaderPath))
                .containsExactlyInAnyOrderElementsOf(OPEN_TXN_IDS);
    }

    @Test
    public void listFinalizedByStateAndTimeRangeFindsEveryCommittedTxn() throws Exception {
        assertThat(txnIds(scan(c -> txn.listFinalizedByStateAndTimeRange(TxnState.COMMITTED, 2000L, 3000L, c)),
                TxnPaths::txnIdFromHeaderPath))
                .containsExactlyInAnyOrderElementsOf(COMMITTED_TXN_IDS);
    }

    @Test
    public void scanAbortedTxnsFindsTheAbortedTxnsOfTheSegment() throws Exception {
        assertThat(txnIds(scan(c -> txn.scanAbortedTxns(SEGMENT,
                        TxnPaths.abortedByPositionSegmentLowerBound(SEGMENT),
                        TxnPaths.abortedByPositionSegmentUpperBound(SEGMENT), c)),
                TxnPaths::txnIdFromAbortedPath))
                .containsExactlyInAnyOrderElementsOf(TXN_IDS);
    }

    private static List<GetResult> scan(Function<ScanConsumer, CompletableFuture<Void>> query) throws Exception {
        List<GetResult> results = new ArrayList<>();
        query.apply(ScanConsumer.collectInto(results)).get();
        return results;
    }

    private static List<String> txnIds(List<GetResult> results, Function<String, String> txnIdOfPath) {
        return results.stream().map(r -> txnIdOfPath.apply(r.getStat().getPath())).toList();
    }
}
