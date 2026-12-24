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
package org.apache.pulsar.broker.transaction.buffer.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import lombok.Cleanup;
import org.apache.bookkeeper.mledger.AsyncCallbacks;
import org.apache.bookkeeper.mledger.Entry;
import org.apache.bookkeeper.mledger.ManagedCursor;
import org.apache.bookkeeper.mledger.ManagedLedger;
import org.apache.bookkeeper.mledger.ManagedLedgerConfig;
import org.apache.bookkeeper.mledger.ManagedLedgerException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.test.MockedBookKeeperTestCase;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.transaction.metadata.SegmentWatermark;
import org.apache.pulsar.broker.transaction.metadata.TxnEvent;
import org.apache.pulsar.broker.transaction.metadata.TxnHeader;
import org.apache.pulsar.broker.transaction.metadata.TxnIds;
import org.apache.pulsar.broker.transaction.metadata.TxnMetadataStore;
import org.apache.pulsar.broker.transaction.metadata.TxnState;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.metadata.api.MetadataStore;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.MetadataStoreFactory;
import org.awaitility.Awaitility;
import org.testng.annotations.Test;

/** {@link MetadataTransactionBuffer} on a managed ledger that writes an entry again after a timeout. */
@Test(groups = "broker")
public class MetadataTransactionBufferAddTimeoutTest extends MockedBookKeeperTestCase {

    private static final String SEGMENT = "segment://public/default/topic/0000-ffff-0";

    @Test(timeOut = 60_000)
    public void entryWrittenAgainAfterATimeout_isUnreadableInBothLedgersUntilTheTxnEnds() throws Exception {
        ManagedLedgerConfig config = initManagedLedgerConfig(new ManagedLedgerConfig());
        config.setAddEntryTimeoutSeconds(1);
        ManagedLedger ledger = factory.open("segment", config);
        ManagedCursor cursor = ledger.openCursor("reader");
        @Cleanup
        MetadataStore store = MetadataStoreFactory.create("memory:local",
                MetadataStoreConfig.builder().fsyncEnable(false).build());
        TxnMetadataStore txnStore = new TxnMetadataStore(store);
        PersistentTopic topic = mock(PersistentTopic.class);
        when(topic.getName()).thenReturn(SEGMENT);
        when(topic.getManagedLedger()).thenReturn(ledger);
        MetadataTransactionBuffer tb = new MetadataTransactionBuffer(topic, txnStore);
        tb.checkIfTBRecoverCompletely().get();
        TxnID txn = new TxnID(1, 1);
        String txnIdKey = TxnIds.toKey(txn);
        TxnHeader open = new TxnHeader(TxnState.OPEN, Duration.ofMinutes(1), Instant.now(), null, null);
        txnStore.createHeader(txnIdKey, open).get();
        Position before = publish(tb, ledger, "before");

        // The entry is stored, but the ledger doesn't learn it, and writes the entry to a new ledger
        CompletableFuture<Void> response = bkc.addEntryResponseGate();
        Position written = tb.appendBufferToTxn(txn, 0, Unpooled.copiedBuffer("open".getBytes()))
                .get(30, TimeUnit.SECONDS);
        assertThat(written.getLedgerId()).isNotEqualTo(before.getLedgerId());
        Position after = publish(tb, ledger, "after");

        List<String> readable = new ArrayList<>();
        List<String> all = new ArrayList<>();
        for (Entry entry : cursor.readEntries(10)) {
            String data = new String(entry.getData());
            all.add(data);
            if (entry.getPosition().compareTo(tb.getMaxReadPosition()) <= 0) {
                readable.add(data);
            }
            entry.release();
        }
        assertThat(all).containsExactly("before", "open", "open", "after");
        assertThat(readable).as("readable with the transaction open").containsExactly("before");
        Awaitility.await().during(Duration.ofMillis(200)).untilAsserted(() ->
                assertThat(txnStore.getSegmentWatermark(SEGMENT).get().orElseThrow().value())
                        .isEqualTo(new SegmentWatermark(before.getLedgerId(), before.getEntryId())));

        var header = txnStore.getHeader(txnIdKey).get().orElseThrow();
        txnStore.updateHeader(txnIdKey, new TxnHeader(TxnState.COMMITTED, open.getTimeout(), open.getCreatedAt(),
                Instant.now(), null), header.version()).get();
        txnStore.publishSegmentEvent(SEGMENT, new TxnEvent(txnIdKey, TxnState.COMMITTED)).get();
        Awaitility.await().untilAsserted(() -> assertThat(tb.getMaxReadPosition()).isEqualTo(after));

        response.complete(null);
        tb.closeAsync().get();
    }

    private static Position publish(MetadataTransactionBuffer tb, ManagedLedger ledger, String data)
            throws Exception {
        CompletableFuture<Position> added = new CompletableFuture<>();
        ByteBuf entry = Unpooled.copiedBuffer(data.getBytes());
        tb.addEntryInPublishOrder(ledger, entry, 1, new AsyncCallbacks.AddEntryCallback() {
            @Override
            public void addComplete(Position position, ByteBuf entryData, Object ctx) {
                tb.syncMaxReadPositionForNormalPublish(position, false);
                added.complete(position);
            }

            @Override
            public void addFailed(ManagedLedgerException exception, Object ctx) {
                added.completeExceptionally(exception);
            }
        }, null);
        return added.get(30, TimeUnit.SECONDS);
    }
}
