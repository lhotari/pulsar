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
package org.apache.pulsar.broker.transaction.pendingack.impl;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckStore;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadata;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadataEntry;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckOp;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;
import org.awaitility.Awaitility;

/**
 * Writes and replays serialized records of acks and marks, as the store of regular topics does, and can hold back
 * its writes.
 */
class InMemoryPendingAckLog implements PendingAckStore {
    final List<byte[]> records = new CopyOnWriteArrayList<>();
    private final List<CompletableFuture<Void>> held = new CopyOnWriteArrayList<>();
    volatile boolean hold;
    private volatile int recordsBeforeCursorReset;

    private CompletableFuture<Void> append(TxnID txnID, PendingAckOp op, AckType ackType,
                                           List<MutablePair<Position, Integer>> positions) {
        PendingAckMetadataEntry record = new PendingAckMetadataEntry().setPendingAckOp(op).setAckType(ackType)
                .setTxnidMostBits(txnID.getMostSigBits()).setTxnidLeastBits(txnID.getLeastSigBits());
        for (MutablePair<Position, Integer> ack : positions) {
            PendingAckMetadata metadata = record.addPendingAckMetadata().setLedgerId(ack.left.getLedgerId())
                    .setEntryId(ack.left.getEntryId()).setBatchSize(ack.right);
            long[] ackSet = AckSetStateUtil.getAckSetArrayOrNull(ack.left);
            if (ackSet != null) {
                LongStream.of(ackSet).forEach(metadata::addAckSet);
            }
        }
        records.add(record.toByteArray());
        if (!hold) {
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> write = new CompletableFuture<>();
        held.add(write);
        return write;
    }

    void awaitHeld(int count) {
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() -> assertThat(held).hasSize(count));
    }

    /** Completes the writes in their order. */
    void release() {
        hold = false;
        held.forEach(write -> write.complete(null));
    }

    /** Fails the writes, without their records in the log. */
    void fail(Throwable error) {
        hold = false;
        records.subList(records.size() - held.size(), records.size()).clear();
        held.forEach(write -> write.completeExceptionally(error));
    }

    @Override
    public void replayAsync(PendingAckHandleImpl handle, ExecutorService executor) {
        executor.execute(() -> {
            MLPendingAckReplyCallBack callBack = new MLPendingAckReplyCallBack(handle);
            for (int i = 0; i < records.size(); i++) {
                PendingAckMetadataEntry record = new PendingAckMetadataEntry();
                record.parseFrom(records.get(i));
                callBack.handleMetadataEntry(record, i < recordsBeforeCursorReset);
            }
            callBack.replayComplete();
        });
    }

    @Override
    public CompletableFuture<Void> appendIndividualAck(TxnID txnID,
                                                       List<MutablePair<Position, Integer>> positions) {
        return append(txnID, PendingAckOp.ACK, AckType.Individual, positions);
    }

    @Override
    public CompletableFuture<Void> appendCumulativeAck(TxnID txnID, Position position) {
        return append(txnID, PendingAckOp.ACK, AckType.Cumulative, List.of(MutablePair.of(position, 0)));
    }

    @Override
    public CompletableFuture<Void> appendCommitMark(TxnID txnID, AckType ackType) {
        return append(txnID, PendingAckOp.COMMIT, ackType, List.of());
    }

    @Override
    public CompletableFuture<Void> appendAbortMark(TxnID txnID, AckType ackType) {
        return append(txnID, PendingAckOp.ABORT, ackType, List.of());
    }

    @Override
    public CompletableFuture<Void> saveCursorReset() {
        recordsBeforeCursorReset = records.size();
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletableFuture<Void> closeAsync() {
        return CompletableFuture.completedFuture(null);
    }
}
