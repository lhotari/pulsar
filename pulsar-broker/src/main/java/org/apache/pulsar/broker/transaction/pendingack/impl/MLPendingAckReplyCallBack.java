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

import io.github.merlimat.slog.Logger;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import org.apache.bookkeeper.mledger.Position;
import org.apache.bookkeeper.mledger.PositionFactory;
import org.apache.bookkeeper.mledger.impl.AckSetStateUtil;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.pulsar.broker.service.BrokerServiceException;
import org.apache.pulsar.broker.transaction.pendingack.PendingAckReplyCallBack;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadata;
import org.apache.pulsar.broker.transaction.pendingack.proto.PendingAckMetadataEntry;
import org.apache.pulsar.client.api.transaction.TxnID;
import org.apache.pulsar.common.api.proto.CommandAck.AckType;

/**
 * MLPendingAckStore reply call back.
 */
public class MLPendingAckReplyCallBack implements PendingAckReplyCallBack {

    private static final Logger LOG = Logger.get(MLPendingAckReplyCallBack.class);
    private final Logger log;

    private final PendingAckHandleImpl pendingAckHandle;

    public MLPendingAckReplyCallBack(PendingAckHandleImpl pendingAckHandle) {
        this.pendingAckHandle = pendingAckHandle;
        this.log = LOG.with()
                .attr("topic", pendingAckHandle.getTopicName())
                .attr("subscription", pendingAckHandle.getSubName())
                .attr("state", () -> pendingAckHandle.state)
                .build();
    }

    @Override
    public void replayComplete() {
        try {
            pendingAckHandle.getInternalPinnedExecutor().execute(() -> {
                log.info("Pending ack state reply success");

                if (pendingAckHandle.changeToReadyState()) {
                    pendingAckHandle.completeHandleFuture();
                    log.info("Pending ack handle cache request success");
                } else {
                    log.error("Pending ack state reply fail");
                    replayFailed(new BrokerServiceException.ServiceUnitNotReadyException("Failed"
                            + " to change PendingAckHandle state to Ready, current state is : "
                            + pendingAckHandle.state));
                }
                pendingAckHandle.handleCacheRequest();
            });
        } catch (RejectedExecutionException e) {
            // The transaction executor was shut down (the broker is closing) after the replay finished but
            // before the hand-off. Report the failure here, otherwise the handle future and the requests
            // queued while the handle was initializing would stay pending.
            log.error().exception(e).log("Pending ack state reply fail, the executor rejected the hand-off");
            replayFailed(e);
        }
    }

    @Override
    public void replayFailed(Throwable t) {
        synchronized (pendingAckHandle) {
            pendingAckHandle.exceptionHandleFuture(t);
        }
    }

    @Override
    public void handleMetadataEntry(PendingAckMetadataEntry pendingAckMetadataEntry) {
        TxnID txnID = new TxnID(pendingAckMetadataEntry.getTxnidMostBits(),
                pendingAckMetadataEntry.getTxnidLeastBits());
        AckType ackType = pendingAckMetadataEntry.getAckType();
        switch (pendingAckMetadataEntry.getPendingAckOp()) {
            case ABORT:
                pendingAckHandle.handleAbort(txnID, ackType);
                break;
            case COMMIT:
                pendingAckHandle.handleCommit(txnID, ackType, Collections.emptyMap());
                break;
            case ACK:
                if (ackType == AckType.Cumulative) {
                    pendingAckHandle.handleCumulativeAckRecover(txnID,
                            getPosition(pendingAckMetadataEntry.getPendingAckMetadatasList().get(0)));
                } else {
                    List<MutablePair<Position, Integer>> positions = new ArrayList<>();
                    pendingAckMetadataEntry.getPendingAckMetadatasList().forEach(pendingAckMetadata ->
                            positions.add(new MutablePair<>(getPosition(pendingAckMetadata),
                                    pendingAckMetadata.getBatchSize())));
                    pendingAckHandle.handleIndividualAckRecover(txnID, positions);
                }
                break;
            default:
                throw new IllegalStateException("Transaction pending ack replay "
                        + "error with illegal state : " + pendingAckMetadataEntry.getPendingAckOp());

        }
    }

    /** The position with the ack set of the batch, if the ack was for a part of a batch. */
    private static Position getPosition(PendingAckMetadata pendingAckMetadata) {
        int ackSetsCount = pendingAckMetadata.getAckSetsCount();
        if (ackSetsCount == 0) {
            return PositionFactory.create(pendingAckMetadata.getLedgerId(), pendingAckMetadata.getEntryId());
        }
        long[] ackSet = new long[ackSetsCount];
        for (int i = 0; i < ackSetsCount; i++) {
            ackSet[i] = pendingAckMetadata.getAckSetAt(i);
        }
        return AckSetStateUtil.createPositionWithAckSet(pendingAckMetadata.getLedgerId(),
                pendingAckMetadata.getEntryId(), ackSet);
    }
}
