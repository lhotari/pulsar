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
package org.apache.pulsar.client.api.v5.async;

import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.MessageId;
import org.apache.pulsar.client.api.v5.PulsarClientException;
import org.apache.pulsar.client.api.v5.QueueConsumer;
import org.apache.pulsar.client.api.v5.Transaction;

/**
 * Asynchronous view of a {@link QueueConsumer}.
 *
 * <p>All operations return {@link CompletableFuture} and never block.
 * Obtained via {@link QueueConsumer#async()}.
 *
 * @param <T> the type of message values
 */
public interface AsyncQueueConsumer<T> {

    /**
     * Receive a single message asynchronously.
     *
     * @return a {@link CompletableFuture} that completes with the next available message
     */
    CompletableFuture<Message<T>> receive();

    /**
     * Acknowledge a single message by its ID.
     *
     * @param messageId the ID of the message to acknowledge
     */
    void acknowledge(MessageId messageId);

    /**
     * Acknowledge a single message.
     *
     * @param message the message to acknowledge
     */
    void acknowledge(Message<T> message);

    /**
     * Acknowledge within a transaction. The acknowledgment becomes effective when the
     * transaction is committed.
     *
     * <p>If the client can't issue the acknowledgment, for example because this consumer is closed, no longer consumes
     * from the message's topic or isn't connected to the message's segment, this method doesn't report it. Instead,
     * the commit fails with {@link PulsarClientException.TransactionConflictException}, and the client tries to abort
     * the transaction. The same happens for an acknowledgment that comes after the commit was called, but before the
     * client has decided to commit. A later one is ignored and logged. The message has to be processed again in a new
     * transaction. Messages from topics that aren't scalable topics can't be acknowledged in a transaction at all.
     *
     * @param messageId the ID of the message to acknowledge
     * @param txn the transaction to associate this acknowledgment with
     */
    void acknowledge(MessageId messageId, Transaction txn);

    /**
     * Signal that this message could not be processed. It will be redelivered later.
     *
     * @param messageId the ID of the message to negatively acknowledge
     */
    void negativeAcknowledge(MessageId messageId);

    /**
     * Signal that this message could not be processed. It will be redelivered later.
     *
     * @param message the message to negatively acknowledge
     */
    void negativeAcknowledge(Message<T> message);

    /**
     * Close this consumer asynchronously.
     *
     * @return a {@link CompletableFuture} that completes when the consumer has been closed
     *         and all resources have been released
     */
    CompletableFuture<Void> close();
}
