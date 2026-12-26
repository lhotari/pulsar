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

/**
 * Per-tcId txnId-sequence counter, stored at {@code /txn/tc-seq/<tcId>}. The v5 TC reserves txnIds in blocks: a
 * conditional update moves the counter past the block, and the TC hands out the ids of the block for {@code newTxn}
 * as a transaction's {@code leastSigBits}. A {@link org.apache.pulsar.client.api.transaction.TxnID} is never reused
 * (avoiding aborted-set key collisions in the participant-side visibility state). The ids can have gaps, and they are
 * only in ascending order within the broker that hands them out.
 *
 * @param next the first {@code leastSigBits} that isn't reserved yet
 */
public record TcSequence(long next) {
}
