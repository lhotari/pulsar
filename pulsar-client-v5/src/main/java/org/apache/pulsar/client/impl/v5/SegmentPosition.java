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

import java.util.HashMap;
import java.util.Map;
import org.apache.pulsar.client.api.MessageId;

/**
 * An entry of a position vector: how far a segment had been delivered when the vector was captured.
 *
 * @param messageId  the latest message delivered from the segment
 * @param attachment identifies the {@link SegmentAttachment} that delivered it, without keeping it alive: an
 *                   application can hold on to message ids for as long as it likes. An ack applies only to this
 *                   attachment, since the position says nothing about what another one has delivered. Null in an id
 *                   that was restored with {@link MessageIdV5#fromByteArray}, or that wasn't delivered by a stream
 *                   consumer.
 * @param sequence   the number of messages that the attachment had delivered. Unlike the message ids, it follows the
 *                   order of delivery: a message with a delivery delay, for example, comes after later ones.
 */
record SegmentPosition(MessageId messageId, SegmentAttachment.Token attachment, long sequence) {

    static SegmentPosition withoutAttachment(MessageId messageId) {
        return new SegmentPosition(messageId, null, 0);
    }

    static Map<Long, SegmentPosition> withoutAttachment(Map<Long, MessageId> messageIds) {
        if (messageIds.isEmpty()) {
            return Map.of();
        }
        Map<Long, SegmentPosition> positions = new HashMap<>();
        messageIds.forEach((segmentId, messageId) -> positions.put(segmentId, withoutAttachment(messageId)));
        return Map.copyOf(positions);
    }

    static Map<Long, MessageId> messageIds(Map<Long, SegmentPosition> positions) {
        Map<Long, MessageId> messageIds = new HashMap<>();
        positions.forEach((segmentId, position) -> messageIds.put(segmentId, position.messageId()));
        return messageIds;
    }
}
