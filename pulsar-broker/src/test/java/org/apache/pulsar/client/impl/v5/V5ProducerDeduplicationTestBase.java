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

import io.netty.buffer.ByteBuf;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.stream.IntStream;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.V5ClientBaseTest;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;

/** Helpers of the tests of V5 sends whose segment is split or merged while they are pending. */
public abstract class V5ProducerDeduplicationTestBase extends V5ClientBaseTest {

    static List<Channel> connections(PulsarClient client) throws Exception {
        List<Channel> channels = new ArrayList<>();
        for (CompletableFuture<ClientCnx> cnx : ((PulsarClientV5) client).v4Client().getCnxPool().getConnections()) {
            channels.add(cnx.get(10, TimeUnit.SECONDS).ctx().channel());
        }
        return channels;
    }

    List<Long> activeSegmentIds(String topic) throws Exception {
        return admin.scalableTopics().getMetadata(topic).getSegments().values().stream()
                .filter(ScalableTopicMetadata.SegmentInfo::isActive)
                .map(ScalableTopicMetadata.SegmentInfo::getSegmentId)
                .sorted()
                .toList();
    }

    PersistentTopic segmentTopic(String topic, long segmentId) throws Exception {
        String name = SegmentTopicName.fromParent(TopicName.get(topic), hashRange(topic, segmentId), segmentId)
                .toString();
        return (PersistentTopic) getTopicReference(name).orElseThrow();
    }

    List<String> keysPerActiveSegment(String topic) throws Exception {
        List<String> keys = new ArrayList<>();
        for (long id : activeSegmentIds(topic)) {
            HashRange range = hashRange(topic, id);
            keys.add(IntStream.range(0, 10_000).mapToObj(i -> "key-" + i)
                    .filter(key -> range.contains(SegmentRouter.hash(key)))
                    .findFirst().orElseThrow());
        }
        return keys;
    }

    private HashRange hashRange(String topic, long segmentId) throws Exception {
        var range = admin.scalableTopics().getMetadata(topic).getSegments().get(segmentId).getHashRange();
        return HashRange.of(range.getStart(), range.getEnd());
    }

    boolean ownsHash(String topic, long segmentId, int hash) throws Exception {
        return hashRange(topic, segmentId).contains(hash);
    }

    record Held(String kind, ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
    }

    /**
     * Sits before the client's connection handler and holds back the frames it is told to. Outbound frames are
     * what the handler writes, inbound frames what it is about to read.
     */
    static final class FrameControl extends ChannelDuplexHandler {
        final List<Held> held = new CopyOnWriteArrayList<>();
        volatile Predicate<BaseCommand> holdOutbound = cmd -> false;
        volatile Predicate<BaseCommand> holdInbound = cmd -> false;
        private ChannelHandlerContext context;

        @Override
        public void handlerAdded(ChannelHandlerContext ctx) {
            context = ctx;
        }

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) throws Exception {
            ByteBuf buf = msg instanceof ByteBufPair pair ? pair.getFirst() : (ByteBuf) msg;
            // total size, command size, command
            BaseCommand cmd = parse(buf, buf.readerIndex() + 4);
            boolean hold = holdOutbound.test(cmd);
            if (hold) {
                held.add(new Held("out " + cmd.getType(), ctx, msg, promise));
            } else {
                ctx.write(msg, promise);
            }
        }

        @Override
        public void channelRead(ChannelHandlerContext ctx, Object msg) throws Exception {
            // the frame decoder stripped the total size
            BaseCommand cmd = parse((ByteBuf) msg, ((ByteBuf) msg).readerIndex());
            boolean hold = holdInbound.test(cmd);
            if (hold) {
                held.add(new Held("in " + cmd.getType(), ctx, msg, null));
            } else {
                ctx.fireChannelRead(msg);
            }
        }

        private static BaseCommand parse(ByteBuf buf, int commandSizeIndex) {
            int size = buf.getInt(commandSizeIndex);
            BaseCommand cmd = new BaseCommand();
            cmd.parseFrom(buf.slice(commandSizeIndex + 4, size), size);
            return cmd;
        }

        void release() throws Exception {
            holdOutbound = cmd -> false;
            holdInbound = cmd -> false;
            context.executor().submit(() -> {
                for (Held frame : held) {
                    if (frame.promise() == null) {
                        frame.ctx().fireChannelRead(frame.msg());
                        frame.ctx().fireChannelReadComplete();
                    } else {
                        frame.ctx().write(frame.msg(), frame.promise());
                        frame.ctx().flush();
                    }
                }
                held.clear();
            }).get(10, TimeUnit.SECONDS);
        }

        /** Delivers the held frames of one kind, discards the others, and holds nothing more. */
        void releaseOnly(String kind) throws Exception {
            context.executor().submit(() -> {
                held.stream().filter(frame -> !frame.kind().equals(kind))
                        .forEach(frame -> ReferenceCountUtil.release(frame.msg()));
                held.removeIf(frame -> !frame.kind().equals(kind));
            }).get(10, TimeUnit.SECONDS);
            release();
        }

        void discard() throws Exception {
            context.executor().submit(() -> {
                held.forEach(frame -> ReferenceCountUtil.release(frame.msg()));
                held.clear();
            }).get(10, TimeUnit.SECONDS);
        }
    }
}
