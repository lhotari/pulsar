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
package org.apache.pulsar.broker.service;

import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelPromise;
import io.netty.util.ReferenceCountUtil;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.pulsar.client.impl.ClientCnx;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.common.protocol.ByteBufPair;

/**
 * Takes all answers of the broker away from a client's connection, and all messages after the first ones from the
 * broker. When the connection is closed, the producer connects again and sends all its messages again.
 */
public final class LostAnswersHandler extends ChannelDuplexHandler {

    private final AtomicInteger messagesToPass;

    private LostAnswersHandler(int messagesToPass) {
        this.messagesToPass = new AtomicInteger(messagesToPass);
    }

    /** Applies to the current connection of the producer. A chunk and a batch count as one message. */
    public static void loseAnswers(ProducerImpl<?> producer, int messagesToPass) {
        loseAnswers(producer.getClientCnx(), messagesToPass);
    }

    public static void loseAnswers(ClientCnx clientCnx, int messagesToPass) {
        ChannelHandlerContext cnx = clientCnx.ctx();
        cnx.pipeline().addBefore(cnx.name(), "lost-answers", new LostAnswersHandler(messagesToPass));
    }

    @Override
    public void channelRead(ChannelHandlerContext ctx, Object msg) {
        ReferenceCountUtil.release(msg);
    }

    @Override
    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise) {
        if (msg instanceof ByteBufPair && messagesToPass.getAndDecrement() <= 0) {
            ReferenceCountUtil.release(msg);
        } else {
            ctx.write(msg, promise);
        }
    }
}
