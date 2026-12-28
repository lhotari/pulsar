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
package org.apache.pulsar.client.impl;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.AdditionalAnswers.delegatesTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.flush.FlushConsolidationHandler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.EventExecutor;
import java.io.IOException;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.LongStream;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.pulsar.client.api.BatchMessageContainer;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.TopicMetadata;
import org.apache.pulsar.client.impl.conf.ClientConfigurationData;
import org.apache.pulsar.client.impl.conf.ProducerConfigurationData;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.api.proto.CommandSend;
import org.apache.pulsar.common.protocol.ByteBufPair;
import org.apache.pulsar.common.protocol.Commands;
import org.apache.pulsar.common.protocol.schema.BytesSchemaVersion;
import org.apache.pulsar.common.protocol.schema.SchemaVersion;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/**
 * The times at which producers of one connection send their batches, on a clock that only the test moves. Times are in
 * microseconds since the start. The grid of the first connection starts at 0, and its points are 1000 apart.
 */
public class ProducerAlignBatchFlushesTest {
    private static final int DELAY = 1000;
    private static final int STEP = 10;
    /** A producer waits this long until it builds a batch again that it couldn't build. */
    private static final int RETRY_DELAY = 100_000;

    /** A batch that was written. */
    private record Sent(long producerId, long time, int messages) {
    }

    /** A call that schedules a flush timer. */
    private record Scheduled(long time, TimeUnit unit) {
    }

    private final List<Connection> connections = new ArrayList<>();
    private final List<ProducerImpl<byte[]>> producers = new ArrayList<>();
    private final List<Sent> sent = new ArrayList<>();
    private final List<Scheduled> scheduled = new ArrayList<>();
    private final Map<Long, Long> lastSequenceIds = new HashMap<>();
    private long time;
    /** What the clock shows at the time 0. */
    private long clockStart;
    private TestClient client;

    @BeforeMethod
    public void openClient() throws Exception {
        time = 0;
        clockStart = TimeUnit.SECONDS.toNanos(5);
        lastSequenceIds.clear();
        connections.clear();
        producers.clear();
        sent.clear();
        scheduled.clear();
        client = new TestClient();
        client.next = new Connection(0);
    }

    @AfterMethod(alwaysRun = true)
    public void closeClient() throws Exception {
        List<CompletableFuture<Void>> closes = producers.stream().map(ProducerImpl::closeAsync).toList();
        connections.forEach(connection -> {
            connection.channel.finishAndReleaseAll();
            connection.unflushed.forEach(ReferenceCountUtil::release);
            connection.written.forEach(ReferenceCountUtil::release);
        });
        for (CompletableFuture<Void> close : closes) {
            close.get(5, TimeUnit.SECONDS);
        }
        client.close();
    }

    @DataProvider
    public Object[][] waits() {
        long hour = TimeUnit.HOURS.toNanos(1);
        return new Object[][] {
                // now, origin, delay, wait
                {0L, 0L, 1000L, 1000L}, {1L, 0L, 1000L, 999L}, {999L, 0L, 1000L, 1L}, {1000L, 0L, 1000L, 1000L},
                {5L, 7L, 1000L, 2L}, {-2007L, -7L, 1000L, 1000L}, {-2006L, -7L, 1000L, 999L},
                // The clock's value wraps between the origin and now
                {Long.MIN_VALUE + 2, Long.MAX_VALUE - 2, 1000L, 995L},
                {Long.MAX_VALUE, Long.MAX_VALUE - 10, 1000L, 990L},
                {12345L, 0L, 1L, 1L}, {hour + 5, 5L, hour, hour}, {hour + 6, 5L, hour, hour - 1},
        };
    }

    @Test(dataProvider = "waits")
    public void testWaitIsAboveZeroAndAtMostTheDelay(long now, long origin, long delay, long wait) {
        assertThat(BatchFlushGrid.nanosUntilNextPoint(now, origin, delay)).isEqualTo(wait);
        long last = BatchFlushGrid.lastPoint(now, origin, delay);
        assertThat(now - last).isEqualTo(delay - wait);
        assertThat(BatchFlushGrid.nanosUntilNextPoint(last, origin, delay)).isEqualTo(delay);
    }

    @Test
    public void testMessageAfterPauseIsSentAtNextPoint() throws Exception {
        ProducerImpl<byte[]> producer = twoProducers(true).get(0);
        for (int phase = 0; phase < DELAY; phase += 50) {
            long pointBefore = time + 5 * DELAY;
            runUntil(pointBefore + phase);
            sent.clear();
            send(producer);
            runUntil(time + 3 * DELAY);
            assertThat(sent).as("phase %s", phase)
                    .containsExactly(new Sent(producer.producerId, pointBefore + DELAY, 1));
            runUntil(pointBefore + 4 * DELAY);
        }
    }

    @DataProvider
    public Object[][] switchedOn() {
        return new Object[][] {{true}, {false}};
    }

    @Test(dataProvider = "switchedOn")
    public void testBatchesOfTwoProducersShareFlush(boolean aligned) throws Exception {
        List<ProducerImpl<byte[]>> both = twoProducers(aligned);
        connections.get(0).flushes.clear();
        runUntil(10_200);
        send(both.get(0));
        runUntil(10_600);
        send(both.get(1));
        runUntil(15_000);

        assertThat(sent).extracting(Sent::time).containsExactlyElementsOf(
                aligned ? List.of(11_000L, 11_000L) : List.of(11_200L, 11_600L));
        assertThat(connections.get(0).flushes).containsExactlyElementsOf(
                aligned ? List.of(11_000L) : List.of(11_200L, 11_600L));
    }

    /** Starts between two points, so the producer first has to get to the grid. */
    @Test
    public void testSteadyProducerSendsOncePerDelay() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(350);
        steady(producer, 350 + 5 * DELAY, 100);
        producer.flushAsync();
        steady(producer, time + 2 * DELAY, 100);
        sent.clear();
        scheduled.clear();
        steady(producer, time + 100 * DELAY, 100);

        assertThat(sent).hasSizeBetween(99, 101).allSatisfy(batch -> {
            assertThat(batch.time % DELAY).isZero();
            assertThat(batch.messages).isEqualTo(10);
        });
        assertThat(scheduled).hasSizeBetween(99, 101)
                .allSatisfy(timer -> assertThat(timer.unit.toMicros(timer.time)).isGreaterThanOrEqualTo(DELAY / 2));
    }

    /** The first run of the producer's timer is between two points. That must not keep it off the grid. */
    @Test
    public void testProducerThatStartsBetweenPointsSendsAtThem() throws Exception {
        producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_350);
        scheduled.clear();
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        steady(producer, 30_350, DELAY / 2);

        // Messages at 350 and 850 of each period
        assertThat(sent).extracting(Sent::time).containsExactlyElementsOf(
                LongStream.rangeClosed(11, 30).mapToObj(period -> period * DELAY).toList());
        assertThat(sent).extracting(Sent::messages).containsOnly(2);
        // One for the first message, and one for the next batch after each batch
        assertThat(scheduled).hasSize(1 + sent.size());
    }

    @Test
    public void testMessageAfterFullBatchWaitsForTheDelay() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 3, BatcherBuilder.DEFAULT);
        producer(true, DELAY, 3, BatcherBuilder.DEFAULT);
        runUntil(10_350);
        for (int i = 0; i < 3; i++) {
            send(producer);
        }
        runUntil(10_400);
        send(producer);
        runUntil(11_500);
        // Behind the send at 11,350, and back on the grid
        send(producer);
        runUntil(15_000);

        long id = producer.producerId;
        assertThat(sent).containsExactly(new Sent(id, 10_350, 3), new Sent(id, 11_350, 1), new Sent(id, 12_000, 1));
    }

    @Test
    public void testMessageRightAfterPointWaitsLessThanTheDelay() throws Exception {
        ProducerImpl<byte[]> producer = twoProducers(true).get(0);
        runUntil(10_100);
        send(producer);
        runUntil(11_050);
        send(producer);
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L, 12_000L);
    }

    /** An event loop runs a timer a little after its time. That must not put off the timers after it. */
    @Test
    public void testLateTimerDoesNotDelayTheNextOnes() throws Exception {
        ProducerImpl<byte[]> producer = twoProducers(true).get(0);
        runUntil(10_300);
        scheduled.clear();
        send(producer);
        for (int point = 11_000; point < 20_000; point += DELAY) {
            // Not equally late, so that a send is followed by one less than a delay after it
            int late = point / DELAY % 2 == 0 ? STEP : 4 * STEP;
            runUntil(point - STEP);
            step(STEP + late);
            assertThat(sent).last().isEqualTo(new Sent(producer.producerId, point + late, 1));
            send(producer);
        }
        assertThat(sent).hasSize(9);
        // One for the first message, and one after each send, for the next point
        assertThat(scheduled).hasSize(10).last()
                .isEqualTo(new Scheduled(TimeUnit.MICROSECONDS.toNanos(DELAY - 4 * STEP), TimeUnit.NANOSECONDS));
    }

    @Test
    public void testTimerThatIsLateByMoreThanTheDelay() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_300);
        send(producer);
        step(3_200);
        assertThat(sent).extracting(Sent::time).containsExactly(13_500L);
        send(producer);
        runUntil(20_000);
        assertThat(sent).extracting(Sent::time).containsExactly(13_500L, 14_000L);
    }

    @DataProvider
    public Object[][] delays() {
        return new Object[][] {{DELAY, 1000, false}, {DELAY, 4, false}, {DELAY, 4, true}, {3 * DELAY, 1000, true},
                {730, 5, true}, {150 * DELAY, 1000, false}, {150 * DELAY, 40, true}};
    }

    /** Whatever sends the batches: the timer, a full batch or a flush. */
    @Test(dataProvider = "delays")
    public void testNoMessageWaitsLongerThanTheDelay(int delay, int maxMessages, boolean flushes) throws Exception {
        ProducerImpl<byte[]> producer = producer(true, delay, maxMessages, BatcherBuilder.DEFAULT);
        Random random = new Random(delay + maxMessages);
        Queue<Long> unsent = new ArrayDeque<>();
        int checked = 0;
        for (int i = 0; i < 1000 || !unsent.isEmpty(); i++) {
            if (i < 1000) {
                send(producer);
                unsent.add(time);
                if (flushes && random.nextInt(10) == 0) {
                    producer.flushAsync();
                }
            }
            // Up to three delays, but mostly much less
            double pause = random.nextDouble();
            runUntil(time + STEP * (1 + (long) (3.0 * delay / STEP * pause * pause * pause)));
            while (checked < sent.size()) {
                Sent batch = sent.get(checked++);
                for (int message = 0; message < batch.messages; message++) {
                    assertThat(batch.time - unsent.remove()).isBetween(0L, (long) delay);
                }
            }
            if (!unsent.isEmpty()) {
                assertThat(time - unsent.peek()).as("still waits").isLessThanOrEqualTo(delay);
            }
        }
    }

    @Test
    public void testProducersKeepTheirOwnDelays() throws Exception {
        ProducerImpl<byte[]> fast = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        ProducerImpl<byte[]> slow = producer(true, 2_300, 1000, BatcherBuilder.DEFAULT);
        runUntil(9_000);
        Random random = new Random(1);
        List<Long> fastSends = new ArrayList<>();
        List<Long> slowSends = new ArrayList<>();
        while (time < 209_000) {
            if (random.nextInt(60) == 0) {
                send(fast);
                fastSends.add(time);
            }
            if (random.nextInt(60) == 0) {
                send(slow);
                slowSends.add(time);
            }
            runUntil(time + STEP);
        }
        runUntil(time + 10_000);
        assertWaits(fast, fastSends, DELAY);
        assertWaits(slow, slowSends, 2_300);
    }

    @Test
    public void testProducerAloneOnItsConnectionAligns() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_300);
        send(producer);
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L);
    }

    @Test
    public void testAlignedProducerDoesNotChangeTheOthers() throws Exception {
        ProducerImpl<byte[]> aligned = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        ProducerImpl<byte[]> other = producer(false, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_300);
        send(aligned);
        send(other);
        runUntil(15_000);
        assertThat(sent).containsExactly(new Sent(aligned.producerId, 11_000, 1),
                new Sent(other.producerId, 11_300, 1));
    }

    @Test
    public void testSettingIsReadWhenTheProducerIsCreated() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        // As a builder does that is used again
        producer.getConfiguration().setBatchingAlignFlushes(false);
        runUntil(10_300);
        send(producer);
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L);
    }

    /** A producer that connects with a pending message doesn't start its timer until it has written it. */
    @Test
    public void testFirstBatchBehindPendingMessageWaitsAtMostTheDelay() throws Exception {
        runUntil(10_000);
        ProducerImpl<byte[]> producer = create(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        // Not batched, so it is pending when the producer connects
        producer.newMessage().value(new byte[10]).deliverAfter(1, TimeUnit.HOURS).sendAsync();
        runUntil(10_300);
        send(producer);
        client.next.completeCreation();
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(10_300L, 11_000L);
    }

    /** Sent from the callback of the creation, so that the producer's first timer could only run during it. */
    @Test
    public void testFirstBatchAfterSchemaRegistrationWaitsAtMostTheDelay() throws Exception {
        runUntil(10_300);
        ProducerImpl<byte[]> producer = create(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        Connection connection = client.next;
        producer.producerCreatedFuture().thenAccept(created -> {
            producer.newMessage(Schema.STRING).value("other schema").sendAsync();
            send(producer);
        });
        connection.completeCreation();
        runUntil(10_400);
        assertThat(sent).isEmpty();
        connection.receive(Commands.newGetOrCreateSchemaResponse(connection.schemas.remove(0),
                BytesSchemaVersion.of(new byte[] {1})));
        runUntil(15_000);
        assertThat(sent).last().isEqualTo(new Sent(producer.producerId, 11_000, 1));
        assertThat(sent).hasSize(2).first().extracting(Sent::time).isEqualTo(10_400L);
    }

    @Test
    public void testTimerThatRunsDuringSchemaRegistration() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        Connection connection = connections.get(0);
        runUntil(10_300);
        send(producer);
        producer.newMessage(Schema.STRING).value("other schema").sendAsync();
        send(producer);
        runUntil(11_400);
        assertThat(sent).extracting(Sent::time).containsExactly(10_300L);
        connection.receive(Commands.newGetOrCreateSchemaResponse(connection.schemas.remove(0),
                BytesSchemaVersion.of(new byte[] {1})));
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(10_300L, 11_400L, 12_000L);
    }

    @DataProvider
    public Object[][] failedBuilds() {
        return new Object[][] {{false}, {true}};
    }

    /** The callback runs before the producer has finished its start, which must not flush or arm a second timer. */
    @Test(dataProvider = "failedBuilds")
    public void testMessageFromCallbackOfTheCreation(boolean failedBuild) throws Exception {
        connections.get(0).phase = 370;
        runUntil(10_400);
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = create(true, DELAY, 1000,
                failedBuild ? failing(builds, 1) : BatcherBuilder.DEFAULT);
        producer.producerCreatedFuture().thenAccept(created -> send(producer));
        client.next.completeCreation();
        assertThat(scheduled).hasSize(1);
        runUntil(3 * RETRY_DELAY);
        assertThat(sent).containsExactly(
                new Sent(producer.producerId, 11_370 + (failedBuild ? RETRY_DELAY : 0), 1));
        assertThat(builds).hasValue(failedBuild ? 2 : 0);
    }

    /** The recorded time of a send is 0, which is also its value before the first one. */
    @Test
    public void testGridPointWhereTheClockShowsZero() throws Exception {
        clockStart = -TimeUnit.MICROSECONDS.toNanos(11_000);
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_300);
        send(producer);
        runUntil(11_100);
        send(producer);
        runUntil(15_000);
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L, 12_000L);
    }

    @Test
    public void testConnectionsHaveTheirOwnOrigins() {
        long hour = TimeUnit.HOURS.toNanos(1);
        long before = System.nanoTime();
        List<Long> ages = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            ClientCnx cnx = new ClientCnx(client.instrumentProvider(), client.getConfiguration(),
                    client.eventLoopGroup());
            ages.add(System.nanoTime() - cnx.batchFlushOriginNanos());
        }
        long elapsed = System.nanoTime() - before;
        assertThat(ages).doesNotHaveDuplicates().allSatisfy(age -> assertThat(age).isBetween(0L, hour + elapsed));
        // Not only the times of the creations differ
        assertThat(Math.abs(ages.get(0) - ages.get(1)) + Math.abs(ages.get(1) - ages.get(2)))
                .isGreaterThan(elapsed);
    }

    /**
     * The round-robin router stays on one partition for 10 delays. A change of partition between two points makes one
     * more batch, and no flush is saved: the reason why the setting is off by default.
     */
    @Test(dataProvider = "roundRobin")
    public void testRoundRobinRouterGetsOneMoreBatchPerPartitionSwitch(boolean aligned, int phase, int batches)
            throws Exception {
        connections.get(0).phase = phase;
        int partitions = 4;
        for (int i = 0; i < partitions; i++) {
            producer(aligned, DELAY, 1000, BatcherBuilder.DEFAULT);
        }
        Clock clock = mock(Clock.class);
        doAnswer(__ -> time / 1000).when(clock).millis();
        RoundRobinPartitionMessageRouterImpl router = new RoundRobinPartitionMessageRouterImpl(
                HashingScheme.JavaStringHash, 0, true, 10, clock);
        TopicMetadata topic = new TopicMetadataImpl(partitions);
        runUntil(20_000);
        connections.get(0).flushes.clear();
        int switches = 20;
        while (time < 20_000 + switches * 10 * DELAY) {
            TypedMessageBuilderImpl<byte[]> message =
                    (TypedMessageBuilderImpl<byte[]>) producers.get(0).newMessage().value(new byte[10]);
            send(producers.get(router.choosePartition(message.getMessage(), topic)));
            runUntil(time + 100);
        }
        runUntil(time + 5 * DELAY);
        assertThat(sent.stream().mapToInt(Sent::messages).sum()).isEqualTo(switches * 100);
        assertThat(sent).hasSize(switches * batches);
        assertThat(connections.get(0).flushes).hasSizeBetween(switches * 10, switches * 10 + 1);
    }

    @DataProvider
    public Object[][] roundRobin() {
        return new Object[][] {{false, 0, 10}, {true, 0, 10}, {true, 300, 11}, {true, 500, 11}, {true, 900, 11}};
    }

    @DataProvider
    public Object[][] reconnects() {
        return new Object[][] {{false, false}, {false, true}, {true, false}, {true, true}};
    }

    @Test(dataProvider = "reconnects")
    public void testReconnect(boolean sameConnection, boolean pendingMessage) throws Exception {
        producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(10_300);
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        send(producer);
        runUntil(12_000);
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L);

        Connection first = connections.get(0);
        runUntil(20_200);
        sent.clear();
        send(producer);
        // The broker closes both while a timer is pending
        for (ProducerImpl<byte[]> each : producers) {
            first.receive(Commands.newCloseProducer(each.producerId, -1));
        }
        if (!sameConnection) {
            client.next = new Connection(370);
        }
        if (pendingMessage) {
            // Not batched, so it closes the batch before it, and both are pending
            producer.newMessage().value(new byte[10]).deliverAfter(1, TimeUnit.HOURS).sendAsync();
        }
        send(producer);
        runUntil(20_500);
        for (ProducerImpl<byte[]> each : producers) {
            each.getConnectionHandler().grabCnx();
            client.next.completeCreation();
        }
        runUntil(time + 3 * DELAY);
        assertThat(sent.stream().mapToInt(Sent::messages).sum()).isEqualTo(pendingMessage ? 3 : 2);
        assertThat(sent).allSatisfy(batch -> assertThat(batch.time).isBetween(20_500L, 20_500L + DELAY));

        runUntil(30_700);
        sent.clear();
        send(producer);
        runUntil(time + 2 * DELAY);
        assertThat(sent).extracting(Sent::time).containsExactly(sameConnection ? 31_000L : 31_370L);
    }

    /** Nothing is pending, so only the reconnect can arm a timer for the batch. */
    @Test(dataProvider = "connectionsAfterReconnect")
    public void testReconnectAfterTheTimerRanWithoutConnection(boolean sameConnection) throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        runUntil(20_200);
        send(producer);
        connections.get(0).receive(Commands.newCloseProducer(producer.producerId, -1));
        if (!sameConnection) {
            client.next = new Connection(370);
        }
        runUntil(21_500);
        assertThat(sent).isEmpty();
        producer.getConnectionHandler().grabCnx();
        client.next.completeCreation();
        runUntil(time + 3 * DELAY);
        assertThat(sent).containsExactly(new Sent(producer.producerId, sameConnection ? 22_000 : 22_370, 1));
    }

    @Test
    public void testUnacknowledgedBatchIsSentAgainAfterReconnect() throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.DEFAULT);
        Connection first = connections.get(0);
        first.acknowledges = false;
        runUntil(10_300);
        CompletableFuture<MessageId> unacknowledged = producer.newMessage().value(new byte[10]).sendAsync();
        runUntil(11_200);
        send(producer);
        first.receive(Commands.newCloseProducer(producer.producerId, -1));
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L);
        assertThat(unacknowledged).isNotDone();

        client.next = new Connection(370);
        lastSequenceIds.clear();
        sent.clear();
        producer.getConnectionHandler().grabCnx();
        client.next.completeCreation();
        // The batch from before, then the timer of the first connection, then the points of the second one
        steady(producer, 15_300, DELAY / 2);
        assertThat(unacknowledged).isCompleted();
        assertThat(sent).extracting(Sent::time).startsWith(11_200L, 12_000L);
        assertThat(sent.stream().skip(2)).isNotEmpty()
                .allSatisfy(batch -> assertThat(batch.time % DELAY).isEqualTo(370));
    }

    @Test
    public void testSwitchedOffSchedulesAsBefore() throws Exception {
        List<ProducerImpl<byte[]>> both = twoProducers(false);
        Scheduled atOnce = new Scheduled(0, TimeUnit.MICROSECONDS);
        Scheduled delay = new Scheduled(DELAY, TimeUnit.MICROSECONDS);
        assertThat(scheduled).containsExactly(atOnce, delay, atOnce, delay);
        scheduled.clear();
        runUntil(10_300);
        send(both.get(0));
        assertThat(scheduled).containsExactly(delay);
        runUntil(11_310);
        assertThat(scheduled).containsExactly(delay, delay);
        runUntil(11_800);
        both.get(0).newMessage().value(new byte[10]).sendAsync();
        both.get(0).flushAsync();
        runUntil(20_000);
        // The timer at 12,300 finds the send at 11,800
        assertThat(scheduled).containsExactly(delay, delay, new Scheduled(500, TimeUnit.MICROSECONDS));
        assertThat(sent).extracting(Sent::time).containsExactly(11_300L, 11_800L);
    }

    /** Builds that fail. Each entry is the number of a build, from 1. */
    private static BatcherBuilder failing(AtomicInteger builds, Integer... failures) {
        return new BatcherBuilder() {
            @Override
            public BatchMessageContainer build() {
                return new BatchMessageContainerImpl() {
                    @Override
                    public ProducerImpl.OpSendMsg createOpSendMsg() throws IOException {
                        if (List.of(failures).contains(builds.incrementAndGet())) {
                            throw new IOException("injected");
                        }
                        return super.createOpSendMsg();
                    }
                };
            }
        };
    }

    /** The time of the retry is exact, not a grid point. */
    @Test
    public void testFailedBuildIsRepeatedAfterTheRetryDelay() throws Exception {
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = producer(true, 700, 1000, failing(builds, 1, 2));
        runUntil(10_300);
        send(producer);
        runUntil(10_500 + 3 * RETRY_DELAY);
        assertThat(sent).containsExactly(new Sent(producer.producerId, 10_500 + 2 * RETRY_DELAY, 1));
        assertThat(builds).hasValue(3);
        send(producer);
        runUntil(time + 5 * DELAY);
        assertThat(sent).hasSize(2).last().satisfies(batch -> assertThat(batch.time % 700).isZero());
    }

    @Test
    public void testFailedBuildIsRepeatedAfterALongPublishDelay() throws Exception {
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = producer(true, 2 * RETRY_DELAY, 1000, failing(builds, 1));
        runUntil(10_300);
        send(producer);
        runUntil(5 * RETRY_DELAY);
        assertThat(sent).extracting(Sent::time).containsExactly(4L * RETRY_DELAY);
        assertThat(scheduled).contains(new Scheduled(2L * RETRY_DELAY, TimeUnit.MICROSECONDS));
    }

    @DataProvider
    public Object[][] connectionsAfterReconnect() {
        return new Object[][] {{true}, {false}};
    }

    /** The retry stays at its time, and the producer reaches the grid of the new connection after it. */
    @Test(dataProvider = "connectionsAfterReconnect")
    public void testReconnectWhileRetryIsPending(boolean sameConnection) throws Exception {
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, failing(builds, 1));
        runUntil(10_300);
        send(producer);
        runUntil(20_200);
        assertThat(builds).hasValue(1);
        assertThat(sent).isEmpty();
        connections.get(0).receive(Commands.newCloseProducer(producer.producerId, -1));
        if (!sameConnection) {
            client.next = new Connection(370);
        }
        runUntil(20_500);
        producer.getConnectionHandler().grabCnx();
        client.next.completeCreation();
        runUntil(11_000 + 2 * RETRY_DELAY);
        assertThat(sent).containsExactly(new Sent(producer.producerId, 11_000 + RETRY_DELAY, 1));
        assertThat(builds).hasValue(2);

        runUntil(time + 300);
        sent.clear();
        long point = time - 300 + (sameConnection ? DELAY : 370);
        send(producer);
        runUntil(time + 2 * DELAY);
        assertThat(sent).containsExactly(new Sent(producer.producerId, point, 1));
    }

    @Test
    public void testPendingTimerRepeatsFailedFlush() throws Exception {
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, failing(builds, 1));
        runUntil(10_300);
        send(producer);
        runUntil(10_500);
        producer.flushAsync();
        assertThat(builds).hasValue(1);
        runUntil(15_000);
        // The timer at 11,000 waits until a delay after the flush
        assertThat(sent).extracting(Sent::time).containsExactly(11_500L);
    }

    @DataProvider
    public Object[][] flushesBeforeTheRetry() {
        return new Object[][] {
                // flush, next message, sent at
                {20_000, 30_000, 111_000}, {110_500, 110_800, 111_500}};
    }

    /** The next message waits for the retry that is still pending, or for its own delay if that is longer. */
    @Test(dataProvider = "flushesBeforeTheRetry")
    public void testMessageAfterFlushOfBatchThatFailedBefore(int flush, int message, long expected) throws Exception {
        AtomicInteger builds = new AtomicInteger();
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, failing(builds, 1));
        runUntil(10_300);
        send(producer);
        runUntil(flush);
        assertThat(sent).isEmpty();
        producer.flushAsync();
        runUntil(message);
        send(producer);
        runUntil(120_000);
        assertThat(sent).extracting(Sent::time).containsExactly((long) flush, expected);
    }

    @DataProvider
    public Object[][] flushesInCallback() {
        return new Object[][] {{false}, {true}};
    }

    /** The first entry of the flush fails, and its callback sends again before the second one is written. */
    @Test(dataProvider = "flushesInCallback")
    public void testMessageFromCallbackOfTheTimersFlush(boolean flushes) throws Exception {
        ProducerImpl<byte[]> producer = producer(true, DELAY, 1000, BatcherBuilder.KEY_BASED);
        runUntil(10_300);
        CompletableFuture<MessageId> tooLarge = producer.newMessage().key("a").value(new byte[10])
                .property("large", "x".repeat(6 * 1024 * 1024)).sendAsync();
        AtomicReference<CompletableFuture<MessageId>> resent = new AtomicReference<>();
        tooLarge.whenComplete((id, e) -> {
            resent.set(producer.newMessage().key("a").value(new byte[10]).sendAsync());
            if (flushes) {
                producer.flushAsync();
            }
        });
        CompletableFuture<MessageId> second = producer.newMessage().key("b").value(new byte[10]).sendAsync();
        runUntil(15_000);
        assertThat(tooLarge).isCompletedExceptionally();
        assertThat(second).isCompleted();
        assertThat(resent.get()).isCompleted();
        // The flush in the callback doesn't overtake the second entry, see the check of the sequence IDs
        assertThat(sent).extracting(Sent::time).containsExactly(11_000L, flushes ? 11_000L : 12_000L);
    }

    @Test
    public void testFlushAndCloseWithPendingTimer() throws Exception {
        List<ProducerImpl<byte[]>> both = twoProducers(true);
        ProducerImpl<byte[]> producer = both.get(0);
        runUntil(10_300);
        send(producer);
        producer.flushAsync();
        runUntil(10_310);
        assertThat(sent).extracting(Sent::time).containsExactly(10_300L);

        // Waits for its timer when the producer is closed
        CompletableFuture<MessageId> unsent = producer.newMessage().value(new byte[10]).sendAsync();
        CompletableFuture<Void> closed = producer.closeAsync();
        runUntil(15_000);
        Connection connection = connections.get(0);
        connection.channel.checkException();
        assertThat(sent).hasSize(1);
        assertThat(closed).isNotDone();
        connection.receive(Commands.newSuccess(connection.closes.remove(0)));
        assertThat(closed).isCompleted();
        assertThat(unsent).failsWithin(0, TimeUnit.SECONDS).withThrowableThat()
                .withCauseInstanceOf(PulsarClientException.AlreadyClosedException.class);

        runUntil(15_300);
        send(both.get(1));
        runUntil(20_000);
        assertThat(sent).hasSize(2).last().isEqualTo(new Sent(both.get(1).producerId, 16_000, 1));
    }

    /** Every message is sent within the delay, and at a point of its own producer. */
    private void assertWaits(ProducerImpl<byte[]> producer, List<Long> messages, int delay) {
        int next = 0;
        for (Sent batch : sent) {
            if (batch.producerId == producer.producerId) {
                assertThat(batch.time % delay).isZero();
                for (int i = 0; i < batch.messages; i++) {
                    assertThat(batch.time - messages.get(next++)).isBetween(0L, (long) delay);
                }
            }
        }
        assertThat(next).isEqualTo(messages.size()).isGreaterThan(100);
    }

    private void steady(ProducerImpl<byte[]> producer, long end, int interval) throws Exception {
        while (time < end) {
            send(producer);
            runUntil(time + interval);
        }
    }

    private static void send(ProducerImpl<byte[]> producer) {
        producer.newMessage().value(new byte[10]).sendAsync();
    }

    private List<ProducerImpl<byte[]>> twoProducers(boolean aligned) throws Exception {
        producer(aligned, DELAY, 1000, BatcherBuilder.DEFAULT);
        producer(aligned, DELAY, 1000, BatcherBuilder.DEFAULT);
        return producers;
    }

    private ProducerImpl<byte[]> producer(boolean aligned, int delay, int maxMessages, BatcherBuilder batcher) {
        ProducerImpl<byte[]> producer = create(aligned, delay, maxMessages, batcher);
        client.next.completeCreation();
        assertThat(producer.producerCreatedFuture()).isCompleted();
        return producer;
    }

    /** Not connected yet. */
    private ProducerImpl<byte[]> create(boolean aligned, int delay, int maxMessages, BatcherBuilder batcher) {
        ProducerConfigurationData conf = new ProducerConfigurationData();
        conf.setSendTimeoutMs(0);
        // A test sends before the producer is connected, and a message needs the name
        conf.setProducerName("test-producer");
        conf.setBatchingMaxPublishDelayMicros(delay);
        conf.setBatchingMaxMessages(maxMessages);
        conf.setBatcherBuilder(batcher);
        conf.setBatchingAlignFlushes(aligned);
        ProducerImpl<byte[]> producer = new ProducerImpl<>(client, "persistent://public/default/aligned", conf,
                new CompletableFuture<>(), 0, Schema.BYTES, null, Optional.empty()) {
            @Override
            long nanoTime() {
                return clockStart + TimeUnit.MICROSECONDS.toNanos(time);
            }
        };
        producers.add(producer);
        return producer;
    }

    private void runUntil(long end) throws Exception {
        connections.forEach(Connection::run);
        while (time < end) {
            step(STEP);
        }
    }

    private void step(int length) throws Exception {
        time += length;
        for (Connection connection : connections) {
            connection.channel.advanceTimeBy(length, TimeUnit.MICROSECONDS);
            connection.run();
        }
    }

    private static BaseCommand parse(ByteBuf frame) {
        frame.skipBytes(Integer.BYTES);
        int size = frame.readInt();
        BaseCommand command = new BaseCommand();
        command.parseFrom(frame, size);
        command.materialize();
        return command;
    }

    /** A real connection handler on an embedded channel, whose timers and tasks run only when the test says so. */
    private final class Connection {
        private final List<Long> flushes = new ArrayList<>();
        private final List<Object> unflushed = new ArrayList<>();
        private final Queue<Object> written = new ArrayDeque<>();
        private final List<Long> creations = new ArrayList<>();
        private final List<Long> closes = new ArrayList<>();
        private final EmbeddedChannel channel;
        private final List<Long> schemas = new ArrayList<>();
        private final ClientCnx cnx;
        /** Where its grid starts. */
        private int phase;
        private boolean acknowledges = true;

        Connection(int phase) {
            this.phase = phase;
            cnx = new ClientCnx(client.instrumentProvider(), client.getConfiguration(), client.eventLoopGroup()) {
                private ChannelHandlerContext recording;

                @Override
                long batchFlushOriginNanos() {
                    return clockStart + TimeUnit.MICROSECONDS.toNanos(Connection.this.phase);
                }

                @Override
                public ChannelHandlerContext ctx() {
                    ChannelHandlerContext ctx = super.ctx();
                    if (recording == null && ctx != null) {
                        EventExecutor executor = mock(EventExecutor.class, delegatesTo(ctx.executor()));
                        doAnswer(invocation -> {
                            scheduled.add(new Scheduled(invocation.getArgument(1), invocation.getArgument(2)));
                            return ctx.executor().schedule(invocation.<Runnable>getArgument(0),
                                    invocation.getArgument(1), invocation.getArgument(2));
                        }).when(executor).schedule(any(Runnable.class), anyLong(), any());
                        recording = mock(ChannelHandlerContext.class, delegatesTo(ctx));
                        doReturn(executor).when(recording).executor();
                    }
                    return recording;
                }
            };
            channel = new EmbeddedChannel();
            channel.freezeTime();
            // In place of the socket. The embedded channel runs waiting tasks within a write, so the consolidated flush
            // would run between the write and the flush of the next producer. An event loop doesn't do that.
            channel.pipeline().addLast(new ChannelOutboundHandlerAdapter() {
                @Override
                public void write(ChannelHandlerContext ctx, Object message, ChannelPromise promise) {
                    unflushed.add(message);
                    promise.trySuccess();
                }

                @Override
                public void flush(ChannelHandlerContext ctx) {
                    flushes.add(time);
                    written.addAll(unflushed);
                    unflushed.clear();
                }
            }, new FlushConsolidationHandler(1024, true), cnx);
            channel.pipeline().fireChannelActive();
            run();
            receive(Commands.newConnected(Commands.getCurrentProtocolVersion(), false, false));
            connections.add(this);
        }

        void receive(ByteBuf frame) {
            channel.pipeline().fireChannelRead(frame.skipBytes(Integer.BYTES));
            // The consolidation holds the flushes back until then
            channel.pipeline().fireChannelReadComplete();
            channel.checkException();
        }

        void completeCreation() {
            run();
            assertThat(creations).hasSize(1);
            receive(Commands.newProducerSuccess(creations.remove(0), "test-producer", SchemaVersion.Empty));
            run();
        }

        void run() {
            // It runs the queued tasks before the timers that are due: the second call writes what the timers send
            channel.runPendingTasks();
            channel.runPendingTasks();
            Object message;
            while ((message = written.poll()) != null) {
                try {
                    // A copy of the indexes, since the producer keeps the buffer until the acknowledgment
                    BaseCommand command = parse(message instanceof ByteBufPair pair ? pair.getFirst().duplicate()
                            : (ByteBuf) message);
                    if (command.getType() == BaseCommand.Type.SEND) {
                        CommandSend send = command.getSend();
                        // In order, and nothing twice
                        assertThat(send.getSequenceId())
                                .isGreaterThan(lastSequenceIds.getOrDefault(send.getProducerId(), -1L));
                        // A command of one message doesn't have the highest sequence ID
                        lastSequenceIds.put(send.getProducerId(),
                                Math.max(send.getSequenceId(), send.getHighestSequenceId()));
                        sent.add(new Sent(send.getProducerId(), time, send.getNumMessages()));
                        if (acknowledges) {
                            cnx.producers.get(send.getProducerId()).ackReceived(cnx, send.getSequenceId(),
                                    send.getHighestSequenceId(), 1, sent.size());
                        }
                    } else if (command.getType() == BaseCommand.Type.PRODUCER) {
                        creations.add(command.getProducer().getRequestId());
                    } else if (command.getType() == BaseCommand.Type.GET_OR_CREATE_SCHEMA) {
                        schemas.add(command.getGetOrCreateSchema().getRequestId());
                    } else if (command.getType() == BaseCommand.Type.CLOSE_PRODUCER) {
                        closes.add(command.getCloseProducer().getRequestId());
                    }
                } finally {
                    ReferenceCountUtil.release(message);
                }
            }
        }
    }

    private static final class TestClient extends PulsarClientImpl {
        private Connection next;

        TestClient() throws PulsarClientException {
            super(configuration());
        }

        private static ClientConfigurationData configuration() {
            ClientConfigurationData conf = new ClientConfigurationData();
            conf.setServiceUrl("pulsar://localhost:6650");
            conf.setNumIoThreads(1);
            conf.setNumListenerThreads(1);
            conf.setStatsIntervalSeconds(0);
            conf.setKeepAliveIntervalSeconds(0);
            conf.setInitialBackoffIntervalNanos(TimeUnit.HOURS.toNanos(1));
            conf.setMaxBackoffIntervalNanos(TimeUnit.HOURS.toNanos(1));
            return conf;
        }

        @Override
        public CompletableFuture<Pair<ClientCnx, Boolean>> getConnection(String topic,
                                                                         int randomKeyForSelectConnection) {
            return CompletableFuture.completedFuture(Pair.of(next.cnx, false));
        }
    }
}
