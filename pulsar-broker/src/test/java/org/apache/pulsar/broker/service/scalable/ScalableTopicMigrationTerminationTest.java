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
package org.apache.pulsar.broker.service.scalable;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.ServletRequest;
import jakarta.servlet.ServletResponse;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import lombok.Cleanup;
import org.apache.pulsar.broker.PulsarService;
import org.apache.pulsar.broker.intercept.BrokerInterceptor;
import org.apache.pulsar.broker.service.scalable.ScalableTopicController.LegacyTopic;
import org.apache.pulsar.broker.service.ServerCnx;
import org.apache.pulsar.broker.service.persistent.PersistentTopic;
import org.apache.pulsar.broker.testcontext.PulsarTestContext;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.client.api.ProducerConsumerBase;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.v5.Message;
import org.apache.pulsar.client.api.v5.PulsarClient;
import org.apache.pulsar.client.api.v5.StreamConsumer;
import org.apache.pulsar.client.api.v5.schema.Schema;
import org.apache.pulsar.common.api.proto.BaseCommand;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.RetentionPolicies;
import org.awaitility.Awaitility;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

/**
 * A regular-to-scalable migration whose termination of the old topic fails after the scalable metadata was
 * committed.
 */
public class ScalableTopicMigrationTerminationTest extends ProducerConsumerBase {

    /** Number of "terminate" admin requests still to be failed. */
    private final AtomicInteger terminationsToFail = new AtomicInteger();
    /** The "terminate" requests received, failed ones included. */
    private final AtomicInteger terminationRequests = new AtomicInteger();
    private volatile int failureStatus = 500;
    /** Only requests whose path contains this are failed. */
    private volatile String failingPath = "";
    /** The first request whose path contains this is answered only once {@link #stuckRelease} is released. */
    private volatile String stuckPath;
    private volatile CountDownLatch stuckRelease;
    /** Whether the request for all partitions, which the migration sends, is failed. */
    private volatile boolean migrationTerminationFails;
    /** Whether the stats requests of regular topics are answered with 404. */
    private volatile boolean statsNotFound;

    @BeforeMethod(alwaysRun = true)
    @Override
    protected void setup() throws Exception {
        super.internalSetup();
        super.producerBaseSetup();
        terminationsToFail.set(0);
        terminationRequests.set(0);
        failureStatus = 500;
        failingPath = "";
        stuckPath = null;
        stuckRelease = new CountDownLatch(1);
        migrationTerminationFails = false;
        statsNotFound = false;
        admin.namespaces().setRetention("my-property/my-ns", new RetentionPolicies(0, 0));
    }

    @AfterMethod(alwaysRun = true)
    @Override
    protected void cleanup() throws Exception {
        super.internalCleanup();
    }

    @Override
    protected void customizeMainPulsarTestContextBuilder(PulsarTestContext.Builder builder) {
        builder.brokerInterceptor(new FailingTerminate());
    }

    /** The termination that the migrate request failed is repeated, and the old topic then refuses publishes. */
    @Test
    public void testOldTopicRefusesPublishOnceTerminationIsRepeated() throws Exception {
        String topic = newTopicName();
        @Cleanup
        PulsarClient v5 = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");

        migrate(topic, 1);

        // No consumer and no GC tick yet: the controller that the failed request created terminates.
        awaitTerminated(topic);
        assertThat(publish(v4Producer, "late")).isFalse();
        // A STREAM consumer can only subscribe once the topic is scalable.
        @Cleanup
        StreamConsumer<String> consumer = streamConsumer(v5, topic);
        receive(consumer, "before");
        @Cleanup
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                v5.newProducer(Schema.string()).topic(topic).create();
        v5Producer.newMessage().value("child").send();
        receive(consumer, "child");
    }

    /** A message published while the termination fails is delivered, and its topic kept, once it succeeds. */
    @Test
    public void testPublishWhileTerminationFailsReachesStreamConsumer() throws Exception {
        String topic = newTopicName();
        @Cleanup
        PulsarClient v5 = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");
        migrate(topic, Integer.MAX_VALUE);
        @Cleanup
        StreamConsumer<String> consumer = streamConsumer(v5, topic);
        receive(consumer, "before");

        assertThat(publish(v4Producer, "late")).isTrue();
        terminationsToFail.set(0);
        awaitRecorded(topic, LegacyTopic.TERMINATED);
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        assertThat(admin.topics().getList("my-property/my-ns")).contains(topic);
        receive(consumer, "late");
        @Cleanup
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                v5.newProducer(Schema.string()).topic(topic).create();
        v5Producer.newMessage().value("child").send();
        receive(consumer, "child");
    }

    /** The GC keeps the old topic while a subscription hasn't read what was published to it. */
    @Test
    public void testGcKeepsUnreadMessageOfOldTopic() throws Exception {
        String topic = newTopicName();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        admin.topics().createSubscription(topic, "unread-sub", org.apache.pulsar.client.api.MessageId.earliest);
        migrate(topic, Integer.MAX_VALUE);

        assertThat(publish(v4Producer, "late")).isTrue();
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        terminationsToFail.set(0);
        awaitRecorded(topic, LegacyTopic.TERMINATED);
        controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        assertThat(admin.topics().getList("my-property/my-ns")).contains(topic);

        @Cleanup
        org.apache.pulsar.client.api.Consumer<String> consumer =
                pulsarClient.newConsumer(org.apache.pulsar.client.api.Schema.STRING)
                        .topic(topic).subscriptionName("unread-sub")
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
        var message = consumer.receive(10, TimeUnit.SECONDS);
        assertThat(message).isNotNull();
        assertThat(message.getValue()).isEqualTo("late");
    }

    /** Both 404s can come from one stale lookup of the topic: its managed ledger tells that it exists. */
    @Test
    public void testStreamConsumerWaitsForTopicThatLooksGone() throws Exception {
        String topic = newTopicName();
        @Cleanup
        PulsarClient v5 = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");
        admin.topics().createSubscription(topic, "stream-sub", org.apache.pulsar.client.api.MessageId.earliest);
        failureStatus = 404;
        statsNotFound = true;
        migrate(topic, Integer.MAX_VALUE);
        awaitRecorded(topic, LegacyTopic.MISSING);

        @Cleanup
        StreamConsumer<String> consumer = streamConsumer(v5, topic);
        // Not acknowledged: the subscription hasn't read the old topic.
        receive(consumer, "before");
        @Cleanup
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                v5.newProducer(Schema.string()).topic(topic).create();
        v5Producer.newMessage().value("child").send();
        assertThat(consumer.receive(Duration.ofSeconds(8))).as("a child of an undrained segment").isNull();
    }

    @Test
    public void testGcKeepsTopicWithoutCursorsThatLooksGone() throws Exception {
        String topic = newTopicName();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");
        failureStatus = 404;
        statsNotFound = true;
        migrate(topic, Integer.MAX_VALUE);
        awaitRecorded(topic, LegacyTopic.MISSING);

        TopicName scalable = TopicName.get(topic).toScalableTopic();
        controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        assertThat(admin.topics().getList("my-property/my-ns")).contains(topic);
        assertThat(admin.scalableTopics().getMetadata(scalable.toString()).getSegments()).containsKey(0L);
    }

    /** With a termination that keeps failing, no segment is drained and nothing is deleted. */
    @Test
    public void testNothingIsDrainedOrDeletedWhileTerminationFails() throws Exception {
        String topic = newTopicName();
        @Cleanup
        PulsarClient v5 = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");
        failureStatus = 403;
        migrate(topic, Integer.MAX_VALUE);

        @Cleanup
        StreamConsumer<String> consumer = streamConsumer(v5, topic);
        receive(consumer, "before");
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        // The backlog is zero and the retention is zero: only the termination keeps the old segment.
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().getStats(topic)
                .getSubscriptions().get("stream-sub").getMsgBacklog()).isZero());
        for (int i = 0; i < 3; i++) {
            controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        }
        assertThat(admin.topics().getList("my-property/my-ns")).contains(topic);
        assertThat(admin.scalableTopics().getMetadata(scalable.toString()).getSegments()).containsKey(0L);
        @Cleanup
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                v5.newProducer(Schema.string()).topic(topic).create();
        v5Producer.newMessage().value("child").send();
        assertThat(consumer.receive(Duration.ofSeconds(5))).as("a child of an undrained segment").isNull();
        assertThat(publish(v4Producer, "late")).isTrue();
        receive(consumer, "late");

        terminationsToFail.set(0);
        receive(consumer, "child");
        assertThat(publish(v4Producer, "after termination")).isFalse();
    }

    @Test
    public void testNewControllerTerminatesOldTopic() throws Exception {
        String topic = newTopicName();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        migrate(topic, Integer.MAX_VALUE);
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        controller(scalable);
        pulsar.getBrokerService().getScalableTopicService().releaseController(scalable).get(10, TimeUnit.SECONDS);
        assertThat(oldTopic(topic).getManagedLedger().isTerminated()).isFalse();

        terminationsToFail.set(0);
        awaitRecorded(topic, LegacyTopic.TERMINATED);
        assertThat(oldTopic(topic).getManagedLedger().isTerminated()).isTrue();
        // The success is remembered: the GC sends no further request before it deletes the topic.
        int requests = terminationRequests.get();
        controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        assertThat(terminationRequests).hasValue(requests);
    }

    /**
     * Neither a consumer nor the GC looks at the partitions that the migration failed to terminate. The first
     * request for one partition isn't answered and several for the other fail: each is retried on its own, and
     * the unanswered attempt expires.
     */
    @Test
    public void testEachFailedPartitionIsTerminated() throws Exception {
        String topic = newTopicName();
        admin.topics().createPartitionedTopic(topic, 2);
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        stuckPath = "-partition-0/";
        failingPath = "-partition-1/";
        migrationTerminationFails = true;
        CountDownLatch release = stuckRelease;
        try {
            migrate(topic, 3);

            String stuck = TopicName.get(topic).getPartition(0).toString();
            awaitTerminated(TopicName.get(topic).getPartition(1).toString());
            assertThat(oldTopic(stuck).getManagedLedger().isTerminated()).isFalse();
            Awaitility.await().atMost(Duration.ofSeconds(60)).untilAsserted(
                    () -> assertThat(oldTopic(stuck).getManagedLedger().isTerminated()).isTrue());
        } finally {
            release.countDown();
        }
    }

    /** A 404 from the termination doesn't mean that the topic is gone while its stats are answered. */
    @Test
    public void testTopicNotFoundByTerminationButByStatsIsKept() throws Exception {
        String topic = newTopicName();
        @Cleanup
        PulsarClient v5 = PulsarClient.builder().serviceUrl(pulsar.getBrokerServiceUrl()).build();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        v4Producer.send("before");
        failureStatus = 404;
        migrate(topic, Integer.MAX_VALUE);

        @Cleanup
        StreamConsumer<String> consumer = streamConsumer(v5, topic);
        receive(consumer, "before");
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        Awaitility.await().untilAsserted(() -> assertThat(admin.topics().getStats(topic)
                .getSubscriptions().get("stream-sub").getMsgBacklog()).isZero());
        // The retry comes at the longest delay, and neither the GC nor the drain checks send a request.
        awaitRecorded(topic, LegacyTopic.MISSING);
        int requests = terminationRequests.get();
        for (int i = 0; i < 3; i++) {
            controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
        }
        @Cleanup
        org.apache.pulsar.client.api.v5.Producer<String> v5Producer =
                v5.newProducer(Schema.string()).topic(topic).create();
        v5Producer.newMessage().value("child").send();
        assertThat(consumer.receive(Duration.ofSeconds(5))).as("a child of an undrained segment").isNull();
        assertThat(terminationRequests).hasValue(requests);
        assertThat(admin.topics().getList("my-property/my-ns")).contains(topic);
        assertThat(admin.scalableTopics().getMetadata(scalable.toString()).getSegments()).containsKey(0L);
    }

    @Test
    public void testNoRetryAfterControllerIsReleased() throws Exception {
        String topic = newTopicName();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);
        migrate(topic, Integer.MAX_VALUE);
        TopicName scalable = TopicName.get(topic).toScalableTopic();
        ScalableTopicController controller = controller(scalable);
        // A retry that isn't about to run: no attempt is in flight then.
        AtomicReference<ScheduledFuture<?>> retry = new AtomicReference<>();
        Awaitility.await().pollInterval(Duration.ofMillis(50)).until(() -> {
            var retries = controller.legacyTerminationRetries();
            retry.set(retries.isEmpty() ? null : retries.get(0));
            return retry.get() != null && retry.get().getDelay(TimeUnit.MILLISECONDS) > 500;
        });
        pulsar.getBrokerService().getScalableTopicService().releaseController(scalable).get(10, TimeUnit.SECONDS);
        assertThat(retry.get().isCancelled()).isTrue();
        int requests = terminationRequests.get();
        Awaitility.await().during(Duration.ofSeconds(5)).atMost(Duration.ofSeconds(10))
                .until(() -> terminationRequests.get() == requests);
    }

    @Test
    public void testDeletedOldTopicIsPruned() throws Exception {
        String topic = newTopicName();
        admin.topics().createNonPartitionedTopic(topic);
        migrate(topic, Integer.MAX_VALUE);
        admin.topics().delete(topic, true);
        terminationsToFail.set(0);

        TopicName scalable = TopicName.get(topic).toScalableTopic();
        // A retry can still be in flight for the first tick.
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            controller(scalable).runGcTickAsync().get(30, TimeUnit.SECONDS);
            assertThat(admin.scalableTopics().getMetadata(scalable.toString()).getSegments()).doesNotContainKey(0L);
        });
    }

    @Test
    public void testRejectedMigrationTerminatesNothing() throws Exception {
        String topic = newTopicName();
        @Cleanup
        org.apache.pulsar.client.api.Producer<String> v4Producer = v4Producer(topic);

        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(topic, false))
                .isInstanceOf(PulsarAdminException.ConflictException.class);

        assertThatThrownBy(() -> controller(TopicName.get(topic).toScalableTopic()))
                .isInstanceOf(Exception.class);
        assertThat(publish(v4Producer, "still writable")).isTrue();
        assertThat(terminationRequests).hasValue(0);
    }

    private org.apache.pulsar.client.api.Producer<String> v4Producer(String topic) throws Exception {
        return pulsarClient.newProducer(org.apache.pulsar.client.api.Schema.STRING)
                .topic(topic).enableBatching(false).sendTimeout(10, TimeUnit.SECONDS).create();
    }

    private static StreamConsumer<String> streamConsumer(PulsarClient client, String topic) throws Exception {
        return client.newStreamConsumer(Schema.string())
                .topic(topic).subscriptionName("stream-sub")
                .subscriptionInitialPosition(
                        org.apache.pulsar.client.api.v5.config.SubscriptionInitialPosition.EARLIEST)
                .subscribe();
    }

    /** Migrate, with the first {@code failures} terminate requests failing. */
    private void migrate(String topic, int failures) {
        terminationsToFail.set(failures);
        assertThatThrownBy(() -> admin.scalableTopics().migrateToScalable(topic, true))
                .isInstanceOf(PulsarAdminException.class)
                .hasMessageContaining("injected termination failure");
        // The migration was committed all the same.
        assertThatCode(() -> admin.scalableTopics().getMetadata(TopicName.get(topic).toScalableTopic().toString()))
                .doesNotThrowAnyException();
    }

    /** Whether the topic accepts the message: false if it is terminated, and any other failure is thrown. */
    private static boolean publish(org.apache.pulsar.client.api.Producer<String> producer, String value)
            throws PulsarClientException {
        try {
            producer.send(value);
            return true;
        } catch (PulsarClientException.TopicTerminatedException e) {
            return false;
        }
    }

    private static void receive(StreamConsumer<String> consumer, String value) throws Exception {
        Message<String> message = consumer.receive(Duration.ofSeconds(30));
        assertThat(message).as(value).isNotNull();
        assertThat(message.value()).isEqualTo(value);
        consumer.acknowledgeCumulative(message.id());
    }

    private PersistentTopic oldTopic(String topic) throws Exception {
        return (PersistentTopic) pulsar.getBrokerService().getTopicIfExists(topic)
                .get(10, TimeUnit.SECONDS).orElseThrow();
    }

    private void awaitTerminated(String topic) {
        Awaitility.await().untilAsserted(
                () -> assertThat(oldTopic(topic).getManagedLedger().isTerminated()).isTrue());
    }

    private void awaitRecorded(String topic, LegacyTopic state) {
        Awaitility.await().untilAsserted(() -> assertThat(
                controller(TopicName.get(topic).toScalableTopic()).legacyTopicStates()).containsOnly(state));
    }

    private ScalableTopicController controller(TopicName scalable) throws Exception {
        ScalableTopicController controller = pulsar.getBrokerService().getScalableTopicService()
                .getOrCreateController(scalable).get(10, TimeUnit.SECONDS);
        Awaitility.await().until(controller::isLeader);
        return controller;
    }

    /** Answers the next "terminate" admin request with an error, before it reaches the topic. */
    private final class FailingTerminate implements BrokerInterceptor {
        @Override
        public void onFilter(ServletRequest request, ServletResponse response, FilterChain chain)
                throws IOException, ServletException {
            String path = ((HttpServletRequest) request).getRequestURI();
            if (migrationTerminationFails && path.endsWith("/terminate/partitions")) {
                ((HttpServletResponse) response).sendError(500, "injected termination failure");
                return;
            }
            if (statsNotFound && path.contains("/persistent/") && path.endsWith("/stats")) {
                ((HttpServletResponse) response).sendError(404, "injected stats failure");
                return;
            }
            String stuck = stuckPath;
            if (stuck != null && path.endsWith("/terminate") && path.contains(stuck)) {
                stuckPath = null;
                try {
                    stuckRelease.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                ((HttpServletResponse) response).sendError(500, "injected termination failure");
                return;
            }
            if (path.endsWith("/terminate")) {
                terminationRequests.incrementAndGet();
                if (path.contains(failingPath) && terminationsToFail.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                    ((HttpServletResponse) response).sendError(failureStatus, "injected termination failure");
                    return;
                }
            }
            chain.doFilter(request, response);
        }

        @Override
        public void onPulsarCommand(BaseCommand command, ServerCnx cnx) {
        }

        @Override
        public void onConnectionClosed(ServerCnx cnx) {
        }

        @Override
        public void onWebserviceRequest(ServletRequest request) {
        }

        @Override
        public void onWebserviceResponse(ServletRequest request, ServletResponse response) {
        }

        @Override
        public void initialize(PulsarService pulsarService) {
        }

        @Override
        public void close() {
        }
    }
}
