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
package org.apache.pulsar.client.api;

import static org.assertj.core.api.Assertions.assertThat;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import lombok.Cleanup;
import org.apache.pulsar.broker.service.SharedPulsarBaseTest;
import org.apache.pulsar.common.api.proto.MessageMetadata;
import org.assertj.core.api.SoftAssertions;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

/** The producer keeps a batch that fails to be encrypted once, and builds it again with its next flush. */
@Test(groups = "broker-api")
public class FailedBatchBuildTest extends SharedPulsarBaseTest {

    @DataProvider
    public Object[][] builders() {
        return new Object[][] {{BatcherBuilder.DEFAULT}, {BatcherBuilder.KEY_BASED}};
    }

    /** The batch had one message when it failed. A message that joins it must not get the fields of the first one. */
    @Test(dataProvider = "builders")
    public void messageThatJoinsTheFailedBatch(BatcherBuilder builder) throws Exception {
        String topic = newTopicName();
        @Cleanup
        Producer<String> producer = newProducer(topic, builder, "");
        @Cleanup
        Consumer<String> consumer = newConsumer(topic);

        CompletableFuture<MessageId> tombstone =
                producer.newMessage().key("a").value(null).eventTime(42).sendAsync();
        producer.flushAsync();
        assertThat(tombstone).isNotDone();
        producer.newMessage().key("a").value("second").sendAsync();
        producer.flush();

        Message<String> first = consumer.receive(5, TimeUnit.SECONDS);
        Message<String> second = consumer.receive(5, TimeUnit.SECONDS);
        assertThat(first).isNotNull();
        assertThat(second).isNotNull();
        SoftAssertions softly = new SoftAssertions();
        softly.assertThat(first.getValue()).as("value of the tombstone").isNull();
        softly.assertThat(first.getEventTime()).as("event time of the tombstone").isEqualTo(42);
        softly.assertThat(second.getValue()).as("value of the second message").isEqualTo("second");
        softly.assertThat(second.getEventTime()).as("event time of the second message").isZero();
        softly.assertAll();
    }

    /**
     * A delayed message isn't batched, and flushes the batch before it. When that fails, the delayed message must not
     * go first: the broker's deduplication would then drop the batch, whose sends would still succeed.
     */
    @Test(dataProvider = "builders")
    public void messageThatIsNotBatched(BatcherBuilder builder) throws Exception {
        String topic = newTopicName();
        admin.namespaces().setDeduplicationStatus(getNamespace(), true);
        @Cleanup
        Producer<String> producer = newProducer(topic, builder, "batched");
        @Cleanup
        Consumer<String> consumer = newConsumer(topic);

        CompletableFuture<MessageId> batched = producer.newMessage().key("a").value("batched").sendAsync();
        CompletableFuture<MessageId> delayed =
                producer.newMessage().key("a").value("delayed").deliverAt(System.currentTimeMillis() + 1).sendAsync();
        producer.flush();
        CompletableFuture<MessageId> last =
                producer.newMessage().key("a").value("last").deliverAt(System.currentTimeMillis() + 1).sendAsync();
        producer.flush();

        List<String> received = new ArrayList<>();
        for (var m = consumer.receive(5, TimeUnit.SECONDS); m != null; m = consumer.receive(2, TimeUnit.SECONDS)) {
            received.add(m.getValue());
        }
        List<String> successful = new ArrayList<>();
        for (var send : List.of(batched, delayed, last)) {
            if (send.handle((id, e) -> e == null).get(5, TimeUnit.SECONDS)) {
                successful.add(send == batched ? "batched" : send == delayed ? "delayed" : "last");
            }
        }
        assertThat(successful).containsExactly("batched", "last");
        assertThat(received).as("the messages whose sends succeeded, in order").isEqualTo(successful);
    }

    /** The message fills the batch at once, and nothing is sent or flushed after it. */
    @Test(dataProvider = "builders")
    public void fullBatchIsBuiltAgainWithoutAnotherMessage(BatcherBuilder builder) throws Exception {
        String topic = newTopicName();
        // With the default delay, the flush that a new producer schedules has already run
        @Cleanup
        Producer<String> producer = newProducerBuilder(topic, builder, "only").batchingMaxMessages(1).create();
        @Cleanup
        Consumer<String> consumer = newConsumer(topic);

        assertThat(producer.newMessage().key("a").value("only").sendAsync()).succeedsWithin(10, TimeUnit.SECONDS);
        assertThat(consumer.receive(5, TimeUnit.SECONDS).getValue()).isEqualTo("only");
    }

    /** The default publish delay is a millisecond, and every attempt logs a warning with a stack trace. */
    @Test(dataProvider = "buildersAndMessagesPerBatch")
    public void batchThatNeverBuildsIsNotRetriedAllTheTime(BatcherBuilder builder, int messagesPerBatch)
            throws Exception {
        CryptoFailing crypto = new CryptoFailing("only", Integer.MAX_VALUE);
        @Cleanup
        Producer<String> producer = newProducerBuilder(newTopicName(), builder, "only").messageCrypto(crypto)
                .batchingMaxMessages(messagesPerBatch).sendTimeout(2, TimeUnit.SECONDS).create();

        assertThat(producer.newMessage().key("a").value("only").sendAsync()).failsWithin(10, TimeUnit.SECONDS);
        assertThat(crypto.attempts.get()).as("attempts to build the batch").isBetween(2, 50);
    }

    @DataProvider
    public Object[][] buildersAndMessagesPerBatch() {
        return new Object[][] {{BatcherBuilder.DEFAULT, 1}, {BatcherBuilder.DEFAULT, 10},
                {BatcherBuilder.KEY_BASED, 1}, {BatcherBuilder.KEY_BASED, 10}};
    }

    private Producer<String> newProducer(String topic, BatcherBuilder builder, String failingPayload)
            throws Exception {
        return newProducerBuilder(topic, builder, failingPayload)
                .batchingMaxPublishDelay(1, TimeUnit.MINUTES).create();
    }

    private ProducerBuilder<String> newProducerBuilder(String topic, BatcherBuilder builder, String failingPayload) {
        return pulsarClient.newProducer(Schema.STRING).topic(topic).batcherBuilder(builder)
                .addEncryptionKey("key").cryptoKeyReader(new NoKeys())
                .messageCrypto(new CryptoFailing(failingPayload, 1));
    }

    private Consumer<String> newConsumer(String topic) throws Exception {
        return pulsarClient.newConsumer(Schema.STRING).topic(topic).subscriptionName("sub")
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest).subscribe();
    }

    private static class NoKeys implements CryptoKeyReader {
        @Override
        public EncryptionKeyInfo getPublicKey(String keyName, Map<String, String> metadata) {
            return new EncryptionKeyInfo();
        }

        @Override
        public EncryptionKeyInfo getPrivateKey(String keyName, Map<String, String> metadata) {
            return new EncryptionKeyInfo();
        }
    }

    /** Copies the payload without naming a key, so that a consumer can read it as an unencrypted one. */
    private static class CryptoFailing implements MessageCrypto<MessageMetadata, MessageMetadata> {
        private final AtomicInteger attempts = new AtomicInteger();
        private final String failingPayload;
        private final int failures;

        CryptoFailing(String failingPayload, int failures) {
            this.failingPayload = failingPayload;
            this.failures = failures;
        }

        @Override
        public void addPublicKeyCipher(Set<String> keyNames, CryptoKeyReader keyReader) {
        }

        @Override
        public boolean removeKeyCipher(String keyName) {
            return true;
        }

        @Override
        public int getMaxOutputSize(int inputLen) {
            return inputLen;
        }

        @Override
        public void encrypt(Set<String> encKeys, CryptoKeyReader keyReader, Supplier<MessageMetadata> metadata,
                            ByteBuffer payload, ByteBuffer outBuffer) throws PulsarClientException {
            String text = StandardCharsets.UTF_8.decode(payload.duplicate()).toString();
            if (text.contains(failingPayload) && attempts.incrementAndGet() <= failures) {
                throw new PulsarClientException.CryptoException("injected");
            }
            outBuffer.put(payload);
            outBuffer.flip();
        }

        @Override
        public boolean decrypt(Supplier<MessageMetadata> metadata, ByteBuffer payload, ByteBuffer outBuffer,
                               CryptoKeyReader keyReader) {
            throw new UnsupportedOperationException();
        }
    }
}
