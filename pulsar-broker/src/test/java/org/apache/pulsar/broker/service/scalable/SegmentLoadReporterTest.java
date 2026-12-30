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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import org.apache.pulsar.broker.ServiceConfiguration;
import org.apache.pulsar.broker.resources.ScalableTopicMetadata;
import org.apache.pulsar.broker.resources.ScalableTopicResources;
import org.apache.pulsar.broker.service.scalable.SegmentOwnerMetrics.LoadReportResult;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.scalable.SegmentLoadStats;
import org.apache.pulsar.metadata.api.CacheGetResult;
import org.apache.pulsar.metadata.api.MetadataStoreConfig;
import org.apache.pulsar.metadata.api.extended.MetadataStoreExtended;
import org.apache.pulsar.metadata.impl.LocalMemoryMetadataStore;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

public class SegmentLoadReporterTest {

    private static final double THRESHOLD = 0.25;
    private static final ServiceConfiguration CONF = new ServiceConfiguration();
    private static final AutoScaleConfig LIMITS = AutoScaleConfig.fromBrokerConfig(CONF);
    private static final TopicName TOPIC = TopicName.get("topic://tenant/ns/my-topic");

    private MetadataStoreExtended store;
    private ScalableTopicResources resources;
    private SegmentLoadReporter reporter;

    @BeforeMethod
    public void setUp() throws Exception {
        store = new LocalMemoryMetadataStore("memory:local", MetadataStoreConfig.builder().build());
        resources = new ScalableTopicResources(store, 30);
        reporter = new SegmentLoadReporter(resources, THRESHOLD);
        // The reporter writes nothing for a topic with no record.
        resources.createScalableTopicAsync(TOPIC, ScalableTopicController.createInitialMetadata(1, 4, Map.of()))
                .get();
    }

    @AfterMethod(alwaysRun = true)
    public void tearDown() throws Exception {
        if (store != null) {
            store.close();
        }
    }

    private static SegmentLoadStats stats(double msgIn) {
        return new SegmentLoadStats(msgIn, 0, 0, 0);
    }

    @Test
    public void testReportOutcomeMetrics() throws Exception {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        var measured = new SegmentLoadReporter(resources, () -> THRESHOLD, () -> SegmentLoadStats.ZERO, metrics);
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1100)).get()).isFalse();
        measured.forget(TOPIC, 0);
        // An unchanged first sample on a new owner must also be counted as unchanged.
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1100)).get()).isFalse();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(2000)).get()).isTrue();
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.WRITTEN);
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.UNCHANGED);
        verifyNoMoreInteractions(metrics);
    }

    @Test
    public void testFailedReadAndWriteCountOnceAndAllowRetry() throws Exception {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        ScalableTopicResources failing = spy(resources);
        var measured = new SegmentLoadReporter(failing, () -> THRESHOLD, () -> SegmentLoadStats.ZERO, metrics);
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("read failed")),
                CompletableFuture.completedFuture(Optional.empty()))
                .when(failing).getSegmentLoadAsync(TOPIC, 0);
        assertThatThrownBy(() -> measured.reportIfChanged(TOPIC, 0, stats(1000)).join())
                .hasRootCauseMessage("read failed");
        doReturn(CompletableFuture.failedFuture(new IllegalStateException("write failed")),
                CompletableFuture.completedFuture(null))
                .when(failing).reportSegmentLoadAsync(any(), anyLong(), any());
        assertThatThrownBy(() -> measured.reportIfChanged(TOPIC, 0, stats(1000)).join())
                .hasRootCauseMessage("write failed");
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isTrue();
        assertThat(measured.reportIfChanged(TOPIC, 0, stats(1000)).get()).isFalse();
        verify(metrics, times(2)).recordLoadReport(LoadReportResult.FAILED);
        verify(metrics).recordLoadReport(LoadReportResult.WRITTEN);
        verify(metrics).recordLoadReport(LoadReportResult.UNCHANGED);
        verifyNoMoreInteractions(metrics);
    }

    @Test
    public void testSynchronousSamplingFailureIsReturnedAndCounted() {
        SegmentOwnerMetrics metrics = mock(SegmentOwnerMetrics.class);
        var measured = new SegmentLoadReporter(resources, () -> {
            throw new IllegalStateException("threshold failed");
        }, () -> SegmentLoadStats.ZERO, metrics);
        CompletableFuture<Boolean> report = measured.reportIfChanged(TOPIC, 0, stats(1));
        assertThatThrownBy(report::join).hasRootCauseMessage("threshold failed");
        verify(metrics).recordLoadReport(LoadReportResult.FAILED);
        verifyNoMoreInteractions(metrics);
    }

    // --- the minimum change ---

    @Test
    public void testChangesOfSmallRatesArentWritten() throws Exception {
        SegmentLoadReporter reporter = reporter(CONF);
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(0)).get()).as("The first one").isTrue();
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(10)).get()).isFalse();
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(11)).get()).isTrue();
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(1)).get()).isFalse();
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(0)).get()).isTrue();
        // A segment that got quiet and then busy isn't taken for one that was quiet all the time
        for (double rate : new double[] {900, 0, 1_050}) {
            assertThat(reporter.reportIfChanged(TOPIC, 0, stats(rate)).get()).isTrue();
        }
    }

    @Test
    public void testEachRateHasItsMinimumChange() {
        SegmentLoadStats min = SegmentLoadReporter.minChange(CONF);
        assertThat(min).isEqualTo(new SegmentLoadStats(10, 50_000, 50, 250_000));
        for (double part : new double[] {1, 1.1}) {
            boolean written = part > 1;
            assertThat(changed(new SegmentLoadStats(10 * part, 0, 0, 0), min)).isEqualTo(written);
            assertThat(changed(new SegmentLoadStats(0, 50_000 * part, 0, 0), min)).isEqualTo(written);
            assertThat(changed(new SegmentLoadStats(0, 0, 50 * part, 0), min)).isEqualTo(written);
            assertThat(changed(new SegmentLoadStats(0, 0, 0, 250_000 * part), min)).isEqualTo(written);
        }
        // More than the minimum, but not more than the relative threshold
        assertThat(SegmentLoadReporter.isMaterialChange(stats(1_000), stats(1_100), THRESHOLD, min)).isFalse();
    }

    @Test
    public void testOneRateHasToPassBothConditions() {
        // In: more than the minimum, but only 17 %. Out: from zero, but less than the minimum
        assertThat(SegmentLoadReporter.isMaterialChange(new SegmentLoadStats(900, 0, 0, 0),
                new SegmentLoadStats(1_050, 0, 1, 0), THRESHOLD, SegmentLoadReporter.minChange(CONF))).isFalse();
    }

    private static boolean changed(SegmentLoadStats fromZero, SegmentLoadStats min) {
        boolean up = SegmentLoadReporter.isMaterialChange(SegmentLoadStats.ZERO, fromZero, THRESHOLD, min);
        assertThat(SegmentLoadReporter.isMaterialChange(fromZero, SegmentLoadStats.ZERO, THRESHOLD, min)).isEqualTo(up);
        return up;
    }

    @Test
    public void testMinimumChangeFollowsTheBrokersLimits() throws Exception {
        ServiceConfiguration conf = new ServiceConfiguration();
        SegmentLoadReporter reporter = reporter(conf);
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(1)).get()).isTrue();
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(2)).get()).isFalse();
        conf.setScalableTopicMergeMsgRateInThreshold(50);
        assertThat(reporter.reportIfChanged(TOPIC, 0, stats(2)).get()).isTrue();
    }

    private SegmentLoadReporter reporter(ServiceConfiguration conf) {
        return new SegmentLoadReporter(resources, () -> THRESHOLD, () -> SegmentLoadReporter.minChange(conf), null);
    }

    // --- with the merge pass ---

    @DataProvider
    public static Object[][] messagesPerMinute() {
        // Each segment's mean, and whether the messages come at random times
        return new Object[][] {{6, false}, {6, true}, {30, false}, {30, true}, {300, true}};
    }

    /**
     * Two neighbours that carried load and are nearly quiet since then have to be merged, although each minute has
     * another number of messages. The merge pass takes a record's age as the time that the segment has been cold.
     */
    @Test(dataProvider = "messagesPerMinute")
    public void testNearlyQuietSegmentsAreMerged(int messagesPerMinute, boolean random) throws Exception {
        TopicName topic = TopicName.get("topic://tenant/ns/quiet-topic");
        ScalableTopicMetadata metadata = ScalableTopicController.createInitialMetadata(2, 4, Map.of());
        resources.createScalableTopicAsync(topic, metadata).get();
        SegmentLayout layout = SegmentLayout.fromMetadata(metadata);
        SegmentLoadReporter reporter = reporter(CONF);
        // Below every merge limit from the first quiet minute on, so the window ends in the sixth one
        int windowMinutes = (int) LIMITS.mergeWindow().toMinutes();
        Random arrivals = new Random(1);
        Map<Long, Long> modifiedAtMs = new HashMap<>();
        long nowMs = 0;
        for (long segment = 0; segment < 2; segment++) {
            assertThat(reporter.reportIfChanged(topic, segment, load(5_000)).get()).isTrue();
            modifiedAtMs.put(segment, nowMs);
        }
        int minute = 0;
        int writes = 0;
        AutoScaleDecision decision;
        do {
            minute++;
            // The broker calculates the rates once a minute and looks at them every 10 s
            double[] rates = new double[2];
            for (int segment = 0; segment < 2; segment++) {
                rates[segment] = (random ? poisson(arrivals, messagesPerMinute) : messagesPerMinute) / 60.0;
            }
            for (int look = 0; look < 6; look++) {
                nowMs += 10_000;
                for (long segment = 0; segment < 2; segment++) {
                    if (reporter.reportIfChanged(topic, segment, load(rates[(int) segment])).get()) {
                        modifiedAtMs.put(segment, nowMs);
                        writes++;
                    }
                }
            }
            Map<Long, SegmentLoadSample> samples = new HashMap<>();
            for (long segment = 0; segment < 2; segment++) {
                samples.put(segment, new SegmentLoadSample(
                        resources.getSegmentLoadAsync(topic, segment).get().orElseThrow().getValue(),
                        modifiedAtMs.get(segment)));
            }
            decision = decide(layout, samples, nowMs);
        } while (decision instanceof AutoScaleDecision.NoAction && minute < 60);

        String after = "after " + minute + " min and " + writes + " writes";
        assertThat(decision).as(after).isInstanceOf(AutoScaleDecision.Merge.class);
        assertThat(minute).as(after).isEqualTo(windowMinutes + 1);
        assertThat(writes).as("One record for each segment").isEqualTo(2);
        // The first quiet sample came after 10 s
        long windowEndsMs = 10_000 + LIMITS.mergeWindow().toMillis();
        Map<Long, SegmentLoadSample> samples = Map.of(0L, new SegmentLoadSample(load(0.1), modifiedAtMs.get(0L)),
                1L, new SegmentLoadSample(load(0.1), modifiedAtMs.get(1L)));
        assertThat(decide(layout, samples, windowEndsMs - 1)).isInstanceOf(AutoScaleDecision.NoAction.class);
        assertThat(decide(layout, samples, windowEndsMs)).isInstanceOf(AutoScaleDecision.Merge.class);
    }

    private static AutoScaleDecision decide(SegmentLayout layout, Map<Long, SegmentLoadSample> samples, long nowMs) {
        return AutoScalePolicyEvaluator.decide(layout, samples, Map.of(), Set.of(), LIMITS, nowMs,
                Long.MIN_VALUE, Long.MIN_VALUE, Long.MIN_VALUE);
    }

    // 100 bytes a message and two subscriptions
    private static SegmentLoadStats load(double msgRate) {
        return new SegmentLoadStats(msgRate, msgRate * 100, msgRate * 2, msgRate * 200);
    }

    // The messages of a minute that come at random times
    private static int poisson(Random random, double mean) {
        double limit = Math.exp(-mean);
        int count = 0;
        for (double product = random.nextDouble(); product > limit; product *= random.nextDouble()) {
            count++;
        }
        return count;
    }

    // --- isMaterialChange (pure) ---

    @Test
    public void testMaterialChangeRelativeThreshold() {
        // +30% on msgRateIn exceeds the 25% threshold.
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1000), stats(1300), THRESHOLD, SegmentLoadStats.ZERO));
        // +10% does not.
        assertFalse(SegmentLoadReporter.isMaterialChange(stats(1000), stats(1100), THRESHOLD, SegmentLoadStats.ZERO));
        // -30% (drop) is symmetric and material.
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1000), stats(700), THRESHOLD, SegmentLoadStats.ZERO));
    }

    @Test
    public void testMaterialChangeCrossingZero() {
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(0), stats(1), THRESHOLD, SegmentLoadStats.ZERO));
        assertTrue(SegmentLoadReporter.isMaterialChange(stats(1), stats(0), THRESHOLD, SegmentLoadStats.ZERO));
        assertFalse(SegmentLoadReporter.isMaterialChange(stats(0), stats(0), THRESHOLD, SegmentLoadStats.ZERO));
    }

    @Test
    public void testMaterialChangeAnyMetric() {
        SegmentLoadStats last = new SegmentLoadStats(1000, 1000, 1000, 1000);
        // Only byteRateOut moves materially; still counts.
        SegmentLoadStats current = new SegmentLoadStats(1000, 1000, 1000, 2000);
        assertTrue(SegmentLoadReporter.isMaterialChange(last, current, THRESHOLD, SegmentLoadStats.ZERO));
    }

    // --- reportIfChanged (against an in-memory store) ---

    @Test
    public void testFirstReportAlwaysWrites() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(500)).get());
        Optional<CacheGetResult<SegmentLoadStats>> got =
                resources.getSegmentLoadAsync(TOPIC, 0).get();
        assertTrue(got.isPresent());
        assertEquals(got.get().getValue().msgRateIn(), 500.0);
    }

    @Test
    public void testImmaterialSecondReportSkipped() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long firstModified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // +10% is immaterial → no write → stored value and timestamp unchanged.
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1100)).get());
        CacheGetResult<SegmentLoadStats> after = resources.getSegmentLoadAsync(TOPIC, 0).get().get();
        assertEquals(after.getValue().msgRateIn(), 1000.0);
        assertEquals(after.getStat().getModificationTimestamp(), firstModified);
    }

    @Test
    public void testMaterialSecondReportWrites() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // +50% is material → write.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1500)).get());
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get().get().getValue().msgRateIn(),
                1500.0);
    }

    @Test
    public void testForgetReSeedsBaselineFromStore() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // Without forget, an immaterial sample is skipped.
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1050)).get());
        // After forget (unload + re-acquire), the baseline re-seeds from the stored record:
        // an immaterial sample is still skipped (so the merge window isn't reset)...
        reporter.forget(TOPIC, 0);
        assertFalse(reporter.reportIfChanged(TOPIC, 0, stats(1050)).get());
        // ...while a material one writes.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(2000)).get());
    }

    @Test
    public void testNewOwnerSeedsBaselineFromStore() throws Exception {
        // Old owner writes a record.
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long modified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // Ownership moves: a fresh reporter (empty lastWritten cache) samples a rate within
        // the materiality band of the STORED value. It must seed its baseline from the store
        // and skip the write — otherwise every rebalance would reset the record's
        // modification time and starve the controller's merge window.
        SegmentLoadReporter newOwner = new SegmentLoadReporter(resources, THRESHOLD);
        assertFalse(newOwner.reportIfChanged(TOPIC, 0, stats(1100)).get());
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp(), modified);

        // A materially different sample still writes.
        assertTrue(newOwner.reportIfChanged(TOPIC, 0, stats(2000)).get());
    }

    @Test
    public void testIdenticalValueDoesNotBumpModificationTime() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        long modified = resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp();

        // Bit-identical re-report through the resources layer is a no-op write.
        resources.reportSegmentLoadAsync(TOPIC, 0, stats(1000)).get();
        assertEquals(resources.getSegmentLoadAsync(TOPIC, 0).get()
                .get().getStat().getModificationTimestamp(), modified);
    }

    @Test
    public void testDeleteSegmentLoadToleratesMissing() throws Exception {
        // No record yet — delete must not fail.
        resources.deleteSegmentLoadAsync(TOPIC, 7).get();
        reporter.reportIfChanged(TOPIC, 7, stats(100)).get();
        resources.deleteSegmentLoadAsync(TOPIC, 7).get();
        assertFalse(resources.getSegmentLoadAsync(TOPIC, 7).get().isPresent());
    }

    // --- deleted topic ---

    @Test
    public void testNoReportAfterTopicRecordDeleted() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // The topic delete deletes the record before the segment topics, which stay loaded until then.
        resources.deleteScalableTopicAsync(TOPIC).get();

        // Neither the broker that reported before nor one whose segment topic just loaded writes.
        boolean written = reporter.reportIfChanged(TOPIC, 0, stats(2000)).get();
        boolean writtenByNewOwner =
                new SegmentLoadReporter(resources, THRESHOLD).reportIfChanged(TOPIC, 1, stats(0)).get();

        // A write would have brought the topic back, with no record.
        assertThat(resources.listScalableTopicsAsync(TOPIC.getNamespaceObject()).get()).isEmpty();
        assertFalse(written);
        assertFalse(writtenByNewOwner);
    }

    @Test
    public void testNoReportForTopicMarkedDeleted() throws Exception {
        assertTrue(reporter.reportIfChanged(TOPIC, 0, stats(1000)).get());
        // The topic delete marks the topic deleted before it deletes the record.
        resources.markScalableTopicDeletedAsync(TOPIC).get();

        boolean written = reporter.reportIfChanged(TOPIC, 0, stats(2000)).get();
        boolean writtenByNewOwner =
                new SegmentLoadReporter(resources, THRESHOLD).reportIfChanged(TOPIC, 1, stats(0)).get();

        assertThat(resources.getSegmentLoadAsync(TOPIC, 0).get()).hasValueSatisfying(
                stored -> assertThat(stored.getValue()).isEqualTo(stats(1000)));
        assertThat(resources.getSegmentLoadAsync(TOPIC, 1).get()).isEmpty();
        assertFalse(written);
        assertFalse(writtenByNewOwner);
    }
}
