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
package org.apache.pulsar.tests.performance.launcher;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.pulsar.client.admin.PulsarAdmin;
import org.apache.pulsar.client.admin.PulsarAdminException;
import org.apache.pulsar.common.naming.TopicName;
import org.apache.pulsar.common.policies.data.AutoScalePolicyOverride;
import org.apache.pulsar.common.policies.data.ScalableTopicMetadata;
import org.apache.pulsar.common.scalable.HashRange;
import org.apache.pulsar.common.scalable.SegmentTopicName;
import org.apache.pulsar.tests.performance.report.RunReport;
import org.apache.pulsar.tests.performance.tools.IotScenario;

/**
 * Creates the workload's scalable topics, and records each one's layout, its epoch and segments, before the workloads
 * start and after they finish, into {@code scalable-topics.json}. Unless the scenario lets the broker scale the
 * topics, a layout that changed fails the run, since the run then measured other segments than the scenario says.
 */
final class ScalableTopicLayouts {
    static final String FILE_NAME = RunReport.SCALABLE_TOPICS_FILE;
    private static final ObjectMapper MAPPER = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

    /** A topic's segment, by its ID and its topic's name, with its state, ACTIVE or SEALED. */
    record Segment(long segmentId, String name, String state) {
    }

    /** A topic's layout: the epoch, which every change of the layout increments, and every segment, by ID. */
    record Layout(long epoch, List<Segment> segments) {
        long activeSegments() {
            return segments.stream().filter(segment -> "ACTIVE".equals(segment.state())).count();
        }
    }

    /** A topic's layouts before and after the workloads; {@code after} is null until they have finished. */
    record Topic(String topic, Layout before, Layout after) {
    }

    /** The recorded file. */
    record Recorded(int initialSegments, boolean autoScale, boolean changed, List<Topic> topics) {
    }

    private final int initialSegments;
    private final boolean autoScale;
    private final Path file;
    private List<Topic> topics;

    private ScalableTopicLayouts(IotScenario.Scalable settings, Path runDirectory, List<Topic> topics) {
        this.initialSegments = settings.initialSegments();
        this.autoScale = settings.autoScale();
        this.file = runDirectory.resolve(FILE_NAME);
        this.topics = topics;
    }

    /**
     * Creates the scenario's topics, before a client creates or subscribes to them, turns their scaling off unless the
     * scenario wants it, and records their layouts.
     */
    static ScalableTopicLayouts create(PulsarAdmin admin, IotScenario scenario, Path runDirectory)
            throws PulsarAdminException, IOException {
        IotScenario.Scalable settings = scenario.topics().scalable();
        List<Topic> topics = new ArrayList<>();
        for (String topic : scenario.topicNames()) {
            boolean exists = false;
            try {
                admin.scalableTopics().createScalableTopic(topic, settings.initialSegments());
            } catch (PulsarAdminException.ConflictException e) {
                // a cluster that a previous run left has the topic, which must have the same segments
                exists = true;
            }
            if (!settings.autoScale()) {
                admin.scalableTopics().setAutoScalePolicy(topic,
                        AutoScalePolicyOverride.builder().enabled(false).build());
            }
            Layout layout = read(admin, topic);
            if (layout.activeSegments() != settings.initialSegments()) {
                throw new IllegalStateException("The topic " + topic + (exists ? " exists with " : " was created with ")
                        + layout.activeSegments() + " active segments, not " + settings.initialSegments());
            }
            topics.add(new Topic(topic, layout, null));
        }
        ScalableTopicLayouts layouts = new ScalableTopicLayouts(settings, runDirectory, topics);
        layouts.write();
        return layouts;
    }

    /** Records the layouts after the workloads, whether they changed or not. */
    void recordAfter(PulsarAdmin admin) throws PulsarAdminException, IOException {
        List<Topic> recorded = new ArrayList<>();
        for (Topic topic : topics) {
            recorded.add(new Topic(topic.topic(), topic.before(), read(admin, topic.topic())));
        }
        topics = recorded;
        write();
    }

    /** Fails when a layout that the scenario fixes changed during the run. */
    void verifyUnchanged() {
        if (!autoScale) {
            for (Topic topic : topics) {
                if (changed(topic)) {
                    throw new IllegalStateException("The segments of " + topic.topic() + " changed during the run,"
                            + " which topics.scalable.autoScale: false doesn't allow: " + describe(topic.before())
                            + " before, " + describe(topic.after()) + " after, see " + FILE_NAME);
                }
            }
        }
    }

    private static boolean changed(Topic topic) {
        return topic.after() != null && !topic.after().equals(topic.before());
    }

    private static String describe(Layout layout) {
        return "epoch " + layout.epoch() + " with segments " + layout.segments().stream()
                .map(segment -> segment.segmentId() + " " + segment.state()).toList();
    }

    private void write() throws IOException {
        MAPPER.writeValue(file.toFile(), new Recorded(initialSegments, autoScale,
                topics.stream().anyMatch(ScalableTopicLayouts::changed), topics));
    }

    private static Layout read(PulsarAdmin admin, String topic) throws PulsarAdminException {
        return layout(topic, admin.scalableTopics().getMetadata(topic));
    }

    /** The layout in a topic's metadata, with the sealed segments, which may still have a backlog. */
    static Layout layout(String topic, ScalableTopicMetadata metadata) {
        TopicName topicName = TopicName.get(topic);
        List<Segment> segments = metadata.getSegments().entrySet().stream().sorted(Map.Entry.comparingByKey())
                .map(entry -> new Segment(entry.getKey(), segmentName(topicName, entry.getValue()),
                        entry.getValue().getState()))
                .toList();
        return new Layout(metadata.getEpoch(), segments);
    }

    private static String segmentName(TopicName topic, ScalableTopicMetadata.SegmentInfo segment) {
        return segment.isLegacy() ? segment.getLegacyTopicName() : SegmentTopicName.fromParent(topic,
                HashRange.of(segment.getHashRange().getStart(), segment.getHashRange().getEnd()),
                segment.getSegmentId()).toString();
    }
}
