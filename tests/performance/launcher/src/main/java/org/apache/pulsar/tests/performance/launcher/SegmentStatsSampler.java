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

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;
import org.apache.pulsar.client.admin.PulsarAdmin;

/**
 * Samples the stats of the scalable topics' segments once per second into {@code topic-stats.csv}, with the columns
 * and the meaning that {@link TopicStatsSampler} gives them, so that the run report draws the same charts.
 *
 * <p>The segments, active and sealed, come from each topic's layout, which every round reads anew. Their stats come
 * from the brokers' Prometheus metrics, one request per broker: the admin API's segment stats have a segment's backlog
 * but not its message counters, which the rates are derived from, nor the replay queue. The metrics are generated for
 * each request, so they're as fresh as the admin API's stats. A request costs the broker the metrics of all of its
 * topics, instead of the stats of each of the topics that the sampler asks for.
 *
 * <p>What a round couldn't read stays empty in its row: a segment that no broker has loaded, or whose broker didn't
 * answer, has an unknown backlog, not an empty one. A failed sample is reported; sampling never fails the run.
 */
final class SegmentStatsSampler implements AutoCloseable {
    private static final long INTERVAL_MILLIS = 1000;
    private static final Duration TIMEOUT = Duration.ofSeconds(5);
    private static final String BACKLOG = "pulsar_subscription_back_log";
    private static final String MESSAGES_IN = "pulsar_in_messages_total";
    private static final String MESSAGES_OUT = "pulsar_out_messages_total";
    private static final String IN_REPLAY = "pulsar_subscription_in_replay";
    // A sample of one of the metrics with its labels and its value, which a timestamp may follow
    private static final Pattern SAMPLE = Pattern.compile("^(" + BACKLOG + "|" + MESSAGES_IN + "|" + MESSAGES_OUT + "|"
            + IN_REPLAY + ")\\{(.*)} (\\S+)(?: \\d+)?$");
    private static final Pattern LABEL = Pattern.compile("(\\w+)=\"([^\"]*)\"");

    private final PulsarAdmin admin;
    private final HttpClient http;
    private final Collection<String> metricsUrls;
    private final List<String> topics;
    private final List<String> subscriptions;
    private final BufferedWriter writer;
    private final ScheduledExecutorService executor;
    // Each topic's latest layout, which stands in for one that a round can't read
    private final Map<String, List<String>> segments = new HashMap<>();
    private int failedSamples;
    private volatile TopicStatsSampler.Backlog latestBacklog;

    /** The stats of the topics that the brokers have loaded: the published messages, and each subscription's stats. */
    static final class Metrics {
        private final Map<String, Long> messagesIn = new HashMap<>();
        // By topic and subscription, then by metric
        private final Map<List<String>, Map<String, Long>> subscriptions = new HashMap<>();

        /** Reads a line of the metrics, unless it is another metric or that of a single consumer. */
        void add(String line) {
            // Most lines are other metrics, which needn't be matched
            if (!line.startsWith("pulsar_in_m") && !line.startsWith("pulsar_out_m")
                    && !line.startsWith("pulsar_subscription_")) {
                return;
            }
            Matcher sample = SAMPLE.matcher(line);
            if (!sample.matches()) {
                return;
            }
            Map<String, String> labels = new HashMap<>();
            Matcher label = LABEL.matcher(sample.group(2));
            while (label.find()) {
                labels.put(label.group(1), label.group(2));
            }
            String topic = labels.get("topic");
            if (topic == null || labels.containsKey("consumer_name") || labels.containsKey("producer_name")) {
                return;
            }
            double value = Double.parseDouble(sample.group(3));
            if (Double.isNaN(value)) {
                return;
            }
            String subscription = labels.get("subscription");
            if (sample.group(1).equals(MESSAGES_IN)) {
                messagesIn.put(topic, (long) value);
            } else if (subscription != null) {
                subscriptions.computeIfAbsent(List.of(topic, subscription), key -> new HashMap<>())
                        .put(sample.group(1), (long) value);
            }
        }

        Long backlog(String topic, String subscription) {
            return subscriptions.getOrDefault(List.of(topic, subscription), Map.of()).get(BACKLOG);
        }

        /** The columns of a segment and a subscription, without the time; what the metrics don't have is empty. */
        String row(String segment, String subscription) {
            Map<String, Long> stats = subscriptions.getOrDefault(List.of(segment, subscription), Map.of());
            return String.join(",", segment, subscription, column(stats.get(BACKLOG)),
                    column(messagesIn.get(segment)), column(stats.get(MESSAGES_OUT)), column(stats.get(IN_REPLAY)));
        }

        private static String column(Long value) {
            return value != null ? value.toString() : "";
        }
    }

    private SegmentStatsSampler(PulsarAdmin admin, Collection<String> metricsUrls, List<String> topics,
                                List<String> subscriptions, BufferedWriter writer) {
        this.admin = admin;
        this.http = HttpClient.newBuilder().connectTimeout(TIMEOUT).version(HttpClient.Version.HTTP_1_1)
                .followRedirects(HttpClient.Redirect.NORMAL).build();
        this.metricsUrls = metricsUrls;
        this.topics = topics;
        this.subscriptions = subscriptions;
        this.writer = writer;
        this.executor = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "segment-stats-sampler");
            thread.setDaemon(true);
            return thread;
        });
    }

    /**
     * Starts sampling the segments of {@code topics} into {@code topic-stats.csv} of {@code runDirectory}.
     *
     * @param brokerHttpUrls each broker's HTTP service on the host, the first broker first
     */
    static SegmentStatsSampler start(List<String> brokerHttpUrls, String adminToken, List<String> topics,
                                     List<String> subscriptions, Path runDirectory) throws IOException {
        PulsarAdmin admin = JwtSettings.adminBuilder(brokerHttpUrls.get(0), adminToken)
                .connectionTimeout((int) TIMEOUT.toSeconds(), TimeUnit.SECONDS)
                .readTimeout((int) TIMEOUT.toSeconds(), TimeUnit.SECONDS)
                .build();
        BufferedWriter writer = null;
        try {
            writer = Files.newBufferedWriter(runDirectory.resolve(TopicStatsSampler.FILE_NAME));
            writer.write(TopicStatsSampler.HEADER);
            writer.newLine();
        } catch (IOException e) {
            admin.close();
            if (writer != null) {
                writer.close();
            }
            throw e;
        }
        SegmentStatsSampler sampler = new SegmentStatsSampler(admin,
                brokerHttpUrls.stream().map(url -> url.replaceFirst("/$", "") + "/metrics/").toList(), topics,
                subscriptions, writer);
        // Fixed delay on one thread: a slow request delays the next sample instead of piling up requests
        sampler.executor.scheduleWithFixedDelay(sampler::sample, 0, INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
        return sampler;
    }

    private void sample() {
        try {
            for (String topic : topics) {
                try {
                    segments.put(topic, ScalableTopicLayouts.layout(topic, admin.scalableTopics()
                                    .getMetadataAsync(topic).get(TIMEOUT.toSeconds(), TimeUnit.SECONDS)).segments()
                            .stream().map(ScalableTopicLayouts.Segment::name).toList());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (Exception e) {
                    failed("layout of " + topic, e);
                }
            }
            Metrics metrics = new Metrics();
            for (String url : metricsUrls) {
                try {
                    readMetrics(url, metrics);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                } catch (IOException | RuntimeException e) {
                    failed("metrics of " + url, e);
                }
            }
            // Closing the sampler interrupts a request, whose missing stats say nothing about the segments
            if (!executor.isShutdown()) {
                write(metrics);
            }
        } catch (IOException | RuntimeException e) {
            // An exception would end the sampling
            failed("segment stats", e);
        }
    }

    private void readMetrics(String url, Metrics metrics) throws IOException, InterruptedException {
        HttpResponse<Stream<String>> response = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(TIMEOUT)
                .build(), HttpResponse.BodyHandlers.ofLines());
        try (Stream<String> lines = response.body()) {
            if (response.statusCode() != 200) {
                throw new IOException("HTTP status " + response.statusCode());
            }
            lines.forEach(metrics::add);
        } catch (UncheckedIOException e) {
            throw e.getCause();
        }
    }

    // Writes a round's rows, all with the time of its end, which follows every observation of the round
    private void write(Metrics metrics) throws IOException {
        long epochMs = System.currentTimeMillis();
        Map<String, Long> backlogs = new LinkedHashMap<>();
        // Without every topic's layout, some of the segments are unknown
        boolean complete = segments.size() == topics.size();
        for (List<String> names : new ArrayList<>(segments.values())) {
            for (String segment : names) {
                for (String subscription : subscriptions) {
                    writer.write(epochMs + "," + metrics.row(segment, subscription));
                    writer.newLine();
                    Long backlog = metrics.backlog(segment, subscription);
                    if (backlog != null) {
                        backlogs.merge(subscription, backlog, Long::sum);
                    } else {
                        complete = false;
                    }
                }
            }
        }
        writer.flush();
        if (complete) {
            latestBacklog = new TopicStatsSampler.Backlog(epochMs,
                    backlogs.values().stream().mapToLong(Long::longValue).sum(),
                    backlogs.values().stream().mapToLong(Long::longValue).max().orElse(0));
        }
    }

    // Failures are worth a line each at first, and then one in sixty
    private void failed(String what, Exception failure) {
        if (!executor.isShutdown() && (++failedSamples <= 3 || failedSamples % 60 == 0)) {
            System.out.println("Sampling the " + what + " failed (" + failedSamples + " failures so far): " + failure);
        }
    }

    /** The backlog of the latest round that sampled every segment, or null before there is one. */
    TopicStatsSampler.Backlog latestBacklog() {
        return latestBacklog;
    }

    @Override
    public void close() throws IOException {
        executor.shutdownNow();
        try {
            executor.awaitTermination(10, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        admin.close();
        writer.close();
    }
}
