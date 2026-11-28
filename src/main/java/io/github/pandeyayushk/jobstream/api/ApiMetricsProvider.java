package io.github.pandeyayushk.jobstream.api;

import io.github.pandeyayushk.jobstream.metrics.JobMetrics;
import io.github.pandeyayushk.jobstream.queue.JobQueue;
import io.github.pandeyayushk.jobstream.queue.QueueRegistry;
import io.github.pandeyayushk.jobstream.worker.WorkerRegistry;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Collects process counters and point-in-time queue and active-worker gauges. */
final class ApiMetricsProvider {
    private final JobMetrics jobMetrics;
    private final QueueRegistry queueRegistry;
    private final JobQueue jobQueue;
    private final WorkerRegistry workerRegistry;

    ApiMetricsProvider(
            JobMetrics jobMetrics,
            QueueRegistry queueRegistry,
            JobQueue jobQueue,
            WorkerRegistry workerRegistry
    ) {
        this.jobMetrics = Objects.requireNonNull(jobMetrics, "JobMetrics cannot be null");
        this.queueRegistry = Objects.requireNonNull(queueRegistry, "QueueRegistry cannot be null");
        this.jobQueue = Objects.requireNonNull(jobQueue, "JobQueue cannot be null");
        this.workerRegistry = Objects.requireNonNull(workerRegistry, "WorkerRegistry cannot be null");
    }

    Map<String, Object> collect() {
        Map<String, Long> counters = jobMetrics.snapshot().asMap();
        List<String> queueNames;
        try {
            queueNames = List.copyOf(queueRegistry.listQueues());
        } catch (RuntimeException e) {
            throw ApiException.unavailable(e);
        }

        List<Map<String, Object>> queues = new ArrayList<>(queueNames.size());
        long totalDepth = 0;
        for (String queueName : queueNames.stream().sorted().toList()) {
            long depth;
            try {
                depth = jobQueue.size(queueName);
            } catch (RuntimeException e) {
                throw ApiException.unavailable(e);
            }
            if (depth < 0) throw new IllegalStateException("Queue returned a negative depth");
            totalDepth = Math.addExact(totalDepth, depth);
            Map<String, Object> queue = new LinkedHashMap<>();
            queue.put("name", queueName);
            queue.put("depth", depth);
            queues.add(Collections.unmodifiableMap(queue));
        }

        int activeWorkers;
        try {
            activeWorkers = List.copyOf(workerRegistry.listActiveWorkers()).size();
        } catch (RuntimeException e) {
            throw ApiException.unavailable(e);
        }

        Map<String, Object> gauges = new LinkedHashMap<>();
        gauges.put("queue_depth_total", totalDepth);
        gauges.put("active_workers", activeWorkers);
        gauges.put("queues", List.copyOf(queues));

        Map<String, Object> response = new LinkedHashMap<>();
        response.put("scope", "process");
        response.put("counters", counters);
        response.put("gauges", Collections.unmodifiableMap(gauges));
        return Collections.unmodifiableMap(response);
    }
}
