package com.example.mvno.collector;

import com.example.mvno.common.metrics.MetricNames;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Reads {@code pipeline_late_events_dropped_total} from the /metrics endpoints of the pipeline instances at the end of
 * a run and sums it. Returns null if no URL is configured, an endpoint cannot be read or the metric is missing. A
 * restarted instance starts its counter at 0 again, so after a restart the value is a lower bound.
 */
final class PipelineMetricsScraper {

    private static final Logger LOG = LoggerFactory.getLogger(PipelineMetricsScraper.class);
    static final String LATE_DROPPED = MetricNames.LATE_EVENTS_DROPPED.replace('.', '_') + "_total";

    private final HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();

    Long lateEventsDropped(List<String> urls) {
        if (urls.isEmpty()) {
            return null;
        }
        long total = 0;
        for (String url : urls) {
            try {
                HttpResponse<String> response = client.send(
                        HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).build(),
                        HttpResponse.BodyHandlers.ofString());
                Double value = sum(response.body());
                if (value == null) {
                    LOG.warn("{} not found at {}", LATE_DROPPED, url);
                    return null;
                }
                total += Math.round(value);
            } catch (IOException e) {
                LOG.warn("Cannot read {}: {}", url, e.toString());
                return null;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return null;
            }
        }
        return total;
    }

    /** Sum of all series of the metric in a Prometheus text exposition, or null if absent. */
    static Double sum(String exposition) {
        Double sum = null;
        for (String line : exposition.split("\n")) {
            if (line.startsWith(LATE_DROPPED + " ") || line.startsWith(LATE_DROPPED + "{")) {
                String[] parts = line.trim().split("\\s+");
                sum = (sum == null ? 0 : sum) + Double.parseDouble(parts[parts.length - 1]);
            }
        }
        return sum;
    }
}
