package com.example.mvno.collector;

import com.example.mvno.common.metrics.MetricsServer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.lang.management.ManagementFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of the measurement collector. Configuration: {@link CollectorConfig}. Exit code 0 = valid run,
 * 2 = results written but the run is invalid (see summary.json), 1 = error.
 */
public final class CollectorMain {

    private static final Logger LOG = LoggerFactory.getLogger(CollectorMain.class);

    private CollectorMain() {
    }

    public static void main(String[] args) throws Exception {
        CollectorConfig config = CollectorConfig.fromEnv(System.getenv());
        LOG.info("JDK {}, JVM arguments {}", Runtime.version(), ManagementFactory.getRuntimeMXBean().getInputArguments());
        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        Summary summary;
        try (JvmGcMetrics gc = new JvmGcMetrics();
             MetricsServer server = new MetricsServer(config.metricsPort(), registry)) {
            gc.bindTo(registry);
            LOG.info("Metrics at http://localhost:{}/metrics", server.port());
            summary = new Collector(config, registry).run();
        }
        System.exit(summary.valid() ? 0 : 2);
    }
}
