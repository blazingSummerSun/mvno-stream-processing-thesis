package com.example.mvno.generator;

import com.example.mvno.generator.expected.ExpectedReport;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.scenario.ScenarioLoader;
import com.example.mvno.generator.schedule.KafkaEventSink;
import com.example.mvno.generator.schedule.NullSink;
import com.example.mvno.generator.metrics.MetricsServer;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point of the open-loop load generator. Configuration: see {@link GeneratorConfig}; the load is described
 * by the scenario file. Exit code 0 = valid run, 2 = run finished but is invalid (see expected.json), 1 = error.
 */
public final class GeneratorMain {

    private static final Logger LOG = LoggerFactory.getLogger(GeneratorMain.class);
    private static final int NULL_SINK_PARTITIONS = 12;

    private GeneratorMain() {
    }

    public static void main(String[] args) throws Exception {
        GeneratorConfig config = GeneratorConfig.fromEnv(System.getenv(), args);
        ScenarioLoader loader = new ScenarioLoader();
        Scenario scenario = loader.load(config.scenarioFile()).withRateScale(config.rateScale());
        LOG.info("Generator config: {}", config);
        LOG.info("Scenario (resolved, rates x {}):\n{}", config.rateScale(), loader.toYaml(scenario));

        boolean kafka = config.sink().equals("kafka");
        // The null sink (capacity measurement only) uses the default partition count of the experiment topic.
        int partitions = kafka ? partitionCount(config) : NULL_SINK_PARTITIONS;
        Map<String, Object> producerConfig = KafkaEventSink.effectiveConfig(config.bootstrapServers(),
                scenario.producer());
        LOG.info("Topic {} has {} partitions; producer config: {}", config.topic(), partitions, producerConfig);

        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        new JvmMemoryMetrics().bindTo(registry);
        new JvmThreadMetrics().bindTo(registry);
        new ProcessorMetrics().bindTo(registry);
        ExpectedReport report;
        try (JvmGcMetrics gc = new JvmGcMetrics();
             MetricsServer server = new MetricsServer(config.metricsPort(), registry)) {
            gc.bindTo(registry);
            LOG.info("Metrics at http://localhost:{}/metrics", server.port());
            report = new Generator(scenario, config, partitions, producerConfig)
                    .run(registry, metrics -> kafka
                            ? new KafkaEventSink(producerConfig, config.topic(), metrics)
                            : new NullSink(metrics));
        }
        Path file = config.outputDir().resolve("expected.json");
        report.write(file);
        LOG.info("Wrote {}: {} events, {} valid, run {}", file, report.eventsPlanned(), report.validEvents(),
                report.valid() ? "VALID" : "INVALID " + report.invalidReasons());
        System.exit(report.valid() ? 0 : 2);
    }

    /** The topic must exist (auto-create is off); its partition count decides the flush events. */
    private static int partitionCount(GeneratorConfig config)
            throws InterruptedException, ExecutionException, TimeoutException {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers()))) {
            return admin.describeTopics(java.util.List.of(config.topic())).allTopicNames()
                    .get(30, TimeUnit.SECONDS).get(config.topic()).partitions().size();
        }
    }
}
