package com.example.mvno.generator;

import com.example.mvno.common.metrics.MetricsServer;
import com.example.mvno.common.run.ExpectedReport;
import com.example.mvno.generator.scenario.Scenario;
import com.example.mvno.generator.scenario.ScenarioLoader;
import com.example.mvno.generator.schedule.KafkaEventSink;
import com.example.mvno.generator.schedule.NullSink;
import io.micrometer.core.instrument.binder.jvm.JvmGcMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.jvm.JvmThreadMetrics;
import io.micrometer.core.instrument.binder.system.ProcessorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import java.nio.file.Path;
import java.util.Arrays;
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
 *
 * <p>{@code --estimate [scenario]} only prints the estimated data volume of the run (no Kafka); the last line is
 * machine-readable: {@code ESTIMATE events=<n> inputBytes=<n> ratedBytes=<n>}.
 */
public final class GeneratorMain {

    private static final Logger LOG = LoggerFactory.getLogger(GeneratorMain.class);
    private static final int NULL_SINK_PARTITIONS = 12;

    private GeneratorMain() {
    }

    public static void main(String[] args) throws Exception {
        boolean estimate = args.length > 0 && args[0].equals("--estimate");
        String[] rest = estimate ? Arrays.copyOfRange(args, 1, args.length) : args;
        GeneratorConfig config = GeneratorConfig.fromEnv(System.getenv(), rest);
        ScenarioLoader loader = new ScenarioLoader();
        Scenario scenario = config.apply(loader.load(config.scenarioFile()));
        LOG.info("Generator config: {}", config);
        LOG.info("Run overrides: {}", config.overrides().isEmpty() ? "none (measurement run)" : config.overrides());
        if (estimate) {
            VolumeEstimate v = VolumeEstimate.of(scenario);
            LOG.info("Estimated volume of {} ({}): {} events, mean {} B in cdr-events, {} B in rated-events",
                    scenario.name(), scenario.duration(), v.events(), Math.round(v.meanInputBytes()),
                    Math.round(v.meanRatedBytes()));
            System.out.printf("ESTIMATE events=%d inputBytes=%d ratedBytes=%d%n", v.events(), v.inputBytes(),
                    v.ratedBytes());
            return;
        }
        LOG.info("Scenario (resolved, with overrides):\n{}", loader.toYaml(scenario));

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
