package com.example.mvno.benchmarks;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.EventType;
import com.example.mvno.common.model.TrafficEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.rating.Rater;
import com.example.mvno.common.reference.PeakHours;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.common.reference.ReferenceDataConfig;
import com.example.mvno.common.reference.Subscriber;
import com.example.mvno.common.validation.EventValidator;
import com.example.mvno.common.validation.ValidationResult;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

/**
 * Cost of the shared per-event steps (decode -> validate -> enrich -> rate) for one event, to show that
 * business logic is not the bottleneck of any pipeline variant.
 */
@State(Scope.Benchmark)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
public class ProcessingStepsBenchmark {

    @Param({"VOICE", "SMS", "DATA"})
    public EventType type;

    @Param({"512"})
    public int messageSizeBytes;

    private EventCodec codec;
    private EventValidator validator;
    private ReferenceData referenceData;
    private Rater rater;
    private EventProcessor processor;
    private byte[] payload;
    private TrafficEvent event;

    @Setup
    public void setUp() {
        codec = new EventCodec();
        validator = new EventValidator();
        referenceData = ReferenceData.generate(new ReferenceDataConfig(42, 1_000_000, 16, PeakHours.DEFAULT));
        rater = new Rater(referenceData.peakHours());
        processor = new EventProcessor(codec, validator, referenceData, rater);

        long now = 1_767_261_600_000_000L;
        TrafficEvent base = new TrafficEvent(1, type, ReferenceData.msisdnOf(123_456), ReferenceData.imsiOf(123_456),
                "cell-17", now, now + 1_000,
                type == EventType.VOICE ? 95 : 0,
                type == EventType.DATA ? 3_500_000 : 0,
                type == EventType.SMS ? 1 : 0,
                "");
        event = codec.padToSize(base, messageSizeBytes);
        payload = codec.encode(event);
        if (!(processor.process(payload) instanceof ProcessingResult.Rated)) {
            throw new IllegalStateException("benchmark event must be valid");
        }
    }

    @Benchmark
    public TrafficEvent decode() {
        return codec.decodeTrafficEvent(payload);
    }

    @Benchmark
    public ValidationResult validate() {
        return validator.validate(event);
    }

    @Benchmark
    public Object enrichAndRate() {
        Optional<Subscriber> subscriber = referenceData.subscriber(event.msisdn());
        return rater.rate(event, referenceData.tariffPlan(subscriber.orElseThrow().tariffPlanId()));
    }

    @Benchmark
    public ProcessingResult processFull() {
        return processor.process(payload);
    }
}
