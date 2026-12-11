package com.example.mvno.generator;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.model.RatedEvent;
import com.example.mvno.common.process.EventProcessor;
import com.example.mvno.common.process.ProcessingResult;
import com.example.mvno.common.reference.ReferenceData;
import com.example.mvno.generator.event.EventFactory;
import com.example.mvno.generator.rate.ArrivalProcess;
import com.example.mvno.generator.rate.MmppPath;
import com.example.mvno.generator.scenario.Scenario;
import java.time.Instant;
import java.util.SplittableRandom;

/**
 * Data volume of a scenario, estimated before a run so that the run script can compare it with the topic retention
 * cap and the free disk. The event count is exact (the same arrival process as the run); the mean message sizes
 * come from the first {@link #SAMPLE} events, built and processed exactly as in the run.
 *
 * @param events          traffic events of the run
 * @param meanInputBytes  mean size of a {@code cdr-events} value
 * @param meanRatedBytes  mean size of a {@code rated-events} value
 */
public record VolumeEstimate(long events, double meanInputBytes, double meanRatedBytes) {

    static final int SAMPLE = 100_000;

    public long inputBytes() {
        return Math.round(events * meanInputBytes);
    }

    public long ratedBytes() {
        return Math.round(events * meanRatedBytes);
    }

    public static VolumeEstimate of(Scenario scenario) {
        long horizonNanos = scenario.duration().toNanos();
        // Same seed split order as Generator.run, so the count is that of the run.
        SplittableRandom root = new SplittableRandom(scenario.seed());
        SplittableRandom mmppRandom = root.split();
        SplittableRandom arrivalRandom = root.split();
        SplittableRandom eventRandom = root.split();
        MmppPath mmpp = MmppPath.generate(scenario.rate().mmpp(), horizonNanos, mmppRandom);
        ArrivalProcess arrivals = new ArrivalProcess(scenario.rate().profile(), mmpp, horizonNanos, arrivalRandom);

        EventCodec codec = new EventCodec();
        EventFactory factory = new EventFactory(scenario, codec, eventRandom);
        EventProcessor processor = new EventProcessor(codec, ReferenceData.generate(scenario.referenceDataConfig()));
        long t0EpochMicros = Generator.epochMicros(Instant.now()); // realistic times for the validator
        long events = 0;
        long inputBytes = 0;
        long ratedBytes = 0;
        long rated = 0;
        for (long offset = arrivals.next(); offset != ArrivalProcess.END; offset = arrivals.next()) {
            events++;
            if (events <= SAMPLE) {
                byte[] payload = factory.create(events, t0EpochMicros + offset / 1_000).payload();
                inputBytes += payload.length;
                if (processor.process(payload) instanceof ProcessingResult.Rated(RatedEvent e)) {
                    ratedBytes += codec.encode(e).length;
                    rated++;
                }
            }
        }
        long sampled = Math.min(events, SAMPLE);
        return new VolumeEstimate(events,
                sampled == 0 ? 0 : (double) inputBytes / sampled,
                rated == 0 ? 0 : (double) ratedBytes / rated);
    }
}
