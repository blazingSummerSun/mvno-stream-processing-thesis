package com.example.mvno.generator.schedule;

import com.example.mvno.common.codec.EventCodec;
import com.example.mvno.common.window.WindowConfig;
import com.example.mvno.generator.event.EventFactory;
import com.example.mvno.generator.event.EventFactory.GeneratedEvent;
import com.example.mvno.generator.event.FlushEvents;
import com.example.mvno.generator.expected.ExpectedTotals;
import com.example.mvno.generator.rate.ArrivalProcess;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.BlockingQueue;

/**
 * The event-building thread: takes intended arrival times from the {@link ArrivalProcess}, builds and serializes
 * each event, feeds it to {@link ExpectedTotals} and hands it to the sender in chunks through a bounded queue.
 * It runs ahead of the schedule (bounded by the queue), so the sender does no codec work. At the end it appends
 * one flush event per partition, intended at the end of the run, followed by {@link Chunk#END}.
 */
public final class EventSource implements Runnable {

    private final ArrivalProcess arrivals;
    private final EventFactory factory;
    private final EventCodec codec;
    private final ExpectedTotals expected;
    private final long t0EpochMicros;
    private final long horizonNanos;
    private final int partitions;
    private final WindowConfig window;
    private final BlockingQueue<Chunk> queue;
    private final int chunkSize;
    private volatile Throwable failure;

    public EventSource(ArrivalProcess arrivals, EventFactory factory, EventCodec codec, ExpectedTotals expected,
                       long t0EpochMicros, long horizonNanos, int partitions, WindowConfig window,
                       BlockingQueue<Chunk> queue, int chunkSize) {
        this.arrivals = arrivals;
        this.factory = factory;
        this.codec = codec;
        this.expected = expected;
        this.t0EpochMicros = t0EpochMicros;
        this.horizonNanos = horizonNanos;
        this.partitions = partitions;
        this.window = window;
        this.queue = queue;
        this.chunkSize = chunkSize;
    }

    @Override
    public void run() {
        try {
            PlannedEvent[] chunk = new PlannedEvent[chunkSize];
            int size = 0;
            long eventId = 1;
            for (long offset = arrivals.next(); offset != ArrivalProcess.END; offset = arrivals.next()) {
                GeneratedEvent event = factory.create(eventId++, t0EpochMicros + offset / 1_000);
                byte[] key = event.msisdn().getBytes(StandardCharsets.US_ASCII);
                int partition = Partitioning.partitionOf(key, partitions);
                expected.addTraffic(event, partition);
                chunk[size++] = new PlannedEvent(offset, partition, key, event.payload(),
                        Math.floorDiv(event.eventTimeMicros(), 1_000), false);
                if (size == chunkSize) {
                    queue.put(new Chunk(chunk, size));
                    chunk = new PlannedEvent[chunkSize];
                    size = 0;
                }
            }
            if (size > 0) {
                queue.put(new Chunk(chunk, size));
            }
            queue.put(flushChunk(eventId));
            queue.put(Chunk.END);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            abort(e);
        } catch (RuntimeException | Error e) {
            abort(e);
        }
    }

    /** The run is aborted: drop what is queued so that END always fits and the sender stops. */
    private void abort(Throwable e) {
        failure = e;
        queue.clear();
        queue.offer(Chunk.END);
    }

    /** Non-null if the thread ended because of an exception (the run is then aborted). */
    public Throwable failure() {
        return failure;
    }

    private Chunk flushChunk(long firstEventId) throws InterruptedException {
        // Without any traffic event, flush anyway (beyond the end of the run) so the topic content is uniform.
        long maxEventTime = expected.trafficEvents() > 0
                ? expected.maxEventTimeMicros() : t0EpochMicros + horizonNanos / 1_000;
        long flushTime = FlushEvents.flushEventTime(maxEventTime, window);
        List<FlushEvents.FlushEvent> flush = FlushEvents.create(partitions, firstEventId, flushTime);
        PlannedEvent[] events = new PlannedEvent[flush.size()];
        for (int i = 0; i < events.length; i++) {
            FlushEvents.FlushEvent f = flush.get(i);
            byte[] value = codec.encode(f.event());
            expected.addFlush(f, value);
            events[i] = new PlannedEvent(horizonNanos, f.partition(),
                    f.event().msisdn().getBytes(StandardCharsets.US_ASCII), value, flushTime / 1_000, true);
        }
        return new Chunk(events, events.length);
    }
}
