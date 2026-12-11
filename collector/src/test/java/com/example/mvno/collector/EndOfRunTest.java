package com.example.mvno.collector;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.mvno.collector.EndOfRun.State;
import org.junit.jupiter.api.Test;

class EndOfRunTest {

    private static final long S = 1_000_000_000L;

    @Test
    void doneAfterAllFlushEventsAndTheQuietPeriod() {
        EndOfRun end = new EndOfRun(12, 0, 10 * S, 3600 * S, 120 * S);
        end.onRecords(50 * S);
        assertThat(end.state(55 * S, 12)).isEqualTo(State.RUNNING); // all flush, but not quiet yet
        assertThat(end.state(61 * S, 11)).isEqualTo(State.RUNNING); // quiet, but a flush event is missing
        assertThat(end.state(60 * S, 12)).isEqualTo(State.DONE);
    }

    @Test
    void timeouts() {
        EndOfRun end = new EndOfRun(12, 0, 10 * S, 300 * S, 120 * S);
        end.onRecords(100 * S);
        assertThat(end.state(219 * S, 0)).isEqualTo(State.RUNNING);
        assertThat(end.state(220 * S, 0)).isEqualTo(State.IDLE_TIMEOUT);
        end.onRecords(299 * S);
        assertThat(end.state(300 * S, 0)).isEqualTo(State.TIMEOUT);
    }
}
